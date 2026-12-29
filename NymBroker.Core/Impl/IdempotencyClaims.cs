using System.Diagnostics;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Idempotency;

namespace NymBroker.Core.Impl;

/// <summary>Claims message ids in the idempotency store, so that a message is processed once (#55).</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed partial class IdempotencyClaims(ILogger logger)
{
    private IIdempotencyStore? _store;

    /// <summary>A store is set, so every message is claimed.</summary>
    public bool Enabled => _store is not null;

    public string? StoreName => _store?.GetType().Name;

    /// <summary>
    /// Makes the broker an idempotent receiver (configuration time): every decoded message is claimed in the store
    /// before routing and consumer dispatch, and completed or released afterwards (#55).
    /// </summary>
    public void SetStore(IIdempotencyStore store)
    {
        ArgumentNullException.ThrowIfNull(store);
        _store = store;
    }

    /// <summary>
    /// Only a message that was processed completes its claim. A dead-lettered one releases it like a Retry, so a replay
    /// or a re-post of the dead-lettered copy (same id) is processed instead of dropped as a duplicate (#182).
    /// </summary>
    public static bool Completes(ProcessResult result, ProcessingRun run) => result switch
    {
        // A non-native source reports Completed after the broker dead-lettered the message itself.
        ProcessResult.Completed => !run.DeadLettered,
        ProcessResult.Retry => false,
        ProcessResult.DeadLetter => false
    };

    /// <summary>Claims the message id; null when claimed (or there is no store to claim it in), otherwise the result to return (the store failing to claim is a Retry).</summary>
    public async Task<ProcessResult?> ClaimAsync(Guid messageId, ProcessingRun run, CancellationToken ct)
    {
        if (_store is not { } store) return null;

        IdempotencyClaimResult claim;
        try
        {
            claim = await store.TryClaimAsync(messageId, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            run.RecordFailure(ex);
            logger.LogError(ex, "Idempotency store failed to claim message {MessageId}; returning Retry so it is not processed without the duplicate check", messageId);
            return new ProcessResult.Retry(ex);
        }
        return UnclaimedResult(claim, messageId, run.Source);
    }

    /// <summary>The result for a message this delivery did not claim (a duplicate, or another delivery is running it); null when claimed.</summary>
    private ProcessResult? UnclaimedResult(IdempotencyClaimResult claim, Guid messageId, string? sourceEndpoint)
    {
        switch (claim)
        {
            case IdempotencyClaimResult.Claimed:
                return null;

            case IdempotencyClaimResult.Duplicate:
                LogDuplicate(messageId, sourceEndpoint);
                NymBrokerDiagnostics.MessagesDuplicate.Add(1, new TagList { { "source", sourceEndpoint ?? "unknown" } });
                return ProcessResult.Completed.Instance;

            case IdempotencyClaimResult.InProgress:
                logger.LogInformation("Message {MessageId} is already being processed; returning Retry", messageId);
                return new ProcessResult.Retry(Description: $"Message {messageId} is already being processed.");

            default:
                // A custom store's mistake. Nothing says the message was claimed, so it is not processed.
                logger.LogError("Idempotency store returned the unknown result {ClaimResult} for message {MessageId}; returning Retry so it is not processed without the duplicate check",
                    claim, messageId);
                return new ProcessResult.Retry(Description: $"The idempotency store returned the unknown result {claim}.");
        }
    }

    [LoggerMessage(LogLevel.Debug, "Message has no ID; idempotency check skipped")]
    public partial void LogNoMessageId();

    [LoggerMessage(LogLevel.Debug, "Dropping duplicate message {MessageId} from {Source}")]
    private partial void LogDuplicate(Guid messageId, string? source);

    /// <summary>
    /// Completes or releases a claim. Uses no cancellation token: the message has been handled, so its outcome is
    /// recorded even while the broker is stopping. A failure is logged and leaves the lease to expire (worst case:
    /// one extra delivery).
    /// </summary>
    public async Task SettleAsync(Guid messageId, bool complete)
    {
        if (_store is not { } store) return;

        try
        {
            if (complete)
                await store.CompleteAsync(messageId, CancellationToken.None);
            else
                await store.ReleaseAsync(messageId, CancellationToken.None);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Idempotency store failed to {Action} message {MessageId}; the claim expires after its lease",
                complete ? "complete" : "release", messageId);
        }
    }
}
