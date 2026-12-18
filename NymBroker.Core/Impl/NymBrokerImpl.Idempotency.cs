using System.Diagnostics;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Idempotency;
using NymBroker.Core.Serialize;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    private IIdempotencyStore? _idempotencyStore;

    /// <summary>
    /// Makes the broker an idempotent receiver (configuration time): every decoded message is claimed in the store
    /// before routing and consumer dispatch, and completed or released afterwards (#55).
    /// </summary>
    public void SetIdempotencyStore(IIdempotencyStore store)
    {
        ArgumentNullException.ThrowIfNull(store);
        _idempotencyStore = store;
    }

    /// <summary>
    /// Routes and dispatches the message under an idempotency claim on its id:
    /// <list type="bullet">
    /// <item><c>Claimed</c> → process; a <c>Completed</c> result completes the claim. A <c>Retry</c>, an exception or a
    /// dead letter releases it, so the redelivery or replay is processed.</item>
    /// <item><c>Duplicate</c> → dropped, <c>Completed</c>.</item>
    /// <item><c>InProgress</c> → <c>Retry</c>: another delivery is being processed; the transport redelivers later.</item>
    /// <item>The store fails to claim → <c>Retry</c> (fail closed: never process without the duplicate check).</item>
    /// </list>
    /// </summary>
    private async Task<ProcessResult> ProcessIdempotentlyAsync(byte[] raw, RawMessageContext context, Type? messageType,
        ProcessingRun run, CancellationToken ct)
    {
        var store = _idempotencyStore!;   // set at configuration time; the caller checked it
        var messageId = context.Id;
        if (messageId == Guid.Empty)
        {
            // No ID to deduplicate on (e.g. an input transformer that does not set one).
            LogNoMessageId();
            return await RouteAndDispatchAsync(raw, context, messageType, run, ct);
        }

        if (await ClaimAsync(store, messageId, run, ct) is { } notClaimed)
            return notClaimed;

        ProcessResult result;
        try
        {
            result = await RouteAndDispatchAsync(raw, context, messageType, run, ct);
        }
        catch
        {
            await SettleClaimAsync(store, messageId, complete: false);
            throw;
        }

        await SettleClaimAsync(store, messageId, complete: CompletesClaim(result, run));
        return result;
    }

    /// <summary>
    /// Only a message that was processed completes its claim. A dead-lettered one releases it like a Retry, so a replay
    /// or a re-post of the dead-lettered copy (same id) is processed instead of dropped as a duplicate (#182).
    /// </summary>
    private static bool CompletesClaim(ProcessResult result, ProcessingRun run) => result switch
    {
        // A non-native source reports Completed after the broker dead-lettered the message itself.
        ProcessResult.Completed => !run.DeadLettered,
        ProcessResult.Retry => false,
        ProcessResult.DeadLetter => false
    };

    /// <summary>Claims the message id; null when claimed, otherwise the result to return (the store failing to claim is a Retry).</summary>
    private async Task<ProcessResult?> ClaimAsync(IIdempotencyStore store, Guid messageId, ProcessingRun run, CancellationToken ct)
    {
        IdempotencyClaimResult claim;
        try
        {
            claim = await store.TryClaimAsync(messageId, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            run.RecordFailure(ex);
            _logger.LogError(ex, "Idempotency store failed to claim message {MessageId}; returning Retry so it is not processed without the duplicate check", messageId);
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
                _logger.LogInformation("Message {MessageId} is already being processed; returning Retry", messageId);
                return new ProcessResult.Retry(Description: $"Message {messageId} is already being processed.");

            default:
                // A custom store's mistake. Nothing says the message was claimed, so it is not processed.
                _logger.LogError("Idempotency store returned the unknown result {ClaimResult} for message {MessageId}; returning Retry so it is not processed without the duplicate check",
                    claim, messageId);
                return new ProcessResult.Retry(Description: $"The idempotency store returned the unknown result {claim}.");
        }
    }

    [LoggerMessage(LogLevel.Debug, "Message has no ID; idempotency check skipped")]
    private partial void LogNoMessageId();

    [LoggerMessage(LogLevel.Debug, "Dropping duplicate message {MessageId} from {Source}")]
    private partial void LogDuplicate(Guid messageId, string? source);

    /// <summary>
    /// Completes or releases a claim. Uses no cancellation token: the message has been handled, so its outcome is
    /// recorded even while the broker is stopping. A failure is logged and leaves the lease to expire (worst case:
    /// one extra delivery).
    /// </summary>
    private async Task SettleClaimAsync(IIdempotencyStore store, Guid messageId, bool complete)
    {
        try
        {
            if (complete)
                await store.CompleteAsync(messageId, CancellationToken.None);
            else
                await store.ReleaseAsync(messageId, CancellationToken.None);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Idempotency store failed to {Action} message {MessageId}; the claim expires after its lease",
                complete ? "complete" : "release", messageId);
        }
    }
}
