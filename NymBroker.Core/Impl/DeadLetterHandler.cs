using System.Diagnostics;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;

namespace NymBroker.Core.Impl;

/// <summary>How a failed topic delivery or consumer is settled (the table in docs/writing-an-endpoint.md, "Native dead-lettering").</summary>
internal enum FailureSettlement
{
    /// <summary>Native dead letter and retry is off: the transport dead-letters it now.</summary>
    EndpointDeadLetters,

    /// <summary>Native dead letter: the transport redelivers it and dead-letters natively once its delivery limit is reached.</summary>
    EndpointRetries,

    /// <summary>No native dead letter (or none that could keep a whole split message): the broker posts it to its dead-letter endpoint.</summary>
    BrokerDeadLetters,
}

/// <summary>Settles failed messages: which result the source endpoint gets, and the broker's own dead-letter endpoint.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class DeadLetterHandler(
    EndpointRegistry endpoints,
    MessageSender sender,
    EndpointProtection protection,
    MessageTracing tracing,
    TimeProvider time,
    ILogger logger)
{
    /// <summary>The broker has a dead-letter endpoint of its own.</summary>
    public bool HasEndpoint => endpoints.DeadLetterName is not null;

    public static FailureSettlement SettlementFor(ProcessingRun run, bool retryOff)
    {
        if (run.NativeDeadLetter && !retryOff) return FailureSettlement.EndpointRetries;
        return run.EndpointKeepsDeadLetter ? FailureSettlement.EndpointDeadLetters : FailureSettlement.BrokerDeadLetters;
    }

    /// <summary>
    /// The result for a failure settled as <paramref name="settlement"/>: Completed when the broker posted it to its
    /// dead-letter endpoint or none is configured.
    /// </summary>
    public async Task<ProcessResult> SettleFailureAsync(FailureSettlement settlement, byte[] raw, ProcessingRun run,
        DeadLetterCause cause, CancellationToken ct) => settlement switch
        {
            FailureSettlement.EndpointDeadLetters => NativeDeadLetter(run, cause),
            FailureSettlement.EndpointRetries => new ProcessResult.Retry(cause.Exception),
            FailureSettlement.BrokerDeadLetters => await TryPostToDeadLetterAsync(raw, run, cause, ct),
            _ => throw new UnreachableException($"Unknown settlement {settlement}.")
        };

    /// <summary>The transport dead-letters the message: counts it and returns the result that tells the endpoint to.</summary>
    private static ProcessResult NativeDeadLetter(ProcessingRun run, DeadLetterCause cause)
    {
        run.MarkDeadLettered();
        RecordDeadLettered(cause.Reason, run.Source, "native");
        return new ProcessResult.DeadLetter(cause.Reason, cause.Description, cause.Exception);
    }

    /// <summary>What happens to the message next, for the log entry of a failed consumer or topic.</summary>
    public static string NextStep(FailureSettlement settlement) => settlement switch
    {
        FailureSettlement.EndpointDeadLetters => "retry is off for its consumer, so the endpoint dead-letters it",
        FailureSettlement.EndpointRetries => "the endpoint will retry it",
        FailureSettlement.BrokerDeadLetters => "the endpoint can't dead-letter it, so the broker does",
        _ => throw new UnreachableException($"Unknown settlement {settlement}.")
    };

    /// <summary>The source endpoint has its own dead-letter queue.</summary>
    public bool UsesNative(string? sourceEndpoint)
        => sourceEndpoint != null
           && endpoints.TryGetValue(sourceEndpoint, out var endpoint)
           && endpoint is IEndPointEventDriven { UsesNativeDeadLetter: true };

    /// <summary>
    /// A message that can never succeed: native endpoints get <see cref="ProcessResult.DeadLetter"/>; otherwise it is
    /// posted to the broker's dead-letter endpoint (if configured) and reported as Completed, or Retry if that post failed.
    /// </summary>
    public async Task<ProcessResult> DeadLetterAsync(byte[] raw, ProcessingRun run, DeadLetterCause cause, CancellationToken ct)
    {
        if (run.EndpointKeepsDeadLetter)
        {
            logger.LogWarning("Message from {Source} is dead-lettered by the endpoint ({Reason}: {Description})",
                run.Source, cause.Reason, cause.Description);
            return NativeDeadLetter(run, cause);
        }

        return await TryPostToDeadLetterAsync(raw, run, cause, ct);
    }

    private static void RecordDeadLettered(string reason, string? sourceEndpoint, string mode)
        => NymBrokerDiagnostics.MessagesDeadLettered.Add(1, new TagList
        {
            { "reason", reason },
            { "source", sourceEndpoint ?? "unknown" },
            { "mode", mode }
        });

    /// <summary>
    /// Returns Completed when the message is done with: posted, or dropped (logged) because no dead-letter endpoint is
    /// configured; both mark the run dead-lettered. Otherwise the Retry that keeps it.
    /// </summary>
    private async Task<ProcessResult> TryPostToDeadLetterAsync(byte[] raw, ProcessingRun run, DeadLetterCause cause, CancellationToken ct)
    {
        var result = await PostToDeadLetterEndpointAsync(raw, run, cause, ct);
        if (result is ProcessResult.Completed) run.MarkDeadLettered();
        return result;
    }

    /// <summary>The received envelope with its <c>deadLetter</c> block, encrypted if it was put together from encrypted parts.</summary>
    private byte[] CreateDeadLetter(byte[] raw, ProcessingRun run, DeadLetterCause cause)
    {
        var info = new DeadLetterInfo(cause.Reason, cause.Description, cause.Exception?.GetType().FullName, run.Source, time.GetUtcNow().UtcDateTime);
        var envelope = DeadLetterEnvelope.AnnotateWithTrace(raw, info, tracing.Outgoing);
        // Annotated first: bytes that are not an envelope are wrapped in one, which can be protected.
        return run.PartsWereProtected ? protection.Protect(endpoints.DeadLetterName!, envelope) : envelope;
    }

    /// <summary>Posts to the broker's dead-letter endpoint, or drops when none is configured: Completed. Otherwise the Retry that keeps it.</summary>
    private async Task<ProcessResult> PostToDeadLetterEndpointAsync(byte[] raw, ProcessingRun run, DeadLetterCause cause, CancellationToken ct)
    {
        var sourceEndpoint = run.Source;
        if (endpoints.DeadLetterName == null)
        {
            logger.LogWarning("A message from {Source} is dropped, because no dead-letter endpoint is configured ({Reason}: {Description})",
                sourceEndpoint, cause.Reason, cause.Description);
            return ProcessResult.Completed.Instance;
        }
        if (!endpoints.TryGetValue(endpoints.DeadLetterName, out var dlq))
        {
            logger.LogError("Dead letter endpoint '{Endpoint}' not found", endpoints.DeadLetterName);
            return new ProcessResult.Retry(Description: $"Dead letter endpoint '{endpoints.DeadLetterName}' not found.");
        }
        using var activity = MessageTracing.StartSendActivity(endpoints.DeadLetterName, context: null);
        try
        {
            await sender.SendAsync(endpoints.DeadLetterName, dlq, CreateDeadLetter(raw, run, cause), ct);
            RecordDeadLettered(cause.Reason, sourceEndpoint, "broker");
            logger.LogWarning("Message dead-lettered to endpoint '{Endpoint}' ({Reason}: {Description})", endpoints.DeadLetterName, cause.Reason, cause.Description);
            return ProcessResult.Completed.Instance;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            MessageTracing.RecordSendFailure(activity, ex);
            logger.LogError(ex, "Failed to post message to dead letter endpoint '{Endpoint}'; returning Retry to the source endpoint", endpoints.DeadLetterName);
            return new ProcessResult.Retry(ex);
        }
    }
}
