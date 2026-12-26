using System.Collections;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Filter;
using NymBroker.Core.Message;
using NymBroker.Core.Serialize;

namespace NymBroker.Core.Impl;

/// <summary>
/// The pipeline of one received message, a method per stage: wire tap, decode, expiry, filters, reassembly of split
/// messages, idempotency claim, then routes and topics or the consumer.
/// </summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class MessageProcessor(
    MessageTypeRegistry messageTypes,
    MessageTracing tracing,
    WireTaps wireTaps,
    MessageDecoder decoder,
    SplitMessageReceiver splits,
    IdempotencyClaims claims,
    MessageRouter router,
    MessageForwarder forwarder,
    ConsumerInvoker consumers,
    DeadLetterHandler deadLetters,
    TimeProvider time,
    ILogger logger)
{
    private ImmutableArray<IMessageFilter> _filters = [];

    /// <summary>Older messages are dead-lettered as expired; null = no limit (configuration time).</summary>
    public TimeSpan? MaxMessageAge { get; set; }

    public int FilterCount => _filters.Length;

    /// <summary>Adds a filter; they run in the order they were added (configuration time).</summary>
    public void AddFilter(IMessageFilter filter) => _filters = _filters.Add(filter);

    /// <summary>Processes one received message; see <see cref="INymBroker"/>. Throws only for <paramref name="ct"/>.</summary>
    public async Task<ProcessResult> ProcessAsync(byte[] raw, string? sourceEndpoint, CancellationToken ct)
    {
        var tags = new TagList { { "source", sourceEndpoint ?? "unknown" } };
        NymBrokerDiagnostics.MessagesReceived.Add(1, tags);
        var startedAt = Stopwatch.GetTimestamp();
        // Decoded first, so the activity can continue the trace context the envelope carries.
        var decoding = decoder.Decode(raw, sourceEndpoint);
        using var activity = tracing.StartProcessActivity(sourceEndpoint, decoding.Context);
        var run = new ProcessingRun(sourceEndpoint, deadLetters.UsesNative(sourceEndpoint), activity, tags);

        ProcessResult? result = null;   // stays null when cancelled
        try
        {
            result = await ProcessMessageAsync(raw, decoding, run, ct);
            return result.Value;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            result = FailedUnexpectedly(ex, run);
            return result.Value;
        }
        finally
        {
            RecordProcessingDuration(tags, run, result, startedAt);
        }
    }

    /// <summary>
    /// An unexpected failure (e.g. a filter or input transformer threw): the source endpoint decides what Retry means
    /// for its transport (redeliver, or log and drop).
    /// </summary>
    private ProcessResult FailedUnexpectedly(Exception ex, ProcessingRun run)
    {
        run.RecordFailure(ex);
        logger.LogError(ex, "Processing failed for a message from {Source}; returning Retry to the endpoint", run.Source);
        return new ProcessResult.Retry(ex);
    }

    private static void RecordProcessingDuration(TagList tags, ProcessingRun run, ProcessResult? result, long startedAt)
    {
        tags.Add("outcome", run.Failed ? "failure" : "success");
        tags.Add("result", result is { } done ? ResultTag(done) : "cancelled");
        NymBrokerDiagnostics.ProcessingDuration.Record(Stopwatch.GetElapsedTime(startedAt).TotalMilliseconds, tags);
    }

    private async Task<ProcessResult> ProcessMessageAsync(byte[] raw, Decoding decoding, ProcessingRun run, CancellationToken ct)
    {
        await wireTaps.SendAsync(raw, ct);
        return await ProcessDecodingAsync(raw, decoding, run, ct);
    }

    /// <summary>
    /// Acts on the decode result. A reassembled split message enters here, not through <see cref="ProcessMessageAsync"/>:
    /// its parts were wire-tapped as they arrived, so the taps do not get the message a second time.
    /// </summary>
    private async Task<ProcessResult> ProcessDecodingAsync(byte[] raw, Decoding decoding, ProcessingRun run, CancellationToken ct)
    {
        // No discard arm: adding a Decoding case is a compile error here until it is handled.
        return decoding switch
        {
            Decoding.Decoded d => await ProcessDecodedAsync(raw, d.Context, run, ct),
            Decoding.Dropped => ProcessResult.Completed.Instance,   // the input transformer dropped it
            Decoding.Undecodable u => await DeadLetterUndecodableAsync(raw, u.Error, run, ct),
            Decoding.TransformerFailed f => Rethrow(f.Failure)
        };
    }

    /// <summary>Rethrows the input transformer's exception as if thrown here: ProcessAsync logs it and returns Retry.</summary>
    private static ProcessResult Rethrow(ExceptionDispatchInfo failure)
    {
        failure.Throw();
        throw new UnreachableException();
    }

    /// <summary>A readable envelope: expiry, then the filters, then routing and dispatch.</summary>
    private async Task<ProcessResult> ProcessDecodedAsync(byte[] raw, RawMessageContext decoded, ProcessingRun run, CancellationToken ct)
    {
        StampReceived(decoded, run);
        using var logScope = logger.BeginScope(new MessageLogScope(decoded, run.Source));

        // Expired messages are forwarded to the dead letter endpoint (if configured)
        // and then discarded before reaching filters, routing, or consumer dispatch.
        if (CheckExpired(decoded, run.Source) is { } expired)
            return await deadLetters.DeadLetterAsync(raw, run, new DeadLetterCause(DeadLetterReasons.Expired, expired, null), ct);

        if (ApplyFilters(decoded) is not { } context)
            return ProcessResult.Completed.Instance;

        // A filter may have replaced or cleared the address; the source the WhenFrom / WhenNotFrom guards read is
        // always the endpoint the message was received on (#243).
        StampSource(context, run.Source);
        return await ProcessFilteredAsync(raw, context, run, ct);
    }

    /// <summary>After the filters: reassembles a split part, or routes and dispatches (under an idempotency claim when configured).</summary>
    private async Task<ProcessResult> ProcessFilteredAsync(byte[] raw, RawMessageContext context, ProcessingRun run, CancellationToken ct)
    {
        var messageType = messageTypes.Resolve(context.MessageType);

        if (messageType == typeof(SplitMessage))
        {
            return splits.TryReadPart(context, out var split, out var unreadable)
                ? await ProcessSplitPartAsync(raw, split, context, run, ct)
                : await DeadLetterUnreadableAsync(raw, unreadable, run, ct);
        }

        // Claimed after reassembly, so a split message is claimed once by its own ID, not per part.
        return claims.Enabled
            ? await ProcessIdempotentlyAsync(raw, context, messageType, run, ct)
            : await RouteAndDispatchAsync(raw, context, messageType, run, ct);
    }

    private Task<ProcessResult> DeadLetterUndecodableAsync(byte[] raw, Exception error, ProcessingRun run, CancellationToken ct)
    {
        run.RecordFailure(error);
        if (error is Protection.PayloadProtectionException protection)
        {
            // The exception's message says what failed; its inner exception (e.g. an authentication tag mismatch) is logged too.
            logger.LogError(error.InnerException, "Rejected a message from {Source}: {Reason}. {Description}", run.Source, protection.Reason, error.Message);
            return deadLetters.DeadLetterAsync(raw, run, new DeadLetterCause(protection.Reason, error.Message, error.InnerException), ct);
        }

        logger.LogError(error, "Failed to deserialize message from {Source}", run.Source);
        return deadLetters.DeadLetterAsync(raw, run, DeadLetterCause.Of(DeadLetterReasons.DeserializationFailed, error), ct);
    }

    private static void StampSource(IMessageContext context, string? source)
    {
        context.Address ??= new EndpointAddress();
        context.Address.From = source;
    }

    private static void StampReceived(IMessageContext context, ProcessingRun run)
    {
        StampSource(context, run.Source);
        run.Activity?.SetTag("messaging.message.id", context.Id);
        run.Activity?.SetTag("messaging.conversation_id", context.CorrelationId);
        run.Activity?.SetTag("messaging.message.type", context.MessageType);
    }

    /// <summary>Records the message's age; if it is older than the maximum age, logs it and returns the dead-letter description.</summary>
    private string? CheckExpired(IMessageContext context, string? sourceEndpoint)
    {
        // An input transformer or another producer may leave Created unset: the age is unknown, so the message is
        // neither measured nor expired (#184). Negative ages are clock skew between hosts.
        if (context.Created == default) return null;

        var age = time.GetUtcNow().UtcDateTime - context.Created;
        NymBrokerDiagnostics.MessageAge.Record(Math.Max(0, age.TotalSeconds),
            new KeyValuePair<string, object?>("source", sourceEndpoint));

        if (!(age > MaxMessageAge)) return null;

        var maxAge = MaxMessageAge.Value;
        logger.LogWarning(
            "Discarding expired message {MessageId} (type={MessageType}, age={Age:F1}s, ttl={Ttl:F1}s)",
            context.Id, context.MessageType, age.TotalSeconds, maxAge.TotalSeconds);
        return $"Message age {age.TotalSeconds:F1}s exceeds the maximum of {maxAge.TotalSeconds:F1}s";
    }

    /// <summary>
    /// Runs the filters in order. Returns null when one discards the message. A filter that returns a context other
    /// than a <see cref="RawMessageContext"/> (the pipeline needs the undecoded payload it holds) fails the message like
    /// a filter that throws: ProcessAsync logs it at Error and returns Retry, instead of acknowledging and losing it (#139).
    /// </summary>
    private RawMessageContext? ApplyFilters(RawMessageContext context)
    {
        foreach (var filter in _filters)
        {
            switch (filter.Filter(context))
            {
                case null:
                    return null;
                case RawMessageContext filtered:
                    context = filtered;
                    break;
                case var other:
                    throw new InvalidOperationException(
                        $"Filter '{filter.GetType().FullName}' returned a context of type '{other.GetType().FullName}'. " +
                        "A filter must return the context it was given (changed in place), a RawMessageContext, or null to discard the message.");
            }
        }
        return context;
    }

    private async Task<ProcessResult> ProcessSplitPartAsync(byte[] raw, SplitMessage split, RawMessageContext context, ProcessingRun run, CancellationToken ct)
    {
        // Earlier parts are Completed; the part that completes the group carries the reassembled message's result.
        var reassembled = await splits.AddAsync(split, context, ct);
        if (reassembled == null) return ProcessResult.Completed.Instance;

        if (splits.Decode(split, reassembled, out var decoded) is { } rejected)
        {
            logger.LogError(rejected.Exception, "Reassembled split message {CorrelationId} cannot be processed: {Reason} ({Description})",
                split.CorrelationId, rejected.Reason, rejected.Description);
            run.RecordFailure();
            return await deadLetters.DeadLetterAsync(raw, run, rejected, ct);
        }

        run.PartsWereProtected = context.WasProtected;
        return await ProcessReassembledAsync(split.CorrelationId, reassembled, decoded, run, ct);
    }

    /// <summary>
    /// The whole message, as part of the same run: one received message, one processing duration. It is kept in memory for a
    /// Retry, because the source redelivers only the last part.
    /// </summary>
    private async Task<ProcessResult> ProcessReassembledAsync(Guid correlationId, byte[] reassembled, byte[] decoded, ProcessingRun run, CancellationToken ct)
    {
        var sourceKeepsWhole = splits.SourceKeepsWhole(run);
        run.BrokerKeepsDeadLetter = !sourceKeepsWhole && deadLetters.HasEndpoint;

        ProcessResult result;
        try
        {
            result = await ProcessDecodingAsync(decoded, decoder.Decode(decoded, run.Source, reassembled: true), run, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            result = FailedUnexpectedly(ex, run);   // here, not in ProcessAsync, so that it gets the whole message too
        }
        catch
        {
            splits.KeepForRetry(correlationId, reassembled);
            throw;
        }

        if (result is ProcessResult.Retry)
            splits.KeepForRetry(correlationId, reassembled);
        return sourceKeepsWhole ? splits.WithWholeMessage(result, decoded, run) : result;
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
        var messageId = context.Id;
        if (messageId == Guid.Empty)
        {
            // No ID to deduplicate on (e.g. an input transformer that does not set one).
            claims.LogNoMessageId();
            return await RouteAndDispatchAsync(raw, context, messageType, run, ct);
        }

        if (await claims.ClaimAsync(messageId, run, ct) is { } notClaimed)
            return notClaimed;

        ProcessResult result;
        try
        {
            result = await RouteAndDispatchAsync(raw, context, messageType, run, ct);
        }
        catch
        {
            await claims.SettleAsync(messageId, complete: false);
            throw;
        }

        await claims.SettleAsync(messageId, complete: IdempotencyClaims.Completes(result, run));
        return result;
    }

    /// <summary>Routes, fans out to topics and dispatches to the consumer — the part of processing an idempotency claim covers.</summary>
    /// <remarks>Not <c>async</c>: it only picks the method, so every message saves a state machine. Both callers await it.</remarks>
    private Task<ProcessResult> RouteAndDispatchAsync(byte[] raw, RawMessageContext context, Type? messageType, ProcessingRun run, CancellationToken ct)
    {
        return router.Plan(context, messageType) switch   // no discard arm: a new RoutingPlan case is a compile error here
        {
            RoutingPlan.Matched matched => forwarder.DeliverAsync(raw, matched, run, ct),
            RoutingPlan.ConditionFailed failed => DeadLetterConditionFailedAsync(raw, failed, run, ct),
            RoutingPlan.PayloadUnreadable unreadable => DeadLetterUnreadableAsync(raw, unreadable.Cause, run, ct),
            RoutingPlan.Unmatched => DispatchUnroutedAsync(raw, context, messageType, run, ct)
        };
    }

    /// <summary>A condition threw: it throws again on a redelivery, so the message is dead-lettered instead of retried.</summary>
    private Task<ProcessResult> DeadLetterConditionFailedAsync(byte[] raw, RoutingPlan.ConditionFailed failed, ProcessingRun run, CancellationToken ct)
    {
        run.RecordFailure(failed.Exception);
        logger.LogError(failed.Exception, "The condition of {Rule} threw for a message from {Source}, so it is sent nowhere and dead-lettered",
            failed.Rule, run.Source);
        var cause = new DeadLetterCause(DeadLetterReasons.RouteConditionFailed,
            $"The condition of {failed.Rule} threw: {failed.Exception.Message}", failed.Exception);
        return deadLetters.DeadLetterAsync(raw, run, cause, ct);
    }

    /// <summary>No route or topic matched: the message type's consumer gets it.</summary>
    private async Task<ProcessResult> DispatchUnroutedAsync(byte[] raw, RawMessageContext context, Type? messageType, ProcessingRun run, CancellationToken ct)
    {
        if (messageType == null)
        {
            logger.LogWarning("No consumer or route for unresolved message type '{MessageType}' from {Source}", context.MessageType, run.Source);
            return ProcessResult.Completed.Instance;
        }

        return await DispatchToConsumerAsync(raw, context, messageType, run, ct);
    }

    private Task<ProcessResult> DeadLetterUnreadableAsync(byte[] raw, DeadLetterCause unreadable, ProcessingRun run, CancellationToken ct)
    {
        run.RecordFailure(unreadable.Exception);
        logger.LogError(unreadable.Exception, "A message from {Source} is dead-lettered: {Description}", run.Source, unreadable.Description);
        return deadLetters.DeadLetterAsync(raw, run, unreadable, ct);
    }

    /// <summary>Dispatches to the message type's consumer; a failing consumer is settled by <see cref="DeadLetterHandler.SettlementFor"/>.</summary>
    private async ValueTask<ProcessResult> DispatchToConsumerAsync(byte[] raw, RawMessageContext context, Type messageType, ProcessingRun run, CancellationToken ct)
    {
        // Checked before deserializing: the payload is untrusted, so it is only turned into an object that a consumer takes.
        if (!consumers.HasConsumer(messageType))
        {
            logger.LogWarning("No consumer registered for message type '{MessageType}' from {Source}", messageType.Name, run.Source);
            return ProcessResult.Completed.Instance;
        }

        if (!decoder.TryReadPayload(context, messageType, out var message, out var unreadable))
            return await DeadLetterUnreadableAsync(raw, unreadable, run, ct);

        try
        {
            await consumers.InvokeAsync(messageType, message, context, ct);
            return ProcessResult.Completed.Instance;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            run.RecordFailure(ex);
            var settlement = DeadLetterHandler.SettlementFor(run, retryOff: !consumers.RetriesOnFailure(messageType));
            logger.LogError(ex, "Consumer failed for message type {MessageType} — {NextStep}", messageType.Name, DeadLetterHandler.NextStep(settlement));
            return await deadLetters.SettleFailureAsync(settlement, raw, run, DeadLetterCause.Of(ex is ConsumerTimeoutException ? DeadLetterReasons.ConsumerTimedOut : DeadLetterReasons.ConsumerFailed, ex), ct) ?? ProcessResult.Completed.Instance;
        }
    }

    private static string ResultTag(ProcessResult result) => result switch
    {
        ProcessResult.Completed => "completed",
        ProcessResult.Retry => "retry",
        ProcessResult.DeadLetter => "dead_letter"
    };

    /// <summary>The log scope of one message: allocates one small object, and a boxed id only if a logger reads the scope.</summary>
    private sealed class MessageLogScope(IMessageContext context, string? sourceEndpoint) : IReadOnlyList<KeyValuePair<string, object?>>
    {
        public int Count => 4;

        public KeyValuePair<string, object?> this[int index] => index switch
        {
            0 => new("MessageId", context.Id),
            1 => new("CorrelationId", context.CorrelationId),
            2 => new("MessageType", context.MessageType),
            3 => new("SourceEndpoint", sourceEndpoint),
            _ => throw new ArgumentOutOfRangeException(nameof(index))
        };

        public IEnumerator<KeyValuePair<string, object?>> GetEnumerator()
        {
            for (var i = 0; i < Count; i++)
                yield return this[i];
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        public override string ToString() => $"MessageId:{context.Id} CorrelationId:{context.CorrelationId} MessageType:{context.MessageType} SourceEndpoint:{sourceEndpoint}";
    }
}
