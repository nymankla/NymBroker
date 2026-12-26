using System.Collections;
using System.Text;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.Serialize;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    public Task<ProcessResult> ProcessAsync(string raw, string? sourceEndpoint = null, CancellationToken ct = default)
        => ProcessAsync(Encoding.UTF8.GetBytes(raw), sourceEndpoint, ct);

    public async Task<ProcessResult> ProcessAsync(byte[] raw, string? sourceEndpoint = null, CancellationToken ct = default)
    {
        if (_startInitiated && !_started && await WaitForStartAsync(sourceEndpoint, ct) is { } notStarted)
            return notStarted;

        var tags = new TagList { { "source", sourceEndpoint ?? "unknown" } };
        NymBrokerDiagnostics.MessagesReceived.Add(1, tags);
        var startedAt = Stopwatch.GetTimestamp();
        // Decoded first, so the activity can continue the trace context the envelope carries.
        var decoding = Decode(raw, sourceEndpoint);
        using var activity = _tracing.StartProcessActivity(sourceEndpoint, decoding.Context);
        var run = new ProcessingRun(sourceEndpoint, UsesNativeDeadLetter(sourceEndpoint), activity, tags);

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
        _logger.LogError(ex, "Processing failed for a message from {Source}; returning Retry to the endpoint", run.Source);
        return new ProcessResult.Retry(ex);
    }

    private static void RecordProcessingDuration(TagList tags, ProcessingRun run, ProcessResult? result, long startedAt)
    {
        tags.Add("outcome", run.Failed ? "failure" : "success");
        tags.Add("result", result is { } done ? ResultTag(done) : "cancelled");
        NymBrokerDiagnostics.ProcessingDuration.Record(Stopwatch.GetElapsedTime(startedAt).TotalMilliseconds, tags);
    }

    /// <summary>
    /// Holds a message received while the broker is starting. Returns null once it has started, or Retry if the start
    /// failed: the listener that delivered the message is being stopped, and the transport redelivers it.
    /// </summary>
    private async Task<ProcessResult?> WaitForStartAsync(string? sourceEndpoint, CancellationToken ct)
    {
        try
        {
            await _startGate.Task.WaitAsync(ct);
            return null;
        }
        catch (BrokerStartFailedException ex)
        {
            _logger.LogWarning("A message from {Source} arrived while the broker failed to start; returning Retry to the endpoint", sourceEndpoint);
            return new ProcessResult.Retry(ex);
        }
    }

    /// <summary>Faults the start gate; never leaves the broker.</summary>
    private sealed class BrokerStartFailedException(Exception inner)
        : Exception("The broker failed to start, so the message was not processed.", inner);

    /// <summary>One received message on its way through the pipeline; a split message's parts and whole share one.</summary>
    private sealed class ProcessingRun(string? source, bool nativeDeadLetter, Activity? activity, TagList tags)
    {
        private readonly TagList _tags = tags;

        public string? Source { get; } = source;

        /// <summary>
        /// The transport has its own dead-letter queue and settles failures itself (Retry / DeadLetter); for all others
        /// the broker posts to its dead-letter endpoint and reports Completed.
        /// </summary>
        public bool NativeDeadLetter { get; } = nativeDeadLetter;

        /// <summary>
        /// Set while a reassembled split message is processed whose source could only dead-letter the last part of it: the
        /// broker posts the whole message to its dead-letter endpoint instead (#254). Retries are left to the source.
        /// </summary>
        public bool BrokerKeepsDeadLetter { get; set; }

        /// <summary>The parts of the reassembled message arrived encrypted, so the whole is encrypted again before it is stored.</summary>
        public bool PartsWereProtected { get; set; }

        public bool EndpointKeepsDeadLetter => NativeDeadLetter && !BrokerKeepsDeadLetter;

        public Activity? Activity { get; } = activity;
        public bool Failed { get; private set; }

        /// <summary>
        /// The message was dead-lettered, by the endpoint or by the broker (posted to its dead-letter endpoint, or dropped
        /// when none is configured). The broker then reports Completed for a non-native source, although nothing processed it.
        /// </summary>
        public bool DeadLettered { get; private set; }

        public void MarkDeadLettered() => DeadLettered = true;

        public void RecordFailure(Exception? exception = null)
        {
            if (Failed) return;
            Failed = true;
            NymBrokerDiagnostics.MessagesFailed.Add(1, in _tags);
            if (exception != null)
                Activity?.SetTag("error.type", exception.GetType().FullName);
            Activity?.SetStatus(ActivityStatusCode.Error);
        }
    }

    private async Task<ProcessResult> ProcessMessageAsync(byte[] raw, Decoding decoding, ProcessingRun run, CancellationToken ct)
    {
        await _wireTaps.SendAsync(raw, ct);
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
        using var logScope = _logger.BeginScope(new MessageLogScope(decoded, run.Source));

        // Expired messages are forwarded to the dead letter endpoint (if configured)
        // and then discarded before reaching filters, routing, or consumer dispatch.
        if (CheckExpired(decoded, run.Source) is { } expired)
            return await DeadLetterAsync(raw, run, new DeadLetterCause(DeadLetterReasons.Expired, expired, null), ct);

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
        var messageType = _messageTypeRegistry.Resolve(context.MessageType);

        if (messageType == typeof(SplitMessage))
        {
            return TryReadSplitPart(context, out var split, out var unreadable)
                ? await ProcessSplitPartAsync(raw, split, context, run, ct)
                : await DeadLetterUnreadableAsync(raw, unreadable, run, ct);
        }

        // Claimed after reassembly, so a split message is claimed once by its own ID, not per part.
        return _idempotencyStore is not null
            ? await ProcessIdempotentlyAsync(raw, context, messageType, run, ct)
            : await RouteAndDispatchAsync(raw, context, messageType, run, ct);
    }

    /// <summary>
    /// The received bytes decoded before processing starts: exactly one of the cases, so a <c>switch</c> over it is
    /// checked for completeness. <c>default</c> holds no case and is never produced.
    /// </summary>
    private union Decoding(Decoding.Decoded, Decoding.Dropped, Decoding.Undecodable, Decoding.TransformerFailed)
    {
        /// <summary>The envelope was read; processing continues with it.</summary>
        public sealed record Decoded(RawMessageContext Context);

        /// <summary>The input transformer returned null: the message is completed without processing.</summary>
        public sealed record Dropped
        {
            public static readonly Dropped Instance = new();
        }

        /// <summary>The bytes are not a readable envelope (or could not be decrypted): dead-lettered.</summary>
        public sealed record Undecodable(Exception Error);

        /// <summary>The input transformer threw; rethrown once processing has started, so the message is retried.</summary>
        public sealed record TransformerFailed(ExceptionDispatchInfo Failure);

        /// <summary>The decoded context, for continuing the sender's trace before processing starts; null otherwise.</summary>
        public RawMessageContext? Context => this switch
        {
            Decoded d => d.Context,
            _ => null
        };
    }

    /// <summary>
    /// Decodes the raw bytes with the source's input transformer, the global one, or the envelope serializer, and then
    /// decrypts a protected payload. Never throws.
    /// </summary>
    /// <param name="reassembled">The bytes are a reassembled split message, whose parts were checked for protection.</param>
    private Decoding Decode(byte[] raw, string? sourceEndpoint, bool reassembled = false)
    {
        var transformer = sourceEndpoint != null && _endpointTransformers.TryGetValue(sourceEndpoint, out var epT)
            ? epT
            : _globalInputTransformer;

        if (transformer != null)
        {
            try
            {
                return transformer.Transform(raw.AsSpan(), sourceEndpoint) is { } transformed
                    ? new Decoding.Decoded(transformed)
                    : Decoding.Dropped.Instance;
            }
            catch (Exception ex) { return new Decoding.TransformerFailed(ExceptionDispatchInfo.Capture(ex)); }
        }

        try
        {
            var context = _serializer.DeserializeRaw(raw.AsSpan());
            _protection.UnprotectReceived(context, sourceEndpoint, reassembled);
            return new Decoding.Decoded(context);
        }
        catch (Exception ex) { return new Decoding.Undecodable(ex); }
    }

    private Task<ProcessResult> DeadLetterUndecodableAsync(byte[] raw, Exception error, ProcessingRun run, CancellationToken ct)
    {
        run.RecordFailure(error);
        if (error is Protection.PayloadProtectionException protection)
        {
            // The exception's message says what failed; its inner exception (e.g. an authentication tag mismatch) is logged too.
            _logger.LogError(error.InnerException, "Rejected a message from {Source}: {Reason}. {Description}", run.Source, protection.Reason, error.Message);
            return DeadLetterAsync(raw, run, new DeadLetterCause(protection.Reason, error.Message, error.InnerException), ct);
        }

        _logger.LogError(error, "Failed to deserialize message from {Source}", run.Source);
        return DeadLetterAsync(raw, run, DeadLetterCause.Of(DeadLetterReasons.DeserializationFailed, error), ct);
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

        var age = _time.GetUtcNow().UtcDateTime - context.Created;
        NymBrokerDiagnostics.MessageAge.Record(Math.Max(0, age.TotalSeconds),
            new KeyValuePair<string, object?>("source", sourceEndpoint));

        if (!(age > _maxMessageAge)) return null;

        var maxAge = _maxMessageAge.Value;
        _logger.LogWarning(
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

    /// <summary>Routes, fans out to topics and dispatches to the consumer — the part of processing an idempotency claim covers.</summary>
    /// <remarks>Not <c>async</c>: it only picks the method, so every message saves a state machine. Both callers await it.</remarks>
    private Task<ProcessResult> RouteAndDispatchAsync(byte[] raw, RawMessageContext context, Type? messageType, ProcessingRun run, CancellationToken ct)
    {
        return Plan(context, messageType) switch   // no discard arm: a new RoutingPlan case is a compile error here
        {
            RoutingPlan.Matched matched => DeliverAsync(raw, matched, run, ct),
            RoutingPlan.ConditionFailed failed => DeadLetterConditionFailedAsync(raw, failed, run, ct),
            RoutingPlan.PayloadUnreadable unreadable => DeadLetterUnreadableAsync(raw, unreadable.Cause, run, ct),
            RoutingPlan.Unmatched => DispatchUnroutedAsync(raw, context, messageType, run, ct)
        };
    }

    /// <summary>No route or topic matched: the message type's consumer gets it.</summary>
    private async Task<ProcessResult> DispatchUnroutedAsync(byte[] raw, RawMessageContext context, Type? messageType, ProcessingRun run, CancellationToken ct)
    {
        if (messageType == null)
        {
            _logger.LogWarning("No consumer or route for unresolved message type '{MessageType}' from {Source}", context.MessageType, run.Source);
            return ProcessResult.Completed.Instance;
        }

        return await DispatchToConsumerAsync(raw, context, messageType, run, ct);
    }

    /// <summary>
    /// Reads the payload as <paramref name="messageType"/>. If that fails, or the payload is null, returns false and the
    /// reason to dead-letter: the same bytes fail the same way on a redelivery (#256). Any exception type, because the
    /// message type's own constructor or converter may throw.
    /// </summary>
    private bool TryReadPayload(RawMessageContext context, Type messageType, [NotNullWhen(true)] out object? message, out DeadLetterCause unreadable)
    {
        unreadable = default;
        try
        {
            message = _serializer.DeserializeMessageObjectRegistered(context, messageType);
            if (message is not null) return true;
            unreadable = new DeadLetterCause(DeadLetterReasons.PayloadDeserializationFailed, $"The payload is null, not a {messageType.Name}", null);
        }
        catch (Exception ex)
        {
            message = null;
            unreadable = new DeadLetterCause(DeadLetterReasons.PayloadDeserializationFailed,
                $"The payload could not be read as {messageType.Name}: {ex.Message}", ex);
        }
        return false;
    }

    private Task<ProcessResult> DeadLetterUnreadableAsync(byte[] raw, DeadLetterCause unreadable, ProcessingRun run, CancellationToken ct)
    {
        run.RecordFailure(unreadable.Exception);
        _logger.LogError(unreadable.Exception, "A message from {Source} is dead-lettered: {Description}", run.Source, unreadable.Description);
        return DeadLetterAsync(raw, run, unreadable, ct);
    }

    /// <summary>Dispatches to the message type's consumer; a failing consumer is settled by <see cref="SettlementFor"/>.</summary>
    private async ValueTask<ProcessResult> DispatchToConsumerAsync(byte[] raw, RawMessageContext context, Type messageType, ProcessingRun run, CancellationToken ct)
    {
        // Checked before deserializing: the payload is untrusted, so it is only turned into an object that a consumer takes.
        if (!_consumerDispatcher.HasConsumer(messageType))
        {
            _logger.LogWarning("No consumer registered for message type '{MessageType}' from {Source}", messageType.Name, run.Source);
            return ProcessResult.Completed.Instance;
        }

        if (!TryReadPayload(context, messageType, out var message, out var unreadable))
            return await DeadLetterUnreadableAsync(raw, unreadable, run, ct);

        try
        {
            await _consumers.InvokeAsync(messageType, message, context, ct);
            return ProcessResult.Completed.Instance;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            run.RecordFailure(ex);
            var settlement = SettlementFor(run, retryOff: _noRetryMessageTypes.Contains(messageType));
            _logger.LogError(ex, "Consumer failed for message type {MessageType} — {NextStep}", messageType.Name, NextStep(settlement));
            return await SettleFailureAsync(settlement, raw, run, DeadLetterCause.Of(ex is ConsumerTimeoutException ? DeadLetterReasons.ConsumerTimedOut : DeadLetterReasons.ConsumerFailed, ex), ct) ?? ProcessResult.Completed.Instance;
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
