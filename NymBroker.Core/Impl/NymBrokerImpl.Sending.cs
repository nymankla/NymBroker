using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;
using NymBroker.Core.Transform;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    public async Task PostAsync<T>(string endpointName, T message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true) where T : class
    {
        var context = NewContext(message, endpointName);
        using var activity = MessageTracing.StartSendActivity(endpointName, context);
        try
        {
            await PostToEndpointAsync(endpointName, _tracing.SerializeOutgoing(context), splitThresholdBytes, compress, ct);
        }
        catch (Exception ex)
        {
            MessageTracing.RecordSendFailure(activity, ex);
            throw;
        }
    }

#pragma warning disable RS0026 // see INymBroker.PostRawAsync: the overloads differ in a required parameter
    public async Task PostRawAsync(string endpointName, Stream message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true)
    {
        ArgumentNullException.ThrowIfNull(message);
        // From the current position to the end, like Stream.CopyTo — works for non-seekable streams (e.g. a request body).
        using var copy = new MemoryStream();
        await message.CopyToAsync(copy, ct);
        await PostToEndpointAsync(endpointName, copy.ToArray(), splitThresholdBytes, compress, ct);
    }

    // Copied: endpoints may keep the array (the Memory endpoint queues it), so the caller's buffer must not be shared.
    public Task PostRawAsync(string endpointName, ReadOnlyMemory<byte> message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true)
        => PostToEndpointAsync(endpointName, message.ToArray(), splitThresholdBytes, compress, ct);
#pragma warning restore RS0026

    public async Task PostDeferredAsync<T>(string endpointName, T message, DateTimeOffset deliverAt, CancellationToken ct = default) where T : class
    {
        var context = NewContext(message, endpointName);
        // The age checks count from when the message is due: a long deferral must not expire it before its first delivery.
        if (deliverAt.UtcDateTime > context.Created) context.Created = deliverAt.UtcDateTime;

        using var activity = MessageTracing.StartSendActivity(endpointName, context);
        try
        {
            await SendDeferredAsync(endpointName, _tracing.SerializeOutgoing(context), deliverAt, ct);
        }
        catch (Exception ex)
        {
            MessageTracing.RecordSendFailure(activity, ex);
            throw;
        }
    }

#pragma warning disable RS0026 // see INymBroker.PostRawDeferredAsync: the overloads differ in a required parameter
    public async Task PostRawDeferredAsync(string endpointName, Stream message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        using var copy = new MemoryStream();
        await message.CopyToAsync(copy, ct);
        await SendDeferredAsync(endpointName, copy.ToArray(), deliverAt, ct);
    }

    public Task PostRawDeferredAsync(string endpointName, ReadOnlyMemory<byte> message, DateTimeOffset deliverAt, CancellationToken ct = default)
        => SendDeferredAsync(endpointName, message.ToArray(), deliverAt, ct);
#pragma warning restore RS0026

    public async Task PublishAsync<T>(T message, CancellationToken ct = default) where T : class
    {
        var context = NewContext(message);
        // In process: the envelope carries the caller's context, so the process activity is its child.
        var result = await ProcessAsync(_tracing.SerializeOutgoing(context), null, ct);

        // An in-process publish has no transport to redeliver it, so a Retry (e.g. a filter threw, or the
        // dead-letter endpoint failed) surfaces to the caller, as it did before ProcessAsync returned results.
        if (result is ProcessResult.Retry retry)
        {
            if (retry.Exception != null)
                ExceptionDispatchInfo.Capture(retry.Exception).Throw();
            throw new InvalidOperationException(retry.Description ?? "Publishing the message failed.");
        }
    }

    public async Task PublishAsync<T>(string topicName, T message, CancellationToken ct = default) where T : class
    {
        var context = NewContext(message);   // before the topic lookup, so bytes are rejected even without a topic
        await FanOutTopicAsync(ResolveTopic(topicName), message, context, source: null, ct);
    }

    public async Task PostBatchAsync<T>(string endpointName, IEnumerable<T> messages, CancellationToken ct = default,
        int? splitThresholdBytes = null, bool compress = true, Guid? correlationId = null) where T : class
    {
        var batch = ToBatchList(messages);
        var endpoint = ResolvePostTarget(endpointName);   // unknown / read-only throw before anything is sent
        if (batch.Count == 0) return;

        using var activity = MessageTracing.StartSendActivity(endpointName, context: null, batch.Count);   // one for the batch; every envelope carries it
        var wire = new List<byte[]>(batch.Count);
        foreach (var message in batch)
        {
            var context = NewContext(message, endpointName);
            if (correlationId.HasValue) context.CorrelationId = correlationId.Value;

            wire.AddRange(ToWireMessages(endpointName, _tracing.SerializeOutgoing(context), splitThresholdBytes, compress));
        }

        try
        {
            await SendBatchAsync(endpointName, endpoint, wire, ct);
        }
        catch (Exception ex)
        {
            MessageTracing.RecordSendFailure(activity, ex);
            throw;
        }
        LogPostedBatch(batch.Count, wire.Count, endpointName);
    }

    public async Task PublishBatchAsync<T>(IEnumerable<T> messages, CancellationToken ct = default) where T : class
    {
        // Routes, topic predicates and consumers are evaluated per message, exactly as PublishAsync does.
        foreach (var message in ToBatchList(messages))
            await PublishAsync(message, ct);
    }

    public async Task PublishBatchAsync<T>(string topicName, IEnumerable<T> messages, CancellationToken ct = default) where T : class
    {
        var batch = ToBatchList(messages);
        var contexts = batch.Select(m => (IMessageContext)NewContext(m)).ToList();   // before the topic lookup, like PublishAsync
        var topic = ResolveTopic(topicName);
        if (batch.Count == 0) return;

        // Like FanOutTopicAsync: a failure doesn't stop the others, and the first one is thrown at the end.
        var failure = await DeliverToTopicEndpointsAsync(topic, contexts, MessageTypeName.Get(typeof(T)), source: null, ct);

        // Subscribers receive the messages one by one.
        for (var i = 0; i < batch.Count; i++)
        {
            var subscriberFailure = await DeliverToTopicSubscribersAsync(topic, batch[i], contexts[i], ct);
            failure ??= subscriberFailure;
        }
        failure?.Throw();
    }

    /// <summary>
    /// Wraps a message in its envelope — the one place every Post/Publish method creates one. Bytes and streams are
    /// rejected: serialized as a message they would become a Base64 or meaningless payload the receiver drops (#74).
    /// </summary>
    private MessageContext<T> NewContext<T>(T message, string? endpointName = null) where T : class
    {
        if (message is Stream or byte[] or ReadOnlyMemory<byte> or Memory<byte>)
            throw new ArgumentException(
                $"A {message.GetType().Name} is not a message. To post bytes as-is (an existing envelope, or raw input for an input transformer), use PostRawAsync.",
                nameof(message));

        return new MessageContext<T>
        {
            Message = message,
            Address = endpointName is null ? null : EndpointAddress.Create(endpointName),
            Created = _time.GetUtcNow().UtcDateTime
        };
    }

    private static List<T> ToBatchList<T>(IEnumerable<T> messages) where T : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        var list = messages.ToList();
        if (list.Any(static m => m is null))
            throw new ArgumentException("A batch cannot contain null messages.", nameof(messages));
        return list;
    }

    private async Task PostToEndpointAsync(string name, byte[] message, int? splitThresholdBytes, bool compress, CancellationToken ct)
    {
        var endpoint = ResolvePostTarget(name);
        var wire = ToWireMessages(name, message, splitThresholdBytes, compress);
        // The parts of a split message go in one batch: atomic on the endpoints that write a batch in one transaction,
        // so a failure leaves no partial group for the receiver's aggregator to hold and discard.
        if (wire.Count == 1)
            await SendAsync(name, endpoint, wire[0], ct);
        else
            await SendBatchAsync(name, endpoint, wire, ct);
    }

    // Every send to an endpoint goes through SendAsync / SendBatchAsync / SendDeferredAsync, so its output transformer or
    // payload protection sees all of them; every write goes through the EndpointWriter, so
    // its send limit covers all of them.
    private Task SendAsync(string name, IEndPoint endpoint, byte[] envelope, CancellationToken ct)
    {
        var output = ToEndpointFormat(name, envelope);
        return output == null ? Task.CompletedTask : _writer.WriteAsync(name, endpoint, output, ct);
    }

    /// <summary>
    /// The bytes to write to <paramref name="name"/>: the output transformer's (null = skip the message), the envelope with
    /// its payload protected, or the envelope as it is. An endpoint never has both (checked in <c>Build</c>).
    /// </summary>
    private byte[]? ToEndpointFormat(string name, byte[] envelope)
        => _outputTransformers.TryGetValue(name, out var transformer)
            ? Transform(transformer, name, envelope)
            : _protection.ProtectFor(name, envelope);

    private async Task SendDeferredAsync(string name, byte[] envelope, DateTimeOffset deliverAt, CancellationToken ct)
    {
        var endpoint = ResolvePostTarget(name);
        // Transformed or protected now, also for a message the broker holds, so a failure reaches the caller.
        var output = ToEndpointFormat(name, envelope);
        if (output == null) return;

        if (endpoint is IDeferredEndPoint deferred)
        {
            try
            {
                await _writer.WriteDeferredAsync(name, deferred, output, deliverAt, ct);
                return;
            }
            catch (NotSupportedException ex)
            {
                _logger.LogDebug("Endpoint '{Name}' cannot defer this message, so the broker holds it: {Reason}", name, ex.Message);
            }
        }

        ct.ThrowIfCancellationRequested();
        if (deliverAt <= _time.GetUtcNow())
            await _writer.WriteAsync(name, endpoint, output, ct);
        else
            HoldUntilDue(name, endpoint, output, deliverAt);
    }

    private Task SendBatchAsync(string name, IEndPoint endpoint, IReadOnlyList<byte[]> envelopes, CancellationToken ct)
    {
        if (!_outputTransformers.ContainsKey(name) && !_protection.Protects(name))
            return _writer.WriteBatchAsync(name, endpoint, envelopes, ct);
        var output = envelopes.Select(e => ToEndpointFormat(name, e)).OfType<byte[]>().ToList();
        return output.Count == 0 ? Task.CompletedTask : _writer.WriteBatchAsync(name, endpoint, output, ct);
    }

    private byte[]? Transform(IOutputTransformer transformer, string name, byte[] envelope)
    {
        RawMessageContext context;
        try { context = (RawMessageContext)_serializer.Deserialize(envelope.AsSpan()); }
        catch (Exception ex)
        {
            throw new InvalidOperationException(
                $"Endpoint '{name}' has an output transformer, which needs a NymBroker envelope; the bytes sent to it are not one.", ex);
        }
        return transformer.Transform(context, name);
    }

    private TopicContext ResolveTopic(string name)
    {
        foreach (var topic in _topics)
            if (string.Equals(topic.TopicName, name, StringComparison.OrdinalIgnoreCase))
                return topic;
        throw new InvalidOperationException($"No topic registered with name '{name}'.");
    }

    private IEndPoint ResolvePostTarget(string name)
    {
        if (!_endpoints.TryGetValue(name, out var endpoint))
            throw new InvalidOperationException($"No endpoint registered with name '{name}'.");
        if (endpoint.Mode == EndpointMode.ReadOnly)
            throw new InvalidOperationException($"Endpoint '{name}' is read-only and cannot receive posted messages.");
        return endpoint;
    }

    /// <summary>
    /// The envelope(s) to send for one serialized message: the message itself, or — when it is larger than
    /// <paramref name="splitThresholdBytes"/> as written — its (optionally compressed) <see cref="SplitMessage"/> parts,
    /// in order, each at most that size. With payload protection they are returned protected, and the send path leaves
    /// them as they are, so the size that is checked is the size written (#187).
    /// </summary>
    private List<byte[]> ToWireMessages(string name, byte[] message, int? splitThresholdBytes, bool compress)
    {
        if (splitThresholdBytes is not { } threshold) return [message];
        if (_outputTransformers.ContainsKey(name))
            throw new InvalidOperationException(
                $"Endpoint '{name}' has an output transformer, so its messages cannot be split: the parts would not be in the destination's format.");
        var whole = _protection.ProtectFor(name, message);
        if (whole.Length <= threshold) return [whole];

        var (payload, compressionName) = compress ? TryCompress(message) : (message, null);
        var parts = SplitToFit(new PartTarget(name, compressionName, _time.GetUtcNow().UtcDateTime), payload, splitThresholdBytes: threshold);

        _logger.LogDebug(
            "Splitting message of {Size} bytes ({PayloadSize} bytes after compression) into {Count} part(s) for endpoint '{Endpoint}' (threshold={Threshold} bytes, compression={Compression})",
            message.Length, payload.Length, parts.Count, name, threshold, compressionName ?? "none");
        return parts;
    }

    /// <summary>Where the parts of one split message go, and what every part of it shares.</summary>
    private readonly record struct PartTarget(string Endpoint, string? Compression, DateTime Created);

    /// <summary>
    /// The written parts of the payload, each at most <paramref name="splitThresholdBytes"/> bytes: envelope, Base64, JSON escaping
    /// and payload protection included. The chunk size starts from the cost of an empty part and Base64's 4 bytes per 3,
    /// and shrinks by the overshoot while escaping or protection still makes a part too large.
    /// </summary>
    private List<byte[]> SplitToFit(PartTarget target, byte[] payload, int splitThresholdBytes)
    {
        // An empty part with the widest counters: what every part costs besides its body.
        var overhead = WirePart(target, new SplitMessage
        {
            CorrelationId = Guid.NewGuid(), CorrelationSequence = int.MaxValue, GroupSize = int.MaxValue, Body = "", Compression = target.Compression
        }).Length;

        for (var chunk = (splitThresholdBytes - overhead) / 4 * 3; chunk >= 3;)
        {
            var parts = SplitPayload(payload, chunk, target.Compression).Select(part => WirePart(target, part)).ToList();
            var largest = parts.Max(static part => part.Length);
            if (largest <= splitThresholdBytes) return parts;
            chunk = (int)((long)chunk * (splitThresholdBytes - overhead) / (largest - overhead)) / 3 * 3 - 3;
        }
        throw new ArgumentOutOfRangeException(nameof(splitThresholdBytes), splitThresholdBytes,
            $"A split threshold of {splitThresholdBytes} bytes is too small for endpoint '{target.Endpoint}': the envelope of one part takes {overhead} bytes, so the threshold must be at least {overhead + 4}.");
    }

    /// <summary>One part as it is written to the endpoint: its envelope, protected when the endpoint protects payloads.</summary>
    private byte[] WirePart(PartTarget target, SplitMessage part)
        => _protection.ProtectFor(target.Endpoint, _tracing.SerializeOutgoing(new MessageContext<SplitMessage>
        {
            Message = part,
            Address = EndpointAddress.Create(target.Endpoint),
            Created = target.Created
        }));

    /// <summary>The compressed bytes and the codec name, or the original bytes and null when compression doesn't make them smaller (e.g. already-compressed or binary data).</summary>
    private (byte[] Payload, string? CompressionName) TryCompress(byte[] message)
    {
        var compressed = _compressor.Compress(message);
        return compressed.Length < message.Length ? (compressed, _compressor.Name) : (message, null);
    }

    /// <summary>Splits the payload into <see cref="SplitMessage"/> parts of at most <paramref name="chunkBytes"/> raw bytes, each tagged with the compression used.</summary>
    private List<SplitMessage> SplitPayload(byte[] payload, int chunkBytes, string? compressionName)
    {
        var parts = _splitter.Split(payload, new DefaultSplitCondition(chunkBytes)).ToList();
        if (parts.Count == 0)
        {
            // Compression alone brought the payload under the threshold, so the splitter saw nothing to do. It still
            // has to travel as a SplitMessage carrier (compressed bytes aren't valid JSON on their own): one part.
            parts.Add(new SplitMessage
            {
                CorrelationId = Guid.NewGuid(),
                CorrelationSequence = 0,
                GroupSize = 1,
                Body = Convert.ToBase64String(payload)
            });
        }

        if (compressionName != null)
            foreach (var part in parts) part.Compression = compressionName;
        return parts;
    }

    [LoggerMessage(LogLevel.Debug, "Posted a batch of {Count} message(s) ({WireCount} envelope(s)) to endpoint '{Endpoint}'")]
    private partial void LogPostedBatch(int count, int wireCount, string endpoint);
}
