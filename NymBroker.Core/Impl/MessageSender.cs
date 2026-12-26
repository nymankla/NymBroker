using System.Collections.Frozen;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.Outbox;
using NymBroker.Core.Serialize;
using NymBroker.Core.Transform;

namespace NymBroker.Core.Impl;

/// <summary>
/// Sends messages to endpoints: what the application posts, and what the broker itself forwards, taps and dead-letters.
/// Every send goes through <see cref="SendAsync"/>, <see cref="SendBatchAsync"/> or <see cref="SendDeferredAsync"/>, so an
/// endpoint's output transformer or payload protection sees all of them; every write goes through the
/// <see cref="EndpointWriter"/>, so its send limit covers all of them.
/// </summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed partial class MessageSender(
    EndpointRegistry endpoints,
    EndpointWriter writer,
    EndpointProtection protection,
    MessageTracing tracing,
    MessageSplitter splitter,
    MessageSerializerJson serializer,
    TimeProvider time,
    ILogger logger)
{
    private FrozenDictionary<string, IOutputTransformer> _outputTransformers = Registry.Empty<IOutputTransformer>();

    /// <summary>Deferred messages the broker holds for endpoints that cannot defer them.</summary>
    public HeldMessages Held { get; } = new(writer, logger);

    /// <summary>The endpoints that have an output transformer.</summary>
    public IReadOnlyList<string> TransformedEndpoints => _outputTransformers.Keys;

    public bool HasOutputTransformer(string endpoint) => _outputTransformers.ContainsKey(endpoint);

    /// <summary>Transforms every message sent to <paramref name="endpoint"/> into the destination's format (#83, configuration time).</summary>
    public void AddOutputTransformer(IOutputTransformer transformer, string endpoint)
    {
        ArgumentNullException.ThrowIfNull(transformer);
        ArgumentException.ThrowIfNullOrEmpty(endpoint);
        _outputTransformers = Registry.With(_outputTransformers, endpoint, transformer);
    }

    public async Task PostAsync<T>(string endpointName, T message, SplitRule split, CancellationToken ct) where T : class
    {
        var context = NewContext(message, endpointName);
        using var activity = MessageTracing.StartSendActivity(endpointName, context);
        try
        {
            await PostToEndpointAsync(endpointName, tracing.SerializeOutgoing(context), split, ct);
        }
        catch (Exception ex)
        {
            MessageTracing.RecordSendFailure(activity, ex);
            throw;
        }
    }

    public async Task PostRawAsync(string endpointName, Stream message, SplitRule split, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(message);
        // From the current position to the end, like Stream.CopyTo — works for non-seekable streams (e.g. a request body).
        using var copy = new MemoryStream();
        await message.CopyToAsync(copy, ct);
        await PostToEndpointAsync(endpointName, copy.ToArray(), split, ct);
    }

    // Copied: endpoints may keep the array (the Memory endpoint queues it), so the caller's buffer must not be shared.
    public Task PostRawAsync(string endpointName, ReadOnlyMemory<byte> message, SplitRule split, CancellationToken ct)
        => PostToEndpointAsync(endpointName, message.ToArray(), split, ct);

    public async Task PostDeferredAsync<T>(string endpointName, T message, DateTimeOffset deliverAt, CancellationToken ct) where T : class
    {
        var context = NewContext(message, endpointName);
        // The age checks count from when the message is due: a long deferral must not expire it before its first delivery.
        if (deliverAt.UtcDateTime > context.Created) context.Created = deliverAt.UtcDateTime;

        using var activity = MessageTracing.StartSendActivity(endpointName, context);
        try
        {
            await SendDeferredAsync(endpointName, tracing.SerializeOutgoing(context), deliverAt, ct);
        }
        catch (Exception ex)
        {
            MessageTracing.RecordSendFailure(activity, ex);
            throw;
        }
    }

    public async Task PostRawDeferredAsync(string endpointName, Stream message, DateTimeOffset deliverAt, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(message);
        using var copy = new MemoryStream();
        await message.CopyToAsync(copy, ct);
        await SendDeferredAsync(endpointName, copy.ToArray(), deliverAt, ct);
    }

    public Task PostRawDeferredAsync(string endpointName, ReadOnlyMemory<byte> message, DateTimeOffset deliverAt, CancellationToken ct)
        => SendDeferredAsync(endpointName, message.ToArray(), deliverAt, ct);

    public async Task PostBatchAsync<T>(string endpointName, IEnumerable<T> messages, SplitRule split, Guid? correlationId, CancellationToken ct) where T : class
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

            wire.AddRange(ToWireMessages(endpointName, tracing.SerializeOutgoing(context), split));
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

    /// <summary>
    /// Wraps a message in its envelope — the one place every Post/Publish method creates one. Bytes and streams are
    /// rejected: serialized as a message they would become a Base64 or meaningless payload the receiver drops (#74).
    /// </summary>
    public MessageContext<T> NewContext<T>(T message, string? endpointName = null) where T : class
    {
        if (message is Stream or byte[] or ReadOnlyMemory<byte> or Memory<byte>)
            throw new ArgumentException(
                $"A {message.GetType().Name} is not a message. To post bytes as-is (an existing envelope, or raw input for an input transformer), use PostRawAsync.",
                nameof(message));

        return new MessageContext<T>
        {
            Message = message,
            Address = endpointName is null ? null : EndpointAddress.Create(endpointName),
            Created = time.GetUtcNow().UtcDateTime
        };
    }

    /// <summary>The messages of a batch, enumerated once.</summary>
    /// <exception cref="ArgumentException">One of them is null.</exception>
    public static List<T> ToBatchList<T>(IEnumerable<T> messages) where T : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        var list = messages.ToList();
        if (list.Any(static m => m is null))
            throw new ArgumentException("A batch cannot contain null messages.", nameof(messages));
        return list;
    }

    private async Task PostToEndpointAsync(string name, byte[] message, SplitRule split, CancellationToken ct)
    {
        var endpoint = ResolvePostTarget(name);
        var wire = ToWireMessages(name, message, split);
        // The parts of a split message go in one batch: atomic on the endpoints that write a batch in one transaction,
        // so a failure leaves no partial group for the receiver's aggregator to hold and discard.
        if (wire.Count == 1)
            await SendAsync(name, endpoint, wire[0], ct);
        else
            await SendBatchAsync(name, endpoint, wire, ct);
    }

    /// <summary>Sends one envelope, in the endpoint's format.</summary>
    public Task SendAsync(string name, IEndPoint endpoint, byte[] envelope, CancellationToken ct)
    {
        var output = ToEndpointFormat(name, envelope);
        return output == null ? Task.CompletedTask : writer.WriteAsync(name, endpoint, output, ct);
    }

    /// <summary>
    /// The bytes to write to <paramref name="name"/>: the output transformer's (null = skip the message), the envelope with
    /// its payload protected, or the envelope as it is. An endpoint never has both (checked in <c>Build</c>).
    /// </summary>
    private byte[]? ToEndpointFormat(string name, byte[] envelope)
        => _outputTransformers.TryGetValue(name, out var transformer)
            ? Transform(transformer, name, envelope)
            : protection.ProtectFor(name, envelope);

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
                await writer.WriteDeferredAsync(name, deferred, output, deliverAt, ct);
                return;
            }
            catch (NotSupportedException ex)
            {
                logger.LogDebug("Endpoint '{Name}' cannot defer this message, so the broker holds it: {Reason}", name, ex.Message);
            }
        }

        ct.ThrowIfCancellationRequested();
        if (deliverAt <= time.GetUtcNow())
            await writer.WriteAsync(name, endpoint, output, ct);
        else
            Held.Add(name, endpoint, output, deliverAt);
    }

    /// <summary>Sends the envelopes as one batch, each in the endpoint's format.</summary>
    public Task SendBatchAsync(string name, IEndPoint endpoint, IReadOnlyList<byte[]> envelopes, CancellationToken ct)
    {
        if (!_outputTransformers.ContainsKey(name) && !protection.Protects(name))
            return writer.WriteBatchAsync(name, endpoint, envelopes, ct);
        var output = envelopes.Select(e => ToEndpointFormat(name, e)).OfType<byte[]>().ToList();
        return output.Count == 0 ? Task.CompletedTask : writer.WriteBatchAsync(name, endpoint, output, ct);
    }

    private byte[]? Transform(IOutputTransformer transformer, string name, byte[] envelope)
    {
        RawMessageContext context;
        try { context = (RawMessageContext)serializer.Deserialize(envelope.AsSpan()); }
        catch (Exception ex)
        {
            throw new InvalidOperationException(
                $"Endpoint '{name}' has an output transformer, which needs a NymBroker envelope; the bytes sent to it are not one.", ex);
        }
        return transformer.Transform(context, name);
    }

    private IEndPoint ResolvePostTarget(string name)
    {
        if (!endpoints.TryGetValue(name, out var endpoint))
            throw new InvalidOperationException($"No endpoint registered with name '{name}'.");
        if (endpoint.Mode == EndpointMode.ReadOnly)
            throw new InvalidOperationException($"Endpoint '{name}' is read-only and cannot receive posted messages.");
        return endpoint;
    }

    /// <summary>The envelope(s) to write for one serialized message: itself, or its parts when it is split.</summary>
    private List<byte[]> ToWireMessages(string name, byte[] message, SplitRule split)
    {
        if (split.ThresholdBytes is not { } threshold) return [message];
        if (_outputTransformers.ContainsKey(name))
            throw new InvalidOperationException(
                $"Endpoint '{name}' has an output transformer, so its messages cannot be split: the parts would not be in the destination's format.");
        return splitter.Split(name, message, threshold, split.Compress);
    }

    // --- The transactional outbox: the envelope is made when the message is written, sent when it is due ---

    /// <summary>The envelope for an outbox post, made as <see cref="PostAsync{T}"/> or <see cref="PostDeferredAsync{T}"/> would.</summary>
    public OutboxMessage CreateOutboxMessage<T>(string endpointName, T message, DateTimeOffset? deliverAt) where T : class
    {
        ResolvePostTarget(endpointName);   // unknown / read-only throw now, not when the dispatcher sends
        var context = NewContext(message, endpointName);
        if (deliverAt is { } due && due.UtcDateTime > context.Created) context.Created = due.UtcDateTime;

        // The context of the caller (e.g. the web request) that writes the message: the consumer continues its trace.
        return new OutboxMessage(endpointName, tracing.SerializeOutgoing(context), deliverAt);
    }

    public OutboxMessage CreateRawOutboxMessage(string endpointName, ReadOnlyMemory<byte> message)
    {
        ResolvePostTarget(endpointName);
        return new OutboxMessage(endpointName, message.ToArray());
    }

    public bool CanSendTo(string endpointName)
        => endpoints.TryGetValue(endpointName, out var endpoint) && endpoint.Mode != EndpointMode.ReadOnly;

    /// <summary>
    /// Sends a claimed outbox message through the output transformer. One not yet due on the broker's clock (the database
    /// clock released it) goes the deferred way, so it is never delivered early.
    /// </summary>
    public Task SendFromOutboxAsync(ClaimedOutboxMessage message, CancellationToken ct)
        => message.DeliverAt is { } due && due > time.GetUtcNow()
            ? SendDeferredAsync(message.EndpointName, message.Body, due, ct)
            : SendAsync(message.EndpointName, ResolvePostTarget(message.EndpointName), message.Body, ct);

    [LoggerMessage(LogLevel.Debug, "Posted a batch of {Count} message(s) ({WireCount} envelope(s)) to endpoint '{Endpoint}'")]
    private partial void LogPostedBatch(int count, int wireCount, string endpoint);
}
