using System.Runtime.ExceptionServices;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;

namespace NymBroker.Core.Impl;

/// <summary>The public post and publish methods.</summary>
internal sealed partial class NymBrokerImpl
{
    public Task PostAsync<T>(string endpointName, T message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true) where T : class
        => _sender.PostAsync(endpointName, message, new SplitRule(splitThresholdBytes, compress), ct);

#pragma warning disable RS0026 // see INymBroker.PostRawAsync: the overloads differ in a required parameter
    public Task PostRawAsync(string endpointName, Stream message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true)
        => _sender.PostRawAsync(endpointName, message, new SplitRule(splitThresholdBytes, compress), ct);

    public Task PostRawAsync(string endpointName, ReadOnlyMemory<byte> message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true)
        => _sender.PostRawAsync(endpointName, message, new SplitRule(splitThresholdBytes, compress), ct);
#pragma warning restore RS0026

    public Task PostDeferredAsync<T>(string endpointName, T message, DateTimeOffset deliverAt, CancellationToken ct = default) where T : class
        => _sender.PostDeferredAsync(endpointName, message, deliverAt, ct);

#pragma warning disable RS0026 // see INymBroker.PostRawDeferredAsync: the overloads differ in a required parameter
    public Task PostRawDeferredAsync(string endpointName, Stream message, DateTimeOffset deliverAt, CancellationToken ct = default)
        => _sender.PostRawDeferredAsync(endpointName, message, deliverAt, ct);

    public Task PostRawDeferredAsync(string endpointName, ReadOnlyMemory<byte> message, DateTimeOffset deliverAt, CancellationToken ct = default)
        => _sender.PostRawDeferredAsync(endpointName, message, deliverAt, ct);
#pragma warning restore RS0026

    public Task PostBatchAsync<T>(string endpointName, IEnumerable<T> messages, CancellationToken ct = default,
        int? splitThresholdBytes = null, bool compress = true, Guid? correlationId = null) where T : class
        => _sender.PostBatchAsync(endpointName, messages, new SplitRule(splitThresholdBytes, compress), correlationId, ct);

    public async Task PublishAsync<T>(T message, CancellationToken ct = default) where T : class
    {
        var context = _sender.NewContext(message);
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
        var context = _sender.NewContext(message);   // before the topic lookup, so bytes are rejected even without a topic
        await FanOutTopicAsync(ResolveTopic(topicName), message, context, source: null, ct);
    }

    public async Task PublishBatchAsync<T>(IEnumerable<T> messages, CancellationToken ct = default) where T : class
    {
        // Routes, topic predicates and consumers are evaluated per message, exactly as PublishAsync does.
        foreach (var message in MessageSender.ToBatchList(messages))
            await PublishAsync(message, ct);
    }

    public async Task PublishBatchAsync<T>(string topicName, IEnumerable<T> messages, CancellationToken ct = default) where T : class
    {
        var batch = MessageSender.ToBatchList(messages);
        var contexts = batch.Select(m => (IMessageContext)_sender.NewContext(m)).ToList();   // before the topic lookup, like PublishAsync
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

    private TopicContext ResolveTopic(string name)
    {
        foreach (var topic in _topics)
            if (string.Equals(topic.TopicName, name, StringComparison.OrdinalIgnoreCase))
                return topic;
        throw new InvalidOperationException($"No topic registered with name '{name}'.");
    }
}
