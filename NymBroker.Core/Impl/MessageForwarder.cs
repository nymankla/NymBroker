using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Serialize;

namespace NymBroker.Core.Impl;

/// <summary>Delivers messages to the routes and topics they matched, and to a topic the application publishes to.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed partial class MessageForwarder(
    EndpointRegistry endpoints,
    MessageSender sender,
    MessageTracing tracing,
    SubscriberDispatcher subscribers,
    DeadLetterHandler deadLetters,
    ILogger logger)
{
    /// <summary>
    /// Delivers to every matched route, then every matched topic. A failed destination doesn't stop the others; once all
    /// were tried, the first failure is settled through <see cref="DeadLetterHandler.SettlementFor"/>, as a failed consumer is (#241), so
    /// one message gives at most one dead-letter copy.
    /// </summary>
    public async Task<ProcessResult> DeliverAsync(byte[] raw, RoutingPlan.Matched plan, ProcessingRun run, CancellationToken ct)
    {
        var routeFailure = await RouteToDestinationsAsync(plan, run, ct);
        var topicFailure = await FanOutToTopicsAsync(plan, run, ct);
        if ((routeFailure ?? topicFailure) is not { } failure) return ProcessResult.Completed.Instance;

        run.RecordFailure(failure.Exception);
        return await deadLetters.SettleFailureAsync(DeadLetterHandler.SettlementFor(run, retryOff: false), raw, run, failure, ct) ?? ProcessResult.Completed.Instance;
    }

    /// <summary>Sends a copy to every matched route's destination; returns the first failure (null if none), each one logged.</summary>
    private async ValueTask<DeadLetterCause?> RouteToDestinationsAsync(RoutingPlan.Matched plan, ProcessingRun run, CancellationToken ct)
    {
        if (plan.Routes is not { } routes) return null;

        var messageTypeName = plan.Context.MessageType ?? plan.MessageType?.FullName ?? typeof(IAnyMessage).FullName!;
        DeadLetterCause? failure = null;
        foreach (var route in routes)
        {
            try
            {
                await RouteToAsync(route.DestinationEndpoint, plan.Context, messageTypeName, run.Source, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                logger.LogError(ex, "Route to '{Destination}' failed to deliver message — {NextStep}",
                    route.DestinationEndpoint, DeadLetterHandler.NextStep(DeadLetterHandler.SettlementFor(run, retryOff: false)));
                failure ??= DeadLetterCause.Of(DeadLetterReasons.RouteDeliveryFailed, ex);
            }
        }
        return failure;
    }

    /// <param name="source">The endpoint the message was received on; null for a publish.</param>
    private async Task RouteToAsync(string destination, RawMessageContext context, string messageTypeName, string? source, CancellationToken ct)
    {
        if (!TryGetForwardTarget(destination, topic: null, out var endpoint)) return;

        using var activity = MessageTracing.StartSendActivity(destination, context);
        var target = new ForwardTarget(destination, endpoint, RoutedTags(source, destination, messageTypeName, "route"));
        await ForwardAsync(target, [SerializeForwarded(context, destination, source)], activity, ct);
        LogRouted(messageTypeName, source, destination);
    }

    /// <summary>Delivers to every matched topic; returns the first failure (null if none), each one logged.</summary>
    private async ValueTask<DeadLetterCause?> FanOutToTopicsAsync(RoutingPlan.Matched plan, ProcessingRun run, CancellationToken ct)
    {
        if (plan.Topics is not { } topics) return null;

        DeadLetterCause? failure = null;
        foreach (var topic in topics)
        {
            try
            {
                await FanOutTopicAsync(topic, plan.Payload, plan.Context, run.Source, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                logger.LogError(ex, "Topic '{Topic}' failed to deliver message — {NextStep}",
                    topic.TopicName, DeadLetterHandler.NextStep(DeadLetterHandler.SettlementFor(run, retryOff: false)));
                failure ??= DeadLetterCause.Of(DeadLetterReasons.TopicDeliveryFailed, ex);
            }
        }
        return failure;
    }

    private static void RecordRouted(TagList tags, int count, string outcome)
    {
        tags.Add("outcome", outcome);
        NymBrokerDiagnostics.MessagesRouted.Add(count, tags);
    }

    /// <summary>
    /// Delivers to every endpoint of the topic, then to its subscribers. A failure doesn't stop the others (#255): each one
    /// is logged, and the first is thrown once all were tried.
    /// </summary>
    /// <param name="source">The endpoint the message was received on; null for a publish.</param>
    public async Task FanOutTopicAsync(
        TopicContext topic,
        object? message,
        IMessageContext context,
        string? source,
        CancellationToken ct)
    {
        var failure = await DeliverToTopicEndpointsAsync(topic, [context],
            context.MessageType ?? (message != null ? MessageTypeName.Get(message.GetType()) : "unknown"), source, ct);

        if (message != null)
        {
            var subscriberFailure = await DeliverToTopicSubscribersAsync(topic, message, context, ct);
            failure ??= subscriberFailure;
        }
        failure?.Throw();
    }

    /// <summary>As <see cref="FanOutTopicAsync"/> for a published batch: one batch per endpoint, then the subscribers one message at a time.</summary>
    /// <param name="contexts">The envelope of each message, in the same order.</param>
    public async Task FanOutBatchAsync<T>(TopicContext topic, List<T> batch, List<IMessageContext> contexts, CancellationToken ct) where T : class
    {
        var failure = await DeliverToTopicEndpointsAsync(topic, contexts, MessageTypeName.Get(typeof(T)), source: null, ct);

        for (var i = 0; i < batch.Count; i++)
        {
            var subscriberFailure = await DeliverToTopicSubscribersAsync(topic, batch[i], contexts[i], ct);
            failure ??= subscriberFailure;
        }
        failure?.Throw();
    }

    /// <summary>Calls every subscriber of the topic; returns their failure (null if none), each one logged by the dispatcher.</summary>
    private async Task<ExceptionDispatchInfo?> DeliverToTopicSubscribersAsync(TopicContext topic, object message, IMessageContext context, CancellationToken ct)
    {
        if (topic.SubscriberDispatchers.Count == 0) return null;
        try
        {
            await subscribers.DispatchAsync(topic.SubscriberDispatchers, topic.MessageType, message, context, ct);
            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            return ExceptionDispatchInfo.Capture(ex);
        }
    }

    /// <summary>
    /// Sends a copy of each message to every subscriber endpoint of the topic: one <c>PostAsync</c> for a single message,
    /// one <see cref="IEndPoint.PostBatchAsync"/> per endpoint for several. Returns the first failure (null if none), each one logged.
    /// </summary>
    private async Task<ExceptionDispatchInfo?> DeliverToTopicEndpointsAsync(TopicContext topic, IReadOnlyList<IMessageContext> contexts,
        string messageType, string? source, CancellationToken ct)
    {
        ExceptionDispatchInfo? failure = null;
        foreach (var endpointName in topic.SubscriberEndpoints)
        {
            if (!TryGetForwardTarget(endpointName, topic, out var endpoint)) continue;

            var tags = RoutedTags(source, endpointName, messageType, "topic");
            tags.Add("topic", topic.TopicName);
            try
            {
                await DeliverToTopicEndpointAsync(new ForwardTarget(endpointName, endpoint, tags), contexts, source, ct);
                LogTopicDelivered(topic.TopicName, contexts.Count, endpointName);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                logger.LogError(ex, "Topic '{Topic}' failed to deliver to endpoint '{Endpoint}'", topic.TopicName, endpointName);
                failure ??= ExceptionDispatchInfo.Capture(ex);
            }
        }
        return failure;
    }

    /// <summary>Sends a copy of each message to one of the topic's endpoints. The routed counter is recorded per message.</summary>
    private async Task DeliverToTopicEndpointAsync(ForwardTarget target, IReadOnlyList<IMessageContext> contexts, string? source, CancellationToken ct)
    {
        using var activity = MessageTracing.StartSendActivity(target.Name, contexts.Count == 1 ? contexts[0] : null, contexts.Count);
        var wire = new List<byte[]>(contexts.Count);
        foreach (var context in contexts)
            wire.Add(SerializeForwarded(context, target.Name, source));
        await ForwardAsync(target, wire, activity, ct);
    }

    /// <summary>
    /// A route's destination or a topic's subscriber endpoint that can be sent to; logs a warning for an unknown or
    /// read-only one. <c>StartAsync</c> rejects both, so this only happens to a route or topic changed after it.
    /// </summary>
    /// <param name="topic">The topic that delivers, or null for a route.</param>
    private bool TryGetForwardTarget(string endpointName, TopicContext? topic, [NotNullWhen(true)] out IEndPoint? endpoint)
    {
        if (!endpoints.TryGetValue(endpointName, out endpoint))
        {
            logger.LogWarning("{Sender} references unknown endpoint '{Endpoint}'", SenderName(topic), endpointName);
            return false;
        }
        if (endpoint.Mode != EndpointMode.ReadOnly) return true;

        logger.LogWarning("{Sender} cannot deliver to read-only endpoint '{Endpoint}'", SenderName(topic), endpointName);
        endpoint = null;
        return false;
    }

    private static string SenderName(TopicContext? topic) => topic is null ? "Route" : $"Topic '{topic.TopicName}'";

    /// <summary>A forwarding destination (a route's or a topic's endpoint) and the routed-counter tags for it.</summary>
    private readonly record struct ForwardTarget(string Name, IEndPoint Endpoint, TagList Tags);

    private static TagList RoutedTags(string? source, string destination, string messageType, string via) => new()
    {
        { "source", source ?? "unknown" },
        { "destination", destination },
        { "message_type", messageType },
        { "via", via }
    };

    /// <summary>
    /// Sends the forwarded copies to one destination (one <c>PostAsync</c> for a single message, a batch for several) and
    /// records the routed counter per message; a failed send is recorded on the activity and rethrown.
    /// </summary>
    private async Task ForwardAsync(ForwardTarget target, List<byte[]> wire, Activity? activity, CancellationToken ct)
    {
        try
        {
            if (wire.Count == 1)
                await sender.SendAsync(target.Name, target.Endpoint, wire[0], ct);
            else
                await sender.SendBatchAsync(target.Name, target.Endpoint, wire, ct);
            RecordRouted(target.Tags, wire.Count, "success");
        }
        catch (Exception ex)
        {
            RecordRouted(target.Tags, wire.Count, "failure");
            MessageTracing.RecordSendFailure(activity, ex);
            throw;
        }
    }

    /// <summary>
    /// Serializes the envelope for one forwarding destination (a route or a topic's subscriber endpoint): <c>address.to</c>
    /// is that destination and <c>address.from</c> the endpoint the broker received the message on (null for a publish),
    /// so an envelope in a queue says where it is and where it came from. The context's own address is left unchanged
    /// for the subscribers and consumers that see it afterwards.
    /// </summary>
    private byte[] SerializeForwarded(IMessageContext context, string destination, string? source)
    {
        var original = context.Address;
        context.Address = EndpointAddress.Create(destination, source);
        try
        {
            return tracing.SerializeOutgoingKeepingContext(context);   // hop by hop: the current send activity's context
        }
        finally
        {
            context.Address = original;
        }
    }

    [LoggerMessage(LogLevel.Debug, "Routed message type {MessageType} from {Source} to {Destination}")]
    private partial void LogRouted(string messageType, string? source, string destination);

    [LoggerMessage(LogLevel.Debug, "Topic '{Topic}' delivered {Count} message(s) to endpoint '{Endpoint}'")]
    private partial void LogTopicDelivered(string topic, int count, string endpoint);
}
