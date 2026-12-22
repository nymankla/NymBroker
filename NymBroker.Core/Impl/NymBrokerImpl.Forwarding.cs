using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;
using NymBroker.Core.Serialize;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    /// <summary>
    /// Where a message goes, decided before anything is sent (#240): exactly one of the cases, so a <c>switch</c> over it
    /// is checked for completeness. <c>default</c> holds no case and is never produced.
    /// </summary>
    private union RoutingPlan(RoutingPlan.Unmatched, RoutingPlan.Matched, RoutingPlan.ConditionFailed)
    {
        /// <summary>No route or topic matched: the consumer gets the message.</summary>
        public sealed record Unmatched
        {
            public static readonly Unmatched Instance = new();
        }

        /// <summary>
        /// The message, and the routes and topics it matched in the order they were added; a list is null where none of
        /// its kind matched, never both.
        /// </summary>
        public sealed record Matched(RawMessageContext Context, Type? MessageType, List<RouteContext>? Routes, List<TopicContext>? Topics);

        /// <summary>A route's or topic's condition threw: nothing is sent, and the message is dead-lettered.</summary>
        public sealed record ConditionFailed(string Rule, Exception Exception);
    }

    /// <summary>
    /// Checks every route and topic against the message without sending anything, so a condition that throws sends
    /// nothing, and no destination or subscriber runs before the last condition is checked. Never throws.
    /// </summary>
    private RoutingPlan Plan(RawMessageContext context, Type? messageType)
    {
        var type = messageType ?? typeof(IAnyMessage);
        if (MatchRoutes(type, context, out var routes) is { } routeFailed) return routeFailed;
        if (MatchTopics(type, context, out var topics) is { } topicFailed) return topicFailed;

        return routes is null && topics is null
            ? RoutingPlan.Unmatched.Instance
            : new RoutingPlan.Matched(context, messageType, routes, topics);
    }

    /// <summary>The routes the message matches (null if none), or the condition that threw.</summary>
    private RoutingPlan.ConditionFailed? MatchRoutes(Type type, RawMessageContext context, out List<RouteContext>? matched)
    {
        matched = null;
        foreach (var route in _routes)
        {
            try
            {
                if (route.Evaluate(type, context, context.RawMessage)) (matched ??= []).Add(route);
            }
            catch (Exception ex)
            {
                return new RoutingPlan.ConditionFailed($"the route to '{route.DestinationEndpoint}'", ex);
            }
        }
        return null;
    }

    /// <summary>The topics the message matches (null if none), or the condition that threw.</summary>
    private RoutingPlan.ConditionFailed? MatchTopics(Type type, RawMessageContext context, out List<TopicContext>? matched)
    {
        matched = null;
        foreach (var topic in _topics)
        {
            try
            {
                if (topic.Evaluate(type, context, context.RawMessage)) (matched ??= []).Add(topic);
            }
            catch (Exception ex)
            {
                return new RoutingPlan.ConditionFailed($"topic '{topic.TopicName}'", ex);
            }
        }
        return null;
    }

    /// <summary>A condition threw: it throws again on a redelivery, so the message is dead-lettered instead of retried.</summary>
    private Task<ProcessResult> DeadLetterConditionFailedAsync(byte[] raw, RoutingPlan.ConditionFailed failed, ProcessingRun run, CancellationToken ct)
    {
        run.RecordFailure(failed.Exception);
        _logger.LogError(failed.Exception, "The condition of {Rule} threw for a message from {Source}, so it is sent nowhere and dead-lettered",
            failed.Rule, run.Source);
        var cause = new DeadLetterCause(DeadLetterReasons.RouteConditionFailed,
            $"The condition of {failed.Rule} threw: {failed.Exception.Message}", failed.Exception);
        return DeadLetterAsync(raw, run, cause, ct);
    }

    /// <summary>Delivers to every matched route and topic.</summary>
    private async Task<ProcessResult> DeliverAsync(byte[] raw, RoutingPlan.Matched plan, ProcessingRun run, CancellationToken ct)
    {
        if (plan.Routes is { } routes)
            await RouteToDestinationsAsync(routes, plan, run.Source, ct);

        return plan.Topics is { } topics
            ? await FanOutToTopicsAsync(raw, topics, plan, run, ct) ?? ProcessResult.Completed.Instance
            : ProcessResult.Completed.Instance;
    }

    /// <summary>Sends the envelope to every matched route's destination; a failed send throws (the caller returns Retry).</summary>
    private async ValueTask RouteToDestinationsAsync(List<RouteContext> routes, RoutingPlan.Matched plan, string? source, CancellationToken ct)
    {
        var context = plan.Context;
        var messageTypeName = context.MessageType ?? plan.MessageType?.FullName ?? typeof(IAnyMessage).FullName!;
        foreach (var route in routes)
        {
            if (!_endpoints.TryGetValue(route.DestinationEndpoint, out var destEndpoint))
            {
                _logger.LogWarning("Route references unknown endpoint '{Dest}'", route.DestinationEndpoint);
                continue;
            }

            using var activity = StartSendActivity(route.DestinationEndpoint, context);
            var target = new ForwardTarget(route.DestinationEndpoint, destEndpoint, RoutedTags(source, route.DestinationEndpoint, messageTypeName, "route"));
            await ForwardAsync(target, [SerializeForwarded(context, route.DestinationEndpoint, source)], activity, ct);
            LogRouted(messageTypeName, source, route.DestinationEndpoint);
        }
    }

    /// <summary>
    /// Pub/sub: delivers to every matched topic. A failed topic is settled and the remaining topics are still
    /// delivered to; returns the first failure's result (null if all succeeded or were dead-lettered).
    /// </summary>
    private async ValueTask<ProcessResult?> FanOutToTopicsAsync(
        byte[] raw, List<TopicContext> topics, RoutingPlan.Matched plan, ProcessingRun run, CancellationToken ct)
    {
        ProcessResult? failure = null;
        object? deserializedMessage = null;
        foreach (var topic in topics)
        {
            if (topic.SubscriberDispatchers.Count > 0 && plan.MessageType != null && deserializedMessage == null)
                deserializedMessage = _serializer.DeserializeMessageObjectRegistered(plan.Context, plan.MessageType);

            try
            {
                await FanOutTopicAsync(topic, deserializedMessage, plan.Context, run.Source, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                // Settled for every failed topic (each posts its own dead letter); only the first result is kept.
                var result = await SettleTopicFailureAsync(topic, raw, run, ex, ct);
                failure ??= result;
            }
        }

        return failure;
    }

    /// <summary>A topic failed to deliver: log it and settle it; the caller keeps delivering to the remaining topics.</summary>
    private async Task<ProcessResult?> SettleTopicFailureAsync(TopicContext topic, byte[] raw, ProcessingRun run, Exception ex, CancellationToken ct)
    {
        run.RecordFailure(ex);
        var settlement = SettlementFor(run, retryOff: false);
        _logger.LogError(ex, "Topic '{Topic}' failed to deliver message — {NextStep}", topic.TopicName, NextStep(settlement));
        return await SettleFailureAsync(settlement, raw, run, DeadLetterCause.Of(DeadLetterReasons.TopicDeliveryFailed, ex), ct);
    }

    private static void RecordRouted(TagList tags, int count, string outcome)
    {
        tags.Add("outcome", outcome);
        NymBrokerDiagnostics.MessagesRouted.Add(count, tags);
    }

    /// <param name="source">The endpoint the message was received on; null for a publish.</param>
    private async Task FanOutTopicAsync(
        TopicContext topic,
        object? message,
        IMessageContext context,
        string? source,
        CancellationToken ct)
    {
        await DeliverToTopicEndpointsAsync(topic, [context],
            context.MessageType ?? (message != null ? MessageTypeName.Get(message.GetType()) : "unknown"), source, ct);

        if (message != null && topic.SubscriberDispatchers.Count > 0)
            await _subscriberDispatcher.DispatchAsync(topic.SubscriberDispatchers, topic.MessageType, message, context, ct);
    }

    /// <summary>
    /// Sends a copy of each message to every subscriber endpoint of the topic: one <c>PostAsync</c> for a single message,
    /// one <see cref="IEndPoint.PostBatchAsync"/> per endpoint for several. The routed counter is recorded per message.
    /// </summary>
    private async Task DeliverToTopicEndpointsAsync(TopicContext topic, IReadOnlyList<IMessageContext> contexts,
        string messageType, string? source, CancellationToken ct)
    {
        foreach (var endpointName in topic.SubscriberEndpoints)
        {
            if (!TryGetTopicEndpoint(topic, endpointName, out var endpoint)) continue;

            using var activity = StartSendActivity(endpointName, contexts.Count == 1 ? contexts[0] : null, contexts.Count);
            var wire = new List<byte[]>(contexts.Count);
            foreach (var context in contexts)
                wire.Add(SerializeForwarded(context, endpointName, source));

            var tags = RoutedTags(source, endpointName, messageType, "topic");
            tags.Add("topic", topic.TopicName);
            await ForwardAsync(new ForwardTarget(endpointName, endpoint, tags), wire, activity, ct);
            LogTopicDelivered(topic.TopicName, wire.Count, endpointName);
        }
    }

    /// <summary>A subscriber endpoint the topic can deliver to; logs a warning for an unknown or read-only one.</summary>
    private bool TryGetTopicEndpoint(TopicContext topic, string endpointName, [NotNullWhen(true)] out IEndPoint? endpoint)
    {
        if (!_endpoints.TryGetValue(endpointName, out endpoint))
        {
            _logger.LogWarning("Topic '{Topic}' references unknown endpoint '{Endpoint}'", topic.TopicName, endpointName);
            return false;
        }
        if (endpoint.Mode != EndpointMode.ReadOnly) return true;

        _logger.LogWarning("Topic '{Topic}' cannot deliver to read-only endpoint '{Endpoint}'", topic.TopicName, endpointName);
        endpoint = null;
        return false;
    }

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
                await SendAsync(target.Name, target.Endpoint, wire[0], ct);
            else
                await SendBatchAsync(target.Name, target.Endpoint, wire, ct);
            RecordRouted(target.Tags, wire.Count, "success");
        }
        catch (Exception ex)
        {
            RecordRouted(target.Tags, wire.Count, "failure");
            RecordSendFailure(activity, ex);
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
            return SerializeOutgoingKeepingContext(context);   // hop by hop: the current send activity's context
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
