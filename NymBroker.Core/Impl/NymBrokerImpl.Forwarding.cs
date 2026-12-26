using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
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
    private union RoutingPlan(RoutingPlan.Unmatched, RoutingPlan.Matched, RoutingPlan.ConditionFailed, RoutingPlan.PayloadUnreadable)
    {
        /// <summary>No route or topic matched: the consumer gets the message.</summary>
        public sealed record Unmatched
        {
            public static readonly Unmatched Instance = new();
        }

        /// <summary>
        /// The message, and the routes and topics it matched in the order they were added; a list is null where none of
        /// its kind matched, never both. <paramref name="Payload"/> is the payload as <paramref name="MessageType"/>, read
        /// only when a matched topic has subscribers.
        /// </summary>
        public sealed record Matched(RawMessageContext Context, Type? MessageType, List<RouteContext>? Routes, List<TopicContext>? Topics, object? Payload);

        /// <summary>A route's or topic's condition threw: nothing is sent, and the message is dead-lettered.</summary>
        public sealed record ConditionFailed(string Rule, Exception Exception);

        /// <summary>A matched topic's subscribers can't get the payload: nothing is sent, and the message is dead-lettered (#256).</summary>
        public sealed record PayloadUnreadable(DeadLetterCause Cause);
    }

    /// <summary>
    /// Checks every route and topic against the message without sending anything, and reads the payload if a subscriber
    /// needs it. So a message that can't succeed is sent nowhere, and no destination or subscriber runs before the last
    /// check. Never throws.
    /// </summary>
    private RoutingPlan Plan(RawMessageContext context, Type? messageType)
    {
        var type = messageType ?? typeof(IAnyMessage);
        if (MatchRoutes(type, context, out var routes) is { } routeFailed) return routeFailed;
        if (MatchTopics(type, context, out var topics) is { } topicFailed) return topicFailed;

        if (routes is null && topics is null) return RoutingPlan.Unmatched.Instance;

        object? payload = null;
        if (messageType is not null && topics is not null && topics.Exists(static t => t.SubscriberDispatchers.Count > 0)
            && !TryReadPayload(context, messageType, out payload, out var unreadable))
            return new RoutingPlan.PayloadUnreadable(unreadable);

        return new RoutingPlan.Matched(context, messageType, routes, topics, payload);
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

    /// <summary>
    /// Delivers to every matched route, then every matched topic. A failed destination doesn't stop the others; once all
    /// were tried, the first failure is settled through <see cref="SettlementFor"/>, as a failed consumer is (#241), so
    /// one message gives at most one dead-letter copy.
    /// </summary>
    private async Task<ProcessResult> DeliverAsync(byte[] raw, RoutingPlan.Matched plan, ProcessingRun run, CancellationToken ct)
    {
        var routeFailure = await RouteToDestinationsAsync(plan, run, ct);
        var topicFailure = await FanOutToTopicsAsync(plan, run, ct);
        if ((routeFailure ?? topicFailure) is not { } failure) return ProcessResult.Completed.Instance;

        run.RecordFailure(failure.Exception);
        return await SettleFailureAsync(SettlementFor(run, retryOff: false), raw, run, failure, ct) ?? ProcessResult.Completed.Instance;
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
                _logger.LogError(ex, "Route to '{Destination}' failed to deliver message — {NextStep}",
                    route.DestinationEndpoint, NextStep(SettlementFor(run, retryOff: false)));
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
                _logger.LogError(ex, "Topic '{Topic}' failed to deliver message — {NextStep}",
                    topic.TopicName, NextStep(SettlementFor(run, retryOff: false)));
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
    private async Task FanOutTopicAsync(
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

    /// <summary>Calls every subscriber of the topic; returns their failure (null if none), each one logged by the dispatcher.</summary>
    private async Task<ExceptionDispatchInfo?> DeliverToTopicSubscribersAsync(TopicContext topic, object message, IMessageContext context, CancellationToken ct)
    {
        if (topic.SubscriberDispatchers.Count == 0) return null;
        try
        {
            await _subscriberDispatcher.DispatchAsync(topic.SubscriberDispatchers, topic.MessageType, message, context, ct);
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
                _logger.LogError(ex, "Topic '{Topic}' failed to deliver to endpoint '{Endpoint}'", topic.TopicName, endpointName);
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
        if (!_endpoints.TryGetValue(endpointName, out endpoint))
        {
            _logger.LogWarning("{Sender} references unknown endpoint '{Endpoint}'", SenderName(topic), endpointName);
            return false;
        }
        if (endpoint.Mode != EndpointMode.ReadOnly) return true;

        _logger.LogWarning("{Sender} cannot deliver to read-only endpoint '{Endpoint}'", SenderName(topic), endpointName);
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
                await _sender.SendAsync(target.Name, target.Endpoint, wire[0], ct);
            else
                await _sender.SendBatchAsync(target.Name, target.Endpoint, wire, ct);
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
            return _tracing.SerializeOutgoingKeepingContext(context);   // hop by hop: the current send activity's context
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
