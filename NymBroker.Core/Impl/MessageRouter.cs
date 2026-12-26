using System.Collections.Immutable;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;
using NymBroker.Core.Serialize;

namespace NymBroker.Core.Impl;

/// <summary>
/// Where a message goes, decided before anything is sent (#240): exactly one of the cases, so a <c>switch</c> over it
/// is checked for completeness. <c>default</c> holds no case and is never produced.
/// </summary>
internal union RoutingPlan(RoutingPlan.Unmatched, RoutingPlan.Matched, RoutingPlan.ConditionFailed, RoutingPlan.PayloadUnreadable)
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

/// <summary>The broker's routes and topics, and which of them a message matches. Sends nothing.</summary>
internal sealed class MessageRouter(MessageTypeRegistry messageTypes, MessageDecoder decoder)
{
    // Thread-safe via replacement: written at configuration time, read for every message.
    private ImmutableArray<RouteContext> _routes = [];
    private ImmutableArray<TopicContext> _topics = [];

    public ImmutableArray<RouteContext> Routes => _routes;

    public ImmutableArray<TopicContext> Topics => _topics;

    /// <summary>Registers a route built by <c>NymBrokerBuilder.AddRoute</c> (replayed from its blueprint, configuration time).</summary>
    public void AddRoute(RouteContext route)
    {
        // A plain RouteContext is copied, so an app that kept the instance (a factory route) can't change it after
        // StartAsync validated it (#248). A subclass is kept: its Evaluate may read its own state.
        if (route.GetType() == typeof(RouteContext))
            route = new RouteContext
            {
                MessageType = route.MessageType,
                DestinationEndpoint = route.DestinationEndpoint,
                SourceEndpoint = route.SourceEndpoint,
                ExcludedSourceEndpoint = route.ExcludedSourceEndpoint,
                Condition = route.Condition
            };

        messageTypes.Register(route.MessageType);
        _routes = _routes.Add(route);
    }

    /// <summary>Registers a topic (configuration time).</summary>
    public void AddTopic(TopicContext topic)
    {
        messageTypes.Register(topic.MessageType);
        _topics = _topics.Add(topic);
    }

    /// <exception cref="InvalidOperationException">There is no such topic.</exception>
    public TopicContext ResolveTopic(string name)
    {
        foreach (var topic in _topics)
            if (string.Equals(topic.TopicName, name, StringComparison.OrdinalIgnoreCase))
                return topic;
        throw new InvalidOperationException($"No topic registered with name '{name}'.");
    }

    /// <summary>
    /// Checks every route and topic against the message without sending anything, and reads the payload if a subscriber
    /// needs it. So a message that can't succeed is sent nowhere, and no destination or subscriber runs before the last
    /// check. Never throws.
    /// </summary>
    public RoutingPlan Plan(RawMessageContext context, Type? messageType)
    {
        var type = messageType ?? typeof(IAnyMessage);
        if (MatchRoutes(type, context, out var routes) is { } routeFailed) return routeFailed;
        if (MatchTopics(type, context, out var topics) is { } topicFailed) return topicFailed;

        if (routes is null && topics is null) return RoutingPlan.Unmatched.Instance;

        object? payload = null;
        if (messageType is not null && topics is not null && topics.Exists(static t => t.SubscriberDispatchers.Count > 0)
            && !decoder.TryReadPayload(context, messageType, out payload, out var unreadable))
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
}
