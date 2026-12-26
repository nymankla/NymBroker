using NymBroker.Core.Description;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;

namespace NymBroker.Core.Impl;

/// <summary>Builds the snapshot <see cref="INymBroker.Describe"/> returns.</summary>
internal sealed class BrokerDescriber(BrokerComponents parts)
{
    /// <summary>
    /// Builds the snapshot from the registries as they are now. Every registry is an immutable collection replaced on
    /// write, so this needs no lock and never sees a half-made change.
    /// </summary>
    public BrokerDescription Describe(bool started) => new()
    {
        Started = started,
        Endpoints = [.. parts.Endpoints.OrderBy(e => e.Key, StringComparer.OrdinalIgnoreCase).Select(e => DescribeEndpoint(e.Key, e.Value))],
        Routes = [.. parts.Router.Routes.Select(DescribeRoute)],
        Topics = [.. parts.Router.Topics.Select(DescribeTopic)],
        Consumers = [.. parts.Consumers.Registrations.Select(DescribeConsumer).OrderBy(c => c.MessageType, StringComparer.Ordinal)],
        ScheduledActions = parts.Schedules.Describe(DateTimeOffset.Now),
        Features = DescribeFeatures()
    };

    private EndpointDescription DescribeEndpoint(string name, IEndPoint endpoint) => new()
    {
        SendRateLimit = parts.Writer.ThrottleFor(name)?.RateLimit?.ToString(),
        SendConcurrencyLimit = parts.Writer.ThrottleFor(name)?.ConcurrencyLimit,
        Name = name,
        Kind = EndpointKind(endpoint.GetType()),
        Mode = endpoint.Mode,
        Listens = EndpointListeners.IsListenedOn(endpoint),
        UsesNativeDeadLetter = endpoint is IEndPointEventDriven { UsesNativeDeadLetter: true },
        CanDefer = endpoint is IDeferredEndPoint,
        Inspectable = endpoint is Endpoint.Queue.IQueueInspector,
        Replayable = endpoint is Endpoint.Queue.IQueueReplayer,
        FailedRemovable = endpoint is Endpoint.Queue.IQueueFailedRemover,
        IsCritical = parts.Health.Options.IsCritical(name),
        HasInputTransformer = parts.Decoder.HasTransformer(name),
        HasOutputTransformer = parts.Sender.HasOutputTransformer(name)
    };

    /// <summary><c>SqliteEndPoint</c> → <c>Sqlite</c>, <c>MemoryQueueEndPoint</c> → <c>Memory</c>; other names are kept.</summary>
    internal static string EndpointKind(Type endpointType)
    {
        var name = endpointType.Name;
        var backtick = name.IndexOf('`', StringComparison.Ordinal);
        if (backtick > 0) name = name[..backtick];
        foreach (var suffix in (ReadOnlySpan<string>)["QueueEndPoint", "EndPoint", "Endpoint"])
        {
            if (name.Length > suffix.Length && name.EndsWith(suffix, StringComparison.Ordinal))
                return name[..^suffix.Length];
        }
        return name;
    }

    private static RouteDescription DescribeRoute(RouteContext route) => new()
    {
        MessageType = TypeName(route.MessageType),
        Destination = route.DestinationEndpoint,
        From = route.SourceEndpoint,
        NotFrom = route.ExcludedSourceEndpoint,
        Condition = DescribeCondition(route)
    };

    /// <summary>
    /// The route's condition as text. A <see cref="RouteContext"/> subclass decides in its own <c>Evaluate</c>, so it is
    /// shown by its type name, AND-ed with its <c>Condition</c>, as a custom <see cref="IRouteCondition"/> is (#249).
    /// </summary>
    private static string? DescribeCondition(RouteContext route)
    {
        var condition = route.Condition is null ? null : RouteConditions.Describe(route.Condition);
        if (route.GetType() == typeof(RouteContext)) return condition;

        var custom = route.GetType().Name;
        return condition is null ? custom : $"{custom} and {condition}";
    }

    private static TopicDescription DescribeTopic(TopicContext topic) => new()
    {
        Name = topic.TopicName,
        MessageType = TypeName(topic.MessageType),
        Condition = topic.Condition is null ? null : RouteConditions.Describe(topic.Condition),
        SubscriberEndpoints = [.. topic.SubscriberEndpoints],
        Subscribers = [.. topic.SubscriberDispatchers.Select(s => s.SubscriberType.Name)]
    };

    private ConsumerDescription DescribeConsumer((Type MessageType, string ServiceKey) registration)
    {
        var resilience = parts.Consumers.ResilienceFor(registration.MessageType);
        return new()
        {
            MessageType = TypeName(registration.MessageType),
            Consumer = registration.ServiceKey,
            RetryOnFailure = parts.Consumers.RetriesOnFailure(registration.MessageType),
            Timeout = resilience?.Timeout,
            CircuitState = resilience?.Breaker?.State,
            RateLimit = resilience?.Throttle?.RateLimit?.ToString(),
            ConcurrencyLimit = resilience?.Throttle?.ConcurrencyLimit
        };
    }

    private BrokerFeatures DescribeFeatures() => new()
    {
        DeadLetterEndpoint = parts.Endpoints.DeadLetterName,
        WireTaps = [.. parts.WireTaps.EndpointNames],
        MaxMessageAge = parts.Processor.MaxMessageAge,
        IdempotencyStore = parts.Claims.StoreName,
        Compressor = parts.Compressor.Name,
        Filters = parts.Processor.FilterCount,
        HasGlobalInputTransformer = parts.Decoder.HasGlobalTransformer
    };

    private static string TypeName(Type messageType) => messageType == typeof(IAnyMessage) ? "*" : MessageTypeName.Get(messageType);
}
