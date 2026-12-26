using NymBroker.Core.Description;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    /// <summary>
    /// Builds the snapshot from the registries as they are now. Every registry is an immutable collection replaced on
    /// write, so this needs no lock and never sees a half-made change.
    /// </summary>
    public BrokerDescription Describe() => new()
    {
        Started = _started,
        Endpoints = [.. _endpoints.OrderBy(e => e.Key, StringComparer.OrdinalIgnoreCase).Select(e => DescribeEndpoint(e.Key, e.Value))],
        Routes = [.. _routes.Select(DescribeRoute)],
        Topics = [.. _topics.Select(DescribeTopic)],
        Consumers = [.. _consumerDispatcher.Registrations.Select(DescribeConsumer).OrderBy(c => c.MessageType, StringComparer.Ordinal)],
        ScheduledActions = _schedules.Describe(DateTimeOffset.Now),
        Features = DescribeFeatures()
    };

    private EndpointDescription DescribeEndpoint(string name, IEndPoint endpoint) => new()
    {
        SendRateLimit = _writer.ThrottleFor(name)?.RateLimit?.ToString(),
        SendConcurrencyLimit = _writer.ThrottleFor(name)?.ConcurrencyLimit,
        Name = name,
        Kind = EndpointKind(endpoint.GetType()),
        Mode = endpoint.Mode,
        Listens = IsListenedOn(endpoint),
        UsesNativeDeadLetter = endpoint is IEndPointEventDriven { UsesNativeDeadLetter: true },
        CanDefer = endpoint is IDeferredEndPoint,
        Inspectable = endpoint is Endpoint.Queue.IQueueInspector,
        Replayable = endpoint is Endpoint.Queue.IQueueReplayer,
        FailedRemovable = endpoint is Endpoint.Queue.IQueueFailedRemover,
        IsCritical = _health.Options.IsCritical(name),
        HasInputTransformer = _endpointTransformers.ContainsKey(name),
        HasOutputTransformer = _sender.HasOutputTransformer(name)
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
        var resilience = _consumers.ResilienceFor(registration.MessageType);
        return new()
        {
            MessageType = TypeName(registration.MessageType),
            Consumer = registration.ServiceKey,
            RetryOnFailure = !_noRetryMessageTypes.Contains(registration.MessageType),
            Timeout = resilience?.Timeout,
            CircuitState = resilience?.Breaker?.State,
            RateLimit = resilience?.Throttle?.RateLimit?.ToString(),
            ConcurrencyLimit = resilience?.Throttle?.ConcurrencyLimit
        };
    }

    private BrokerFeatures DescribeFeatures() => new()
    {
        DeadLetterEndpoint = _endpoints.DeadLetterName,
        WireTaps = [.. _wireTaps.EndpointNames],
        MaxMessageAge = _maxMessageAge,
        IdempotencyStore = _idempotencyStore?.GetType().Name,
        Compressor = _compressor.Name,
        Filters = _filters.Length,
        HasGlobalInputTransformer = _globalInputTransformer is not null
    };

    private static string TypeName(Type messageType) => messageType == typeof(IAnyMessage) ? "*" : MessageTypeName.Get(messageType);
}
