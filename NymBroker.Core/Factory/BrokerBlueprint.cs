using System.Collections.Immutable;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Core.Filter;
using NymBroker.Core.Idempotency;
using NymBroker.Core.Impl;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;
using NymBroker.Core.Scheduling;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;
using NymBroker.Core.Transform;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Factory;

/// <summary>
/// What the builder had collected when <see cref="NymBrokerBuilder.Build"/> was called, applied to the broker when the
/// container creates it. A copy, so calls on the builder after that don't change the broker.
/// The order in <see cref="CreateBroker"/> matters, e.g. the schedule store is set before the scheduled actions are added.
/// </summary>
internal sealed class BrokerBlueprint(BrokerRegistrations registrations)
{
    private readonly List<string> _endpoints = registrations.Endpoints.ToList();
    private readonly List<ConsumerRegistration> _consumers = registrations.Consumers.All.ToList();
    private readonly List<TopicContext> _topics = registrations.Topics.ToList();
    private readonly List<TopicConfiguration> _configTopics = registrations.ConfiguredTopics.ToList();
    private readonly List<(Type TransformerType, string? Endpoint)> _inputTransformers = registrations.InputTransformers.ToList();
    private readonly List<(Type TransformerType, string Endpoint)> _outputTransformers = registrations.OutputTransformers.ToList();
    private readonly List<Type> _filterTypes = registrations.FilterTypes.ToList();
    private readonly List<IMessageFilter> _filters = registrations.Filters.ToList();
    private readonly List<RouteContext> _routes = registrations.Routes.ToList();
    private readonly List<Action<NymBrokerImpl, IServiceProvider>> _scheduledActions = registrations.ScheduledActions.All.ToList();
    private readonly List<(string Endpoint, WireTapOptions? Options)> _wireTaps = registrations.WireTaps.ToList();
    private readonly string? _deadLetterEndpoint = registrations.DeadLetterEndpoint;
    private readonly List<KeyValuePair<string, SendLimits>> _sendLimits = registrations.SendLimits.ToList();
    private readonly TimeSpan? _maxMessageAge = registrations.MaxMessageAge;
    private readonly int? _maxSplitMessageBytes = registrations.MaxSplitMessageBytes;
    private readonly bool _idempotentReceiver = registrations.IdempotentReceiver;
    private readonly bool _scheduleStore = registrations.ScheduleStore;
    private readonly BrokerHealthCheckOptions _healthCheckOptions = registrations.HealthCheck;
    private readonly QueueMonitoringOptions? _queueMonitoring = registrations.QueueMonitoring;
    private readonly (List<string> Protected, List<string> Required)? _payloadProtection = registrations.PayloadProtection is { } p
        ? (p.ProtectedEndpoints.ToList(), p.RequiredOnReceive.ToList())
        : null;
    private readonly Diagnostics.TracingOptions _tracingOptions = new()
    {
        PropagateTraceContext = registrations.Tracing.PropagateTraceContext,
        Continuation = registrations.Tracing.Continuation
    };

    public NymBrokerImpl CreateBroker(IServiceProvider sp)
    {
        var broker = new NymBrokerImpl(
            sp.GetRequiredService<MessageSerializerJson>(),
            sp.GetRequiredService<IAggregator>(),
            sp.GetRequiredService<MessageTypeRegistry>(),
            sp.GetRequiredService<ConsumerDispatcher>(),
            sp.GetRequiredService<SubscriberDispatcher>(),
            sp.GetRequiredService<ILogger<NymBrokerImpl>>(),
            sp.GetRequiredService<ISplitter>(),
            sp.GetRequiredService<ICompressor>());

        AddEndpointsAndConsumers(broker, sp);
        AddPipeline(broker, sp);
        AddScheduling(broker, sp);
        AddPolicies(broker, sp);
        AddConfigTopics(broker, sp.GetRequiredService<MessageTypeRegistry>());
        return broker;
    }

    private void AddEndpointsAndConsumers(NymBrokerImpl broker, IServiceProvider sp)
    {
        foreach (var endpointName in _endpoints)
            broker.AddEndpoint(endpointName, sp.GetRequiredKeyedService<IEndPoint>(endpointName));

        foreach (var (consumerType, messageType, settings, dispatcher) in _consumers)
            broker.RegisterConsumer(messageType, consumerType.Name, settings, dispatcher);

        foreach (var topic in _topics)
            broker.AddTopic(topic);
    }

    private void AddPipeline(NymBrokerImpl broker, IServiceProvider sp)
    {
        foreach (var (type, endpoint) in _inputTransformers)
            broker.AddInputTransformer((IInputTransformer)sp.GetRequiredService(type), endpoint);

        foreach (var (type, endpoint) in _outputTransformers)
            broker.AddOutputTransformer((IOutputTransformer)sp.GetRequiredService(type), endpoint);

        foreach (var filterType in _filterTypes)
            broker.AddFilter((IMessageFilter)sp.GetRequiredService(filterType));

        foreach (var filter in _filters)
            broker.AddFilter(filter);

        foreach (var route in _routes)
            broker.AddRoute(route);
    }

    private void AddScheduling(NymBrokerImpl broker, IServiceProvider sp)
    {
        // The store first: scheduled actions use it when they are added.
        if (_scheduleStore)
            broker.SetScheduleStore(sp.GetRequiredService<IScheduleStore>());

        foreach (var schedule in _scheduledActions)
            schedule(broker, sp);
    }

    private void AddPolicies(NymBrokerImpl broker, IServiceProvider sp)
    {
        foreach (var (tap, options) in _wireTaps)
            broker.AddWireTap(tap, options);

        if (_deadLetterEndpoint != null)
            broker.SetDeadLetterEndpoint(_deadLetterEndpoint);

        if (_maxMessageAge.HasValue)
            broker.SetMaxMessageAge(_maxMessageAge.Value);

        if (_maxSplitMessageBytes is { } maxSplit)
            broker.SetMaxSplitMessageSize(maxSplit);

        foreach (var (endpoint, limits) in _sendLimits)
            broker.LimitSends(endpoint, limits.RateLimit, limits.ConcurrencyLimit);

        if (_idempotentReceiver)
            broker.SetIdempotencyStore(sp.GetRequiredService<IIdempotencyStore>());

        if (_payloadProtection is var (protectedEndpoints, required))
            broker.SetPayloadProtection(sp.GetRequiredService<Protection.IPayloadProtector>(), protectedEndpoints, required);

        broker.ConfigureHealthCheck(_healthCheckOptions);
        if (_queueMonitoring is not null)
            broker.EnableQueueMonitoring(_queueMonitoring);
        broker.ConfigureTracing(_tracingOptions);
    }

    /// <summary>Config-based topics. Added last, when every type registered in code is known to the registry.</summary>
    private void AddConfigTopics(NymBrokerImpl broker, MessageTypeRegistry registry)
    {
        foreach (var topic in _configTopics)
            broker.AddTopic(new TopicContext
            {
                TopicName = topic.TopicName,
                MessageType = ConfigTopicType(topic, registry),
                SubscriberEndpoints = topic.SubscriberEndpoints.ToImmutableList()
            });
    }

    /// <summary>No type means any message. An unknown one throws: as a wildcard it would send every message to the topic (#159).</summary>
    private static Type ConfigTopicType(TopicConfiguration topic, MessageTypeRegistry registry)
        => string.IsNullOrWhiteSpace(topic.MessageType)
            ? typeof(Message.IAnyMessage)
            : registry.ResolveConfigured(topic.MessageType) ?? throw new InvalidOperationException(
                $"The configured topic '{topic.TopicName}' has the unknown message type '{topic.MessageType}'. " +
                "Correct the name, or register the type with a consumer, route or topic in code. Leave MessageType out for a topic that gets every message.");
}
