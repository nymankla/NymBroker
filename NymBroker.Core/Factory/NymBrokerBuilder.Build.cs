using System.Collections.Immutable;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Core.DI;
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
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Factory;

public sealed partial class NymBrokerBuilder
{
    public void Build()
    {
        if (_built)
            throw new InvalidOperationException("NymBrokerBuilder.Build() can only be called once.");

        ValidateConfiguredEndpoints();
        ValidateHealthCheckEndpoints();
        ValidateSendLimitEndpoints();
        ValidatePayloadProtection();
        ValidateQueueMonitoring();
        _built = true;

        RegisterCoreServices(_services, _jsonContexts);

        // Snapshot the builder state now: the factory runs later, when the container first resolves the broker.
        _services.AddSingleton<NymBrokerImpl>(new BrokerBlueprint(this).CreateBroker);

        _services.AddSingleton<INymBroker>(sp => sp.GetRequiredService<NymBrokerImpl>());
        _services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, NymBrokerHostedService>());

        // After the broker's hosted service: the host starts them in order and stops them in reverse.
        if (_outbox)
            _services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, Outbox.OutboxDispatcher>());
        if (_queueMonitoring is not null)
            _services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, QueueMonitorService>());
    }

    /// <summary>
    /// Every endpoint of the loaded configuration must have been registered: File and Memory by the configuration itself,
    /// the others by their package's <c>With…()</c> call (or <see cref="RegisterEndpoint"/>). Otherwise a misspelt type or a missing <c>With…()</c> would drop
    /// the endpoint without an error.
    /// </summary>
    private void ValidateConfiguredEndpoints()
    {
        if (LoadedConfiguration is null) return;

        var missing = LoadedConfiguration.Endpoints
            .Where(ep => !_endpoints.Contains(ep.Name, StringComparer.OrdinalIgnoreCase))
            .Select(ep => $"'{ep.Name}' (type '{ep.Type}')")
            .ToList();
        if (missing.Count > 0)
            throw new InvalidOperationException(
                $"The configuration declares endpoint(s) that nothing registered: {string.Join(", ", missing)}. " +
                "Call the endpoint package's With…() extension (e.g. WithSqlServer()) after loading the configuration, " +
                "or correct the endpoint's Type.");
    }

    private void ValidateHealthCheckEndpoints()
    {
        var unknownNonCritical = _healthCheckOptions.NonCriticalEndpoints
            .Where(n => !_endpoints.Contains(n, StringComparer.OrdinalIgnoreCase))
            .ToList();
        if (unknownNonCritical.Count > 0)
            throw new InvalidOperationException(
                $"ConfigureHealthCheck marks unknown endpoint(s) as non-critical: {string.Join(", ", unknownNonCritical)}. " +
                "Register the endpoint, or remove it from NonCritical(...).");
    }

    private void ValidateSendLimitEndpoints()
    {
        var unknown = _sendLimits.Keys.Where(n => !_endpoints.Contains(n, StringComparer.OrdinalIgnoreCase)).ToList();
        if (unknown.Count > 0)
            throw new InvalidOperationException(
                $"LimitSendsTo names unknown endpoint(s): {string.Join(", ", unknown)}. Register the endpoint, or remove the limit.");
    }

    private static void RegisterCoreServices(IServiceCollection services, IEnumerable<System.Text.Json.Serialization.JsonSerializerContext> jsonContexts)
    {
        services.AddSingleton(new MessageSerializerJson(jsonContexts));
        services.AddSingleton<IMessageSerializer>(sp => sp.GetRequiredService<MessageSerializerJson>());
        services.AddSingleton<IAggregator, AggregatorImpl>();
        services.AddSingleton<ISplitter, SplitterImpl>();
        // TryAdd: an ICompressor the app registered before AddNymBroker (e.g. BrotliCompressor) wins.
        services.TryAddSingleton<ICompressor, ZstandardCompressor>();
        services.AddSingleton<MessageTypeRegistry>();
        services.AddSingleton<ConsumerDispatcher>();
        services.AddSingleton<SubscriberDispatcher>();
        services.TryAddSingleton<IInbox, Inbox>();
    }

    /// <summary>
    /// The builder's state copied at <see cref="Build"/>, applied to the broker when the container creates it.
    /// The order in <see cref="CreateBroker"/> matters, e.g. the schedule store is set before the scheduled actions are added.
    /// </summary>
    private sealed class BrokerBlueprint(NymBrokerBuilder builder)
    {
        private readonly List<string> _endpoints = builder._endpoints.ToList();
        private readonly List<ConsumerRegistration> _consumers = builder._consumers.ToList();
        private readonly List<TopicContext> _topicContexts = builder._topicContexts.ToList();
        private readonly List<TopicConfiguration> _configTopics = builder._configTopics.ToList();
        private readonly List<(Type TransformerType, string? Endpoint)> _transformers = builder._transformers.ToList();
        private readonly List<(Type TransformerType, string Endpoint)> _outputTransformers = builder._outputTransformers.ToList();
        private readonly List<Type> _builderFilterTypes = builder._builderFilterTypes.ToList();
        private readonly List<IMessageFilter> _filterInstances = builder._filterInstances.ToList();
        private readonly List<RouteContext> _routes = builder._routes.ToList();
        private readonly List<Action<NymBrokerImpl, IServiceProvider>> _scheduledActions = builder._scheduledActions.ToList();
        private readonly List<(string Endpoint, WireTapOptions? Options)> _wireTaps = builder._wireTaps.ToList();
        private readonly string? _deadLetterEndpoint = builder._deadLetterEndpoint;
        private readonly List<KeyValuePair<string, (Resilience.RateLimitOptions? RateLimit, int? ConcurrencyLimit)>> _sendLimits = builder._sendLimits.ToList();
        private readonly TimeSpan? _maxMessageAge = builder._maxMessageAge;
        private readonly int? _maxSplitMessageBytes = builder._maxSplitMessageBytes;
        private readonly bool _idempotentReceiver = builder._idempotentReceiver;
        private readonly bool _scheduleStore = builder._scheduleStore;
        private readonly BrokerHealthCheckOptions _healthCheckOptions = builder._healthCheckOptions;
        private readonly QueueMonitoringOptions? _queueMonitoring = builder._queueMonitoring;
        private readonly (List<string> Protected, List<string> Required)? _payloadProtection = builder._payloadProtection is { } p
            ? (p.ProtectedEndpoints.ToList(), p.RequiredOnReceive.ToList())
            : null;
        private readonly Diagnostics.TracingOptions _tracingOptions = new()
        {
            PropagateTraceContext = builder._tracingOptions.PropagateTraceContext,
            Continuation = builder._tracingOptions.Continuation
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

            foreach (var topic in _topicContexts)
                broker.AddTopic(topic);
        }

        private void AddPipeline(NymBrokerImpl broker, IServiceProvider sp)
        {
            foreach (var (type, endpoint) in _transformers)
                broker.AddInputTransformer((IInputTransformer)sp.GetRequiredService(type), endpoint);

            foreach (var (type, endpoint) in _outputTransformers)
                broker.AddOutputTransformer((IOutputTransformer)sp.GetRequiredService(type), endpoint);

            foreach (var filterType in _builderFilterTypes)
                broker.AddFilter((IMessageFilter)sp.GetRequiredService(filterType));

            foreach (var filter in _filterInstances)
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

            foreach (var (endpoint, (rateLimit, concurrencyLimit)) in _sendLimits)
                broker.LimitSends(endpoint, rateLimit, concurrencyLimit);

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
}
