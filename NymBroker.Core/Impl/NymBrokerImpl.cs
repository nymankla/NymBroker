using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Consume;
using NymBroker.Core.Description;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Core.Filter;
using NymBroker.Core.Idempotency;
using NymBroker.Core.Protection;
using NymBroker.Core.PubSub;
using NymBroker.Core.Resilience;
using NymBroker.Core.Route;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;
using NymBroker.Core.Transform;

namespace NymBroker.Core.Impl;

/// <summary>
/// The broker as the application and <see cref="NymBrokerBuilder"/> see it: its configuration, start and stop. The work is
/// done by the classes in <see cref="BrokerComponents"/>.
/// </summary>
internal sealed partial class NymBrokerImpl : INymBroker
{
    private readonly ILogger<NymBrokerImpl> _logger;
    private readonly MessageTypeRegistry _messageTypes;
    private readonly BrokerComponents _parts;

    // Optional, trailing parameters: keeps existing positional constructor call sites
    // (tests that new-up NymBrokerImpl directly) source-compatible.
    public NymBrokerImpl(
        MessageSerializerJson serializer,
        IAggregator aggregator,
        MessageTypeRegistry messageTypeRegistry,
        ConsumerDispatcher consumerDispatcher,
        SubscriberDispatcher subscriberDispatcher,
        ILogger<NymBrokerImpl> logger,
        ISplitter? splitter = null,
        ICompressor? compressor = null,
        TimeProvider? timeProvider = null)
    {
        _logger = logger;
        _parts = new BrokerComponents(serializer, aggregator, messageTypeRegistry, consumerDispatcher, subscriberDispatcher, logger,
            splitter ?? new SplitterImpl(), compressor ?? new ZstandardCompressor(),
            timeProvider ?? TimeProvider.System);   // the broker's clock: envelopes, TTL, deferral, dead letters and outbox due times
        _messageTypes = messageTypeRegistry;
        _lifecycle = new LifecycleRequests(StartInTurnAsync, StopInTurnAsync, logger);
    }

    /// <summary>Sends to endpoints; the outbox makes and sends its messages with it.</summary>
    internal MessageSender Sender => _parts.Sender;

    public BrokerDescription Describe() => new BrokerDescriber(_parts).Describe(_started);

    // --- Configuration (called during startup before StartAsync) ---

    public void AddEndpoint(string name, IEndPoint endpoint)
    {
        _parts.Endpoints.Add(name, endpoint);

        if (endpoint is not IDeferredEndPoint && endpoint.Mode != EndpointMode.ReadOnly)
            _logger.LogWarning(
                "Endpoint '{Name}' cannot defer messages itself: PostDeferredAsync to it holds them in this process's memory, and those still waiting are lost when the process stops or crashes",
                name);
    }

    public void RegisterConsumer(
        Type messageType,
        string serviceKey,
        ConsumerSettings? settings = null,
        ConsumerCall? dispatcher = null)
    {
        _messageTypes.Register(messageType);
        _parts.Consumers.Register(messageType, serviceKey, settings ?? ConsumerSettings.Default, dispatcher);
    }

    /// <summary>See <see cref="ConsumerInvoker.StopGrace"/>. Settable for the tests.</summary>
    internal TimeSpan ConsumerStopGrace { get => _parts.Consumers.StopGrace; set => _parts.Consumers.StopGrace = value; }

    /// <summary>Settable for the tests.</summary>
    internal TimeSpan ScheduledActionStopTimeout { get => _parts.Schedules.StopTimeout; set => _parts.Schedules.StopTimeout = value; }

    internal void AddRoute(RouteContext route) => _parts.Router.AddRoute(route);

    public void AddTopic(TopicContext topic) => _parts.Router.AddTopic(topic);

    public INymBroker AddFilter(IMessageFilter filter)
    {
        _parts.Processor.AddFilter(filter);
        return this;
    }

    public INymBroker AddInputTransformer(IInputTransformer transformer, string? endpoint = null)
    {
        _parts.Decoder.AddTransformer(transformer, endpoint);
        return this;
    }

    public INymBroker AddOutputTransformer(IOutputTransformer transformer, string endpoint)
    {
        _parts.Sender.AddOutputTransformer(transformer, endpoint);
        return this;
    }

    public INymBroker AddWireTap(string endpointName, WireTapOptions? options = null)
    {
        _parts.WireTaps.Add(endpointName, options);
        return this;
    }

    public INymBroker SetDeadLetterEndpoint(string endpointName)
    {
        _parts.Endpoints.DeadLetterName = endpointName;
        return this;
    }

    public INymBroker SetMaxMessageAge(TimeSpan maxAge)
    {
        _parts.Processor.MaxMessageAge = maxAge;
        return this;
    }

    /// <summary>The largest split message, after reassembly and decompression, that is processed; larger ones are dead-lettered.</summary>
    internal void SetMaxSplitMessageSize(int maxBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        _parts.Splits.MaxBytes = maxBytes;
    }

    /// <summary>Limits what the broker sends to <paramref name="endpointName"/>.</summary>
    internal void LimitSends(string endpointName, RateLimitOptions? rateLimit, int? concurrencyLimit)
        => _parts.Writer.LimitSends(endpointName, rateLimit, concurrencyLimit);

    public void SetIdempotencyStore(IIdempotencyStore store) => _parts.Claims.SetStore(store);

    public void SetPayloadProtection(IPayloadProtector protector, IEnumerable<string> protectedEndpoints, IEnumerable<string> requiredOnReceive)
        => _parts.Protection.Configure(protector, protectedEndpoints, requiredOnReceive);

    internal void ConfigureTracing(TracingOptions options) => _parts.Tracing.Options = options;
}
