using System.Collections.Frozen;
using System.Collections.Immutable;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Consume;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Core.Filter;
using NymBroker.Core.Message;
using NymBroker.Core.Transform;
using NymBroker.Core.PubSub;
using NymBroker.Core.Protection;
using NymBroker.Core.Resilience;
using NymBroker.Core.Route;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl : INymBroker
{
    private readonly MessageSerializerJson _serializer;
    private readonly IAggregator _aggregator;
    private readonly ICompressor _compressor;
    private readonly MessageTypeRegistry _messageTypeRegistry;
    private readonly ConsumerDispatcher _consumerDispatcher;
    private readonly SubscriberDispatcher _subscriberDispatcher;
    private readonly ILogger<NymBrokerImpl> _logger;
    // The broker's clock: envelope creation, TTL, deferral, dead-letter and outbox due times all read it.
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    // Holds messages received while the broker starts. Completed by a successful start; a failed start faults it
    // (the waiting messages get Retry) and replaces it for the next attempt.
    private volatile TaskCompletionSource _startGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ScheduledActionRunner _schedules;
    private volatile bool _startInitiated;
    private bool _started;

    // Thread-safe via replacement: writes happen at configuration time, reads for every message, so these are the
    // collections that are fastest to read.
    private ImmutableArray<RouteContext> _routes = [];
    private ImmutableArray<IMessageFilter> _filters = [];
    private ImmutableArray<TopicContext> _topics = [];
    // Message types whose consumer was registered with RetryOnFailure = false.
    private ImmutableHashSet<Type> _noRetryMessageTypes = ImmutableHashSet<Type>.Empty;
    private FrozenDictionary<string, IInputTransformer> _endpointTransformers = Registry.Empty<IInputTransformer>();
    private IInputTransformer? _globalInputTransformer;
    private TimeSpan? _maxMessageAge;

    /// <summary>Default for <see cref="SetMaxSplitMessageSize"/>: 64 MiB.</summary>
    internal const int DefaultMaxSplitMessageBytes = 64 * 1024 * 1024;
    private int _maxSplitMessageBytes = DefaultMaxSplitMessageBytes;

    private readonly EndpointRegistry _endpoints = new();
    private readonly BrokerHealthChecker _health;
    private readonly EndpointWriter _writer = new();
    private readonly EndpointProtection _protection = new();
    private readonly MessageTracing _tracing;
    private readonly ConsumerInvoker _consumers;
    private readonly MessageSender _sender;
    private readonly WireTaps _wireTaps;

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
        _serializer = serializer;
        _aggregator = aggregator;
        _messageTypeRegistry = messageTypeRegistry;
        _consumerDispatcher = consumerDispatcher;
        _subscriberDispatcher = subscriberDispatcher;
        _logger = logger;
        _schedules = new ScheduledActionRunner(logger);
        _health = new BrokerHealthChecker(_endpoints, logger);
        _tracing = new MessageTracing(serializer);
        _consumers = new ConsumerInvoker(consumerDispatcher, logger);
        // Optional, trailing parameters: keeps existing positional constructor call sites
        // (tests that new-up NymBrokerImpl directly) source-compatible.
        _compressor = compressor ?? new ZstandardCompressor();
        _time = timeProvider ?? TimeProvider.System;
        _sender = new MessageSender(_endpoints, _writer, _protection, _tracing,
            new MessageSplitter(_protection, _tracing, splitter ?? new SplitterImpl(), _compressor, _time, logger), serializer, _time, logger);
        _wireTaps = new WireTaps(_endpoints, _sender, logger);
    }

    /// <summary>Sends to endpoints; the outbox makes and sends its messages with it.</summary>
    internal MessageSender Sender => _sender;

    // --- Configuration (called during startup before StartAsync) ---

    public void AddEndpoint(string name, IEndPoint endpoint)
    {
        _endpoints.Add(name, endpoint);

        if (endpoint is not IDeferredEndPoint && endpoint.Mode != EndpointMode.ReadOnly)
            _logger.LogWarning(
                "Endpoint '{Name}' cannot defer messages itself: PostDeferredAsync to it holds them in this process's memory, and those still waiting are lost when the process stops or crashes",
                name);
    }

    public void RegisterConsumer(
        Type messageType,
        string serviceKey,
        ConsumerSettings? settings = null,
        Func<IMessageConsumer, object, IMessageContext, CancellationToken, Task>? dispatcher = null)
    {
        settings ??= ConsumerSettings.Default;
        _messageTypeRegistry.Register(messageType);
        if (dispatcher is null)
            _consumerDispatcher.RegisterConsumer(messageType, serviceKey);
        else
            _consumerDispatcher.RegisterConsumerWithDispatcher(messageType, serviceKey, dispatcher);
        if (!settings.RetryOnFailure)
            ImmutableInterlocked.Update(ref _noRetryMessageTypes, types => types.Add(messageType));
        _consumers.Register(messageType, serviceKey, settings);
    }

    public void AddTopic(TopicContext topic)
    {
        _messageTypeRegistry.Register(topic.MessageType);
        _topics = _topics.Add(topic);
    }

    public INymBroker AddFilter(IMessageFilter filter)
    {
        _filters = _filters.Add(filter);
        return this;
    }

    public INymBroker AddInputTransformer(IInputTransformer transformer, string? endpoint = null)
    {
        if (endpoint == null)
            _globalInputTransformer = transformer;
        else
            _endpointTransformers = Registry.With(_endpointTransformers, endpoint, transformer);
        return this;
    }

    public INymBroker AddOutputTransformer(IOutputTransformer transformer, string endpoint)
    {
        _sender.AddOutputTransformer(transformer, endpoint);
        return this;
    }

    public INymBroker AddWireTap(string endpointName, WireTapOptions? options = null)
    {
        _wireTaps.Add(endpointName, options);
        return this;
    }

    public INymBroker SetDeadLetterEndpoint(string endpointName)
    {
        _endpoints.DeadLetterName = endpointName;
        return this;
    }

    public INymBroker SetMaxMessageAge(TimeSpan maxAge)
    {
        _maxMessageAge = maxAge;
        return this;
    }

    /// <summary>The largest split message, after reassembly and decompression, that is processed; larger ones are dead-lettered.</summary>
    internal void SetMaxSplitMessageSize(int maxBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        _maxSplitMessageBytes = maxBytes;
    }

    /// <summary>Limits what the broker sends to <paramref name="endpointName"/>.</summary>
    internal void LimitSends(string endpointName, RateLimitOptions? rateLimit, int? concurrencyLimit)
        => _writer.LimitSends(endpointName, rateLimit, concurrencyLimit);

    public void SetPayloadProtection(IPayloadProtector protector, IEnumerable<string> protectedEndpoints, IEnumerable<string> requiredOnReceive)
        => _protection.Configure(protector, protectedEndpoints, requiredOnReceive);

    internal void ConfigureTracing(TracingOptions options) => _tracing.Options = options;

    /// <summary>See <see cref="ConsumerInvoker.StopGrace"/>. Settable for the tests.</summary>
    internal TimeSpan ConsumerStopGrace { get => _consumers.StopGrace; set => _consumers.StopGrace = value; }
}
