using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;
using NymBroker.Core.Consume;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Core.Filter;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;
using NymBroker.Core.Transform;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Factory;

public sealed partial class NymBrokerBuilder(IServiceCollection services)
{
    private readonly IServiceCollection _services = services;
    private readonly BrokerRegistrations _registrations = new(services);
    private bool _built;

    /// <summary>Exposes the DI container for endpoint extension packages (e.g. NymBroker.Endpoint.RabbitMq).</summary>
    public IServiceCollection Services => _services;

    /// <summary>Registers generated JSON metadata for message types used by this broker.</summary>
    public NymBrokerBuilder AddJsonSerializerContext(JsonSerializerContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (!_registrations.JsonContexts.Contains(context)) _registrations.JsonContexts.Add(context);
        return this;
    }

    /// <summary>Set by <see cref="LoadConfiguration"/> so extension packages can process their endpoint types.</summary>
    public BrokerConfiguration? LoadedConfiguration { get; private set; }

    // --- Endpoint registration ---

    public NymBrokerBuilder AddFileEndPoint(string name, FileSettings? settings = null, EndpointMode mode = EndpointMode.ReadWrite)
    {
        var s = settings ?? new FileSettings();
        _services.AddKeyedSingleton<IEndPoint>(name, (sp, _) => new FileEndPoint(name, s, sp.GetRequiredService<ILogger<FileEndPoint>>(), mode));
        _registrations.Endpoints.Add(name);
        return this;
    }

    public NymBrokerBuilder AddMemoryEndPoint(string name, int capacity = 1000, EndpointMode mode = EndpointMode.ReadWrite)
    {
        _services.AddKeyedSingleton<IEndPoint>(name, (sp, _) => new MemoryQueueEndPoint(name, capacity, sp.GetRequiredService<ILogger<MemoryQueueEndPoint>>(), mode));
        _registrations.Endpoints.Add(name);
        return this;
    }

    /// <summary>Registers an endpoint name that was added externally (e.g. by an extension package).</summary>
    public void RegisterEndpoint(string name) => _registrations.Endpoints.Add(name);

    // --- Consumer registration ---

    public NymBrokerBuilder AddConsumer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.Interfaces)] TConsumer>() where TConsumer : class, IMessageConsumer
    {
        _registrations.Consumers.AddDiscovered<TConsumer>(new ConsumerOptions());
        return this;
    }

    /// <summary>Registers a consumer for one known message type without runtime interface discovery.</summary>
    public NymBrokerBuilder AddConsumer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TConsumer, TMessage>()
        where TConsumer : class, IMessageConsumer, IConsume<TMessage>
        where TMessage : class
    {
        _registrations.Consumers.AddTyped<TConsumer, TMessage>(new ConsumerOptions());
        return this;
    }

    /// <summary>Registers a typed consumer with options, without runtime interface discovery.</summary>
    public NymBrokerBuilder AddConsumer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TConsumer, TMessage>(Action<ConsumerOptions> configure)
        where TConsumer : class, IMessageConsumer, IConsume<TMessage>
        where TMessage : class
    {
        _registrations.Consumers.AddTyped<TConsumer, TMessage>(ConsumerOptions.From(configure));
        return this;
    }

    /// <summary>
    /// Registers a consumer with options, e.g. <c>o =&gt; o.RetryOnFailure = false</c> to dead-letter a message at once
    /// when the consumer throws. The options apply to every message type the consumer handles.
    /// </summary>
    public NymBrokerBuilder AddConsumer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.Interfaces)] TConsumer>(Action<ConsumerOptions> configure) where TConsumer : class, IMessageConsumer
    {
        _registrations.Consumers.AddDiscovered<TConsumer>(ConsumerOptions.From(configure));
        return this;
    }

    // --- Pub/Sub topic registration ---

    /// <summary>Begins a fluent topic definition for message type T.</summary>
    public ITopicBuilder<T> AddTopic<T>(string topicName) where T : class
        => new TopicBuilder<T>(topicName, ctx => _registrations.Topics.Add(ctx), this);

    /// <summary>Registers an <see cref="ISubscribe{T}"/> implementation as a keyed DI service. Throws if another class has the same name.</summary>
    public NymBrokerBuilder AddSubscriber<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TSubscriber>() where TSubscriber : class, IMessageSubscriber
    {
        _registrations.Subscribers.Add<TSubscriber>();
        return this;
    }

    // --- Input transformer registration ---

    public NymBrokerBuilder AddInputTransformer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TTransformer>(string? endpoint = null)
        where TTransformer : class, IInputTransformer
    {
        _services.TryAddTransient<TTransformer>();
        _registrations.InputTransformers.Add((typeof(TTransformer), endpoint));
        return this;
    }

    /// <summary>Transform every message sent to <paramref name="endpoint"/> into the destination's own format, e.g. XML.</summary>
    public NymBrokerBuilder AddOutputTransformer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TTransformer>(string endpoint)
        where TTransformer : class, IOutputTransformer
    {
        ArgumentException.ThrowIfNullOrEmpty(endpoint);
        _services.TryAddTransient<TTransformer>();
        _registrations.OutputTransformers.Add((typeof(TTransformer), endpoint));
        return this;
    }

    // --- Routes, filters, scheduled actions ---

    /// <summary>
    /// Route messages of type <typeparamref name="T"/>: <c>.AddRoute&lt;Order&gt;(r =&gt; r.To("Orders").WhenFrom("In"))</c>.
    /// The route is checked here (it needs <c>To</c>); <c>StartAsync</c> checks that the endpoints exist.
    /// </summary>
    public NymBrokerBuilder AddRoute<T>(Action<IRouteBuilder<T>> configure) where T : class
        => AddRoute(new RouteBuilder<T>(), configure);

    /// <summary>Route messages of any type: <c>.AddRoute(r =&gt; r.To("Audit"))</c>.</summary>
    public NymBrokerBuilder AddRoute(Action<IRouteBuilder<IAnyMessage>> configure)
        => AddRoute(new RouteBuilder<IAnyMessage>(), configure);

    /// <summary>Route with a custom <see cref="RouteContext"/> (a subclass overriding <c>Evaluate</c>), refined by <paramref name="configure"/>.</summary>
    public NymBrokerBuilder AddRoute(Func<RouteContext> routeContextFactory, Action<IRouteBuilder<IAnyMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(routeContextFactory);
        return AddRoute(new RouteBuilder<IAnyMessage>(routeContextFactory), configure);
    }

    private NymBrokerBuilder AddRoute<T>(RouteBuilder<T> route, Action<IRouteBuilder<T>> configure) where T : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        configure(route);
        _registrations.Routes.Add(route.Build());   // throws now if To(...) is missing
        return this;
    }

    /// <summary>Run <paramref name="filter"/> for every received message, in the order filters are added.</summary>
    public NymBrokerBuilder AddFilter(IMessageFilter filter)
    {
        ArgumentNullException.ThrowIfNull(filter);
        _registrations.Filters.Add(filter);
        return this;
    }

    /// <summary>Run a filter resolved from DI (a singleton) for every received message.</summary>
    public NymBrokerBuilder AddFilter<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TFilter>() where TFilter : class, IMessageFilter
    {
        _services.TryAddSingleton<TFilter>();
        _registrations.FilterTypes.Add(typeof(TFilter));
        return this;
    }

    /// <summary>
    /// Configures <see cref="INymBroker.CheckHealthAsync"/>: the overall timeout and which endpoints are non-critical
    /// (an unhealthy non-critical endpoint makes the broker Degraded instead of Unhealthy). Can be called more than once.
    /// </summary>
    public NymBrokerBuilder ConfigureHealthCheck(Action<BrokerHealthCheckOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        configure(_registrations.HealthCheck);
        return this;
    }

    /// <summary>
    /// Configures W3C trace context propagation through the envelope: whether sent envelopes carry
    /// <c>traceParent</c> / <c>traceState</c>, and whether a consumer continues that context as parent or link.
    /// Can be called more than once.
    /// </summary>
    public NymBrokerBuilder ConfigureTracing(Action<Diagnostics.TracingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        configure(_registrations.Tracing);
        if (!Enum.IsDefined(_registrations.Tracing.Continuation))
            throw new ArgumentOutOfRangeException(nameof(configure), _registrations.Tracing.Continuation, "Unknown TraceContinuation.");
        return this;
    }

    // --- Load from config file ---

    public NymBrokerBuilder LoadConfiguration(string filePath)
        => ApplyConfiguration(BrokerConfigurationReader.Read(filePath));

    /// <summary>
    /// Registers the File and Memory endpoints and the topics of <paramref name="config"/>, and keeps it as
    /// <see cref="LoadedConfiguration"/> so the transport packages' <c>With…()</c> calls that follow register theirs.
    /// </summary>
    public NymBrokerBuilder ApplyConfiguration(BrokerConfiguration config)
    {
        ArgumentNullException.ThrowIfNull(config);
        LoadedConfiguration = config;
        foreach (var ep in config.Endpoints)
        {
            if (ep.IsType(EndPointType.File)) AddFileEndPoint(ep.Name, ep.ToFileSettings(), ep.Mode);
            else if (ep.IsType(EndPointType.Memory)) AddMemoryEndPoint(ep.Name, mode: ep.Mode);
            // Every other type (RabbitMq, Sql, Postgres, custom) is handled by its package's With*() extension.
        }

        foreach (var topic in config.Topics)
            _registrations.ConfiguredTopics.Add(topic);

        return this;
    }

    /// <summary>
    /// Calls <paramref name="register"/> for every endpoint of type <paramref name="type"/> (case-insensitive) in
    /// <see cref="LoadedConfiguration"/>; does nothing when no configuration was loaded. For transport packages:
    /// <c>builder.AddConfiguredEndPoints("Kafka", ep =&gt; builder.AddKafkaEndPoint(ep.Name, ep.GetSettings&lt;KafkaSettings&gt;(), ep.Mode))</c>.
    /// </summary>
    public NymBrokerBuilder AddConfiguredEndPoints(string type, Action<EndPointConfiguration> register)
    {
        ArgumentNullException.ThrowIfNull(register);
        if (LoadedConfiguration is null) return this;

        foreach (var ep in LoadedConfiguration.Endpoints)
        {
            if (ep.IsType(type))
                register(ep);
        }
        return this;
    }
}
