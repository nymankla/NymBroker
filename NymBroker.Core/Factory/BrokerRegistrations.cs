using System.Text.Json.Serialization;
using NymBroker.Core.Consume;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Core.Filter;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.Protection;
using NymBroker.Core.PubSub;
using NymBroker.Core.Resilience;
using NymBroker.Core.Route;
using Microsoft.Extensions.DependencyInjection;

namespace NymBroker.Core.Factory;

/// <summary>
/// What <see cref="NymBrokerBuilder"/> has collected so far. <see cref="NymBrokerBuilder.Build"/> checks it and copies it
/// into a <see cref="BrokerBlueprint"/>.
/// </summary>
internal sealed class BrokerRegistrations(IServiceCollection services)
{
    public List<JsonSerializerContext> JsonContexts { get; } = [];
    public List<string> Endpoints { get; } = [];
    public List<ConsumerRegistration> Consumers { get; } = [];
    public SubscriberRegistrations Subscribers { get; } = new(services);
    public List<RouteContext> Routes { get; } = [];

    /// <summary>Topics defined in code. Those of a loaded configuration are in <see cref="ConfiguredTopics"/>.</summary>
    public List<TopicContext> Topics { get; } = [];
    public List<TopicConfiguration> ConfiguredTopics { get; } = [];

    /// <summary>Input transformers; one without an endpoint is for every endpoint.</summary>
    public List<(Type TransformerType, string? Endpoint)> InputTransformers { get; } = [];
    public List<(Type TransformerType, string Endpoint)> OutputTransformers { get; } = [];

    /// <summary>Filters resolved from the container. They run before <see cref="Filters"/>.</summary>
    public List<Type> FilterTypes { get; } = [];
    public List<IMessageFilter> Filters { get; } = [];

    public List<Action<NymBrokerImpl, IServiceProvider>> ScheduledActions { get; } = [];
    public HashSet<string> ScheduledActionNames { get; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>An <see cref="Scheduling.IScheduleStore"/> is registered in the container.</summary>
    public bool ScheduleStore { get; set; }

    public List<(string Endpoint, WireTapOptions? Options)> WireTaps { get; } = [];
    public Dictionary<string, SendLimits> SendLimits { get; } = new(StringComparer.OrdinalIgnoreCase);
    public string? DeadLetterEndpoint { get; set; }
    public TimeSpan? MaxMessageAge { get; set; }
    public int? MaxSplitMessageBytes { get; set; }

    /// <summary>An <see cref="Idempotency.IIdempotencyStore"/> is registered in the container.</summary>
    public bool IdempotentReceiver { get; set; }

    /// <summary>An <see cref="Outbox.IOutboxStore"/> is registered in the container, so the dispatcher must run.</summary>
    public bool Outbox { get; set; }

    public PayloadProtectionOptions? PayloadProtection { get; set; }
    public QueueMonitoringOptions? QueueMonitoring { get; set; }
    public BrokerHealthCheckOptions HealthCheck { get; } = new();
    public TracingOptions Tracing { get; } = new();
}

/// <summary>One message type of a registered consumer.</summary>
/// <param name="Dispatcher">Calls the consumer without reflection; null for one registered through discovery of its <c>IConsume&lt;T&gt;</c> interfaces.</param>
internal sealed record ConsumerRegistration(Type ConsumerType, Type MessageType, ConsumerSettings Settings,
    Func<IMessageConsumer, object, IMessageContext, CancellationToken, Task>? Dispatcher);

/// <summary>What <see cref="NymBrokerBuilder.LimitSendsTo"/> set for one endpoint.</summary>
internal sealed record SendLimits(RateLimitOptions? RateLimit, int? ConcurrencyLimit);
