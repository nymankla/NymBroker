using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Consume;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Filter;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;
using NymBroker.Core.Serialize;

namespace NymBroker.Tests;

/// <summary>
/// What the broker does when a route or topic can't do its job: a condition that throws (#240), a destination that
/// fails (#241), also inside one topic (#255), a route changed after it was registered (#248), a filter that changes the source (#243).
/// </summary>
public sealed class RoutingFailureTests : IAsyncDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public sealed record Order(string Id);

    /// <summary>A source with native dead-lettering, as the SQL tables, RabbitMQ and Service Bus are.</summary>
    private sealed class NativeSource : IEndPointEventDriven
    {
        public EndpointMode Mode => EndpointMode.ReadWrite;
        public bool UsesNativeDeadLetter => true;
        public Task PostAsync(byte[] message, CancellationToken ct = default) => Task.CompletedTask;
        public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct) => Task.CompletedTask;
        public Task StopListeningAsync() => Task.CompletedTask;
        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());
    }

    /// <summary>A destination whose sends fail, as one does during a downstream outage.</summary>
    private sealed class FailingEndPoint : IEndPoint
    {
        public Task PostAsync(byte[] message, CancellationToken ct = default) => throw new IOException("destination down");
        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());
    }

    /// <summary>A custom route: the broker keeps the instance, since its Evaluate may read its own state.</summary>
    private sealed class CustomRoute : RouteContext
    {
        public override bool Evaluate(Type messageType, IMessageContext context, JsonElement messageElement)
            => base.Evaluate(messageType, context, messageElement);
    }

    /// <summary>Counts what it receives, and fails for the ids in <see cref="FailFor"/>.</summary>
    private sealed class OrderSubscriber : ISubscribe<Order>
    {
        public ConcurrentQueue<string> Received { get; } = new();
        public HashSet<string> FailFor { get; } = [];

        public Task ReceiveAsync(Order message, IMessageContext context, CancellationToken ct = default)
        {
            Received.Enqueue(message.Id);
            return FailFor.Contains(message.Id) ? throw new InvalidOperationException("subscriber failed") : Task.CompletedTask;
        }
    }

    private readonly OrderSubscriber _subscriber = new();
    private readonly ServiceProvider _services;
    private readonly CapturingLogger<NymBrokerImpl> _logger = new();
    private readonly NymBrokerImpl _broker;
    private readonly MemoryQueueEndPoint _deadLetter;

    public RoutingFailureTests()
    {
        _services = new ServiceCollection().AddKeyedSingleton<IMessageSubscriber>(nameof(OrderSubscriber), _subscriber).BuildServiceProvider();
        _broker = TestBroker.Create(_services, _logger);
        _broker.AddEndpoint("In", new MemoryQueueEndPoint("In"));
        _broker.AddEndpoint("Native", new NativeSource());
        _deadLetter = AddMemory("Dlq");
        _broker.SetDeadLetterEndpoint("Dlq");
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();

    private MemoryQueueEndPoint AddMemory(string name)
    {
        var endpoint = new MemoryQueueEndPoint(name);
        _broker.AddEndpoint(name, endpoint);
        return endpoint;
    }

    private void AddTopic(string name, string endpoint, IRouteCondition? condition = null)
        => _broker.AddTopic(new TopicContext
        {
            TopicName = name,
            MessageType = typeof(Order),
            Condition = condition,
            SubscriberEndpoints = ImmutableList.Create(endpoint)
        });

    private static byte[] Serialize(Order order) => MessageSerializerJson.SerializeToBytes(new MessageContext<Order> { Message = order });

    private static async Task<List<string>> DrainAsync(MemoryQueueEndPoint endpoint)
    {
        var items = new List<string>();
        await foreach (var item in endpoint.ReadAsync(Ct)) items.Add(item);
        return items;
    }

    private async Task<List<string?>> DeadLetterReasonsAsync()
        => [.. (await DrainAsync(_deadLetter)).Select(envelope =>
        {
            using var doc = JsonDocument.Parse(envelope);
            return doc.RootElement.GetProperty("deadLetter").GetProperty("reason").GetString();
        })];

    private static readonly JsonRouteCondition Throwing = new(_ => throw new KeyNotFoundException("priority"));

    // --- #240: a condition that throws ---

    [Fact]
    public async Task RouteConditionThrows_OnAMemorySource_NothingIsSentAndTheMessageIsDeadLettered()
    {
        var first = AddMemory("First");
        var second = AddMemory("Second");
        _broker.AddRoute<Order>(r => r.To("First"));
        _broker.AddRoute<Order>(r => r.To("Second").When(_ => throw new KeyNotFoundException("priority")));

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.IsType<ProcessResult.Completed>(result.Value);
        Assert.Empty(await DrainAsync(first));
        Assert.Empty(await DrainAsync(second));
        Assert.Equal([DeadLetterReasons.RouteConditionFailed], await DeadLetterReasonsAsync());
    }

    [Fact]
    public async Task RouteConditionThrows_OnANativeSource_TheEndpointDeadLettersIt()
    {
        var first = AddMemory("First");
        _broker.AddRoute<Order>(r => r.To("First"));
        _broker.AddRoute<Order>(r => r.To("First").When(_ => throw new KeyNotFoundException("priority")));

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "Native", Ct);

        var dead = Assert.IsType<ProcessResult.DeadLetter>(result.Value);
        Assert.Equal(DeadLetterReasons.RouteConditionFailed, dead.Reason);
        Assert.Contains("the route to 'First'", dead.Description);
        Assert.Empty(await DrainAsync(first));
        Assert.Empty(await DrainAsync(_deadLetter));
    }

    [Fact]
    public async Task TopicConditionThrows_AfterAMatchedRoute_NothingIsSentAndTheMessageIsDeadLettered()
    {
        var routed = AddMemory("Routed");
        var subscriber = AddMemory("Subscriber");
        _broker.AddRoute<Order>(r => r.To("Routed"));
        AddTopic("orders", "Subscriber");
        AddTopic("broken", "Subscriber", Throwing);

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.IsType<ProcessResult.Completed>(result.Value);
        Assert.Empty(await DrainAsync(routed));
        Assert.Empty(await DrainAsync(subscriber));
        Assert.Equal([DeadLetterReasons.RouteConditionFailed], await DeadLetterReasonsAsync());
    }

    [Fact]
    public async Task RouteConditionThrows_OnAPublish_TheMessageIsDeadLetteredAndPublishReturns()
    {
        var first = AddMemory("First");
        _broker.AddRoute<Order>(r => r.To("First").When(_ => throw new KeyNotFoundException("priority")));

        await _broker.PublishAsync(new Order("1"), Ct);

        Assert.Empty(await DrainAsync(first));
        Assert.Equal([DeadLetterReasons.RouteConditionFailed], await DeadLetterReasonsAsync());
    }

    // --- #241: a destination that fails ---

    [Fact]
    public async Task FailedRouteDestination_OnAMemorySource_IsDeadLettered()
    {
        _broker.AddEndpoint("Failing", new FailingEndPoint());
        _broker.AddRoute<Order>(r => r.To("Failing"));

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.IsType<ProcessResult.Completed>(result.Value);
        Assert.Equal([DeadLetterReasons.RouteDeliveryFailed], await DeadLetterReasonsAsync());
    }

    [Fact]
    public async Task FailedRouteDestination_DoesNotSkipTheOtherRoutesOrTheTopics()
    {
        _broker.AddEndpoint("Failing", new FailingEndPoint());
        var second = AddMemory("Second");
        var subscriber = AddMemory("Subscriber");
        _broker.AddRoute<Order>(r => r.To("Failing"));
        _broker.AddRoute<Order>(r => r.To("Second"));
        AddTopic("orders", "Subscriber");

        await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.Single(await DrainAsync(second));
        Assert.Single(await DrainAsync(subscriber));
        Assert.Equal([DeadLetterReasons.RouteDeliveryFailed], await DeadLetterReasonsAsync());
    }

    [Fact]
    public async Task FailedRouteDestination_OnANativeSource_IsRetriedAfterTheOtherDestinations()
    {
        _broker.AddEndpoint("Failing", new FailingEndPoint());
        var second = AddMemory("Second");
        _broker.AddRoute<Order>(r => r.To("Failing"));
        _broker.AddRoute<Order>(r => r.To("Second"));

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "Native", Ct);

        Assert.IsType<IOException>(Assert.IsType<ProcessResult.Retry>(result.Value).Exception);
        Assert.Single(await DrainAsync(second));
        Assert.Empty(await DrainAsync(_deadLetter));
    }

    [Fact]
    public async Task TwoFailedTopics_GiveOneDeadLetterCopy()
    {
        _broker.AddEndpoint("Failing", new FailingEndPoint());
        AddTopic("orders", "Failing");
        AddTopic("audit", "Failing");

        await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.Equal([DeadLetterReasons.TopicDeliveryFailed], await DeadLetterReasonsAsync());
    }

    [Fact]
    public async Task FailedRouteDestination_OnAPublish_IsDeadLetteredAndPublishReturns()
    {
        _broker.AddEndpoint("Failing", new FailingEndPoint());
        _broker.AddRoute<Order>(r => r.To("Failing"));

        await _broker.PublishAsync(new Order("1"), Ct);

        Assert.Equal([DeadLetterReasons.RouteDeliveryFailed], await DeadLetterReasonsAsync());
    }

    // --- #255: a destination that fails inside one topic ---

    /// <summary>A topic with a failing endpoint first, then a working one (returned) and <see cref="OrderSubscriber"/>.</summary>
    private MemoryQueueEndPoint AddTopicWithAFailingEndpoint()
    {
        _broker.AddEndpoint("Failing", new FailingEndPoint());
        var working = AddMemory("Working");
        _broker.AddTopic(new TopicContext
        {
            TopicName = "orders",
            MessageType = typeof(Order),
            SubscriberEndpoints = ["Failing", "Working"],
            SubscriberDispatchers = [(typeof(OrderSubscriber), nameof(OrderSubscriber))]
        });
        return working;
    }

    [Fact]
    public async Task FailedTopicEndpoint_DoesNotSkipTheTopicsOtherEndpointsOrSubscribers()
    {
        var working = AddTopicWithAFailingEndpoint();

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.IsType<ProcessResult.Completed>(result.Value);
        Assert.Single(await DrainAsync(working));
        Assert.Equal(["1"], _subscriber.Received);
        Assert.Equal([DeadLetterReasons.TopicDeliveryFailed], await DeadLetterReasonsAsync());
        Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Error && e.Message.Contains("endpoint 'Failing'", StringComparison.Ordinal));
    }

    [Fact]
    public async Task FailedTopicEndpoint_OnANativeSource_IsRetriedWithTheFirstFailure()
    {
        AddTopicWithAFailingEndpoint();
        _subscriber.FailFor.Add("1");

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "Native", Ct);

        Assert.IsType<IOException>(Assert.IsType<ProcessResult.Retry>(result.Value).Exception);
    }

    [Fact]
    public async Task PublishToATopicName_DeliversToEveryDestination_ThenThrowsTheFirstFailure()
    {
        var working = AddTopicWithAFailingEndpoint();

        await Assert.ThrowsAsync<IOException>(() => _broker.PublishAsync("orders", new Order("1"), Ct));

        Assert.Single(await DrainAsync(working));
        Assert.Equal(["1"], _subscriber.Received);
    }

    [Fact]
    public async Task PublishBatchToATopicName_DeliversToEveryDestination_ThenThrowsTheFirstFailure()
    {
        var working = AddTopicWithAFailingEndpoint();
        _subscriber.FailFor.Add("1");

        await Assert.ThrowsAsync<IOException>(() => _broker.PublishBatchAsync("orders", [new Order("1"), new Order("2")], Ct));

        Assert.Equal(2, (await DrainAsync(working)).Count);
        Assert.Equal(["1", "2"], _subscriber.Received);   // a subscriber failing on one message still gets the next
    }

    // --- #248: a route changed after it was registered ---

    [Fact]
    public async Task APlainFactoryRoute_ChangedAfterRegistration_StillSendsWhereItWasConfigured()
    {
        var first = AddMemory("First");
        var second = AddMemory("Second");
        var route = new RouteContext { MessageType = typeof(Order) };
        _broker.AddRoute(() => route, r => r.To("First"));

        route.DestinationEndpoint = "Second";
        route.ExcludedSourceEndpoint = "In";

        await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.Single(await DrainAsync(first));
        Assert.Empty(await DrainAsync(second));
    }

    [Fact]
    public async Task ARouteToAReadOnlyEndpoint_SendsNothing_AndLogsAWarning()
    {
        var readOnly = new MemoryQueueEndPoint("ReadOnly", mode: EndpointMode.ReadOnly);
        _broker.AddEndpoint("ReadOnly", readOnly);
        AddMemory("First");
        var route = new CustomRoute { MessageType = typeof(Order) };
        _broker.AddRoute(() => route, r => r.To("First"));
        route.DestinationEndpoint = "ReadOnly";   // a subclass is kept as it is, so this change is seen

        var result = await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.IsType<ProcessResult.Completed>(result.Value);
        Assert.Empty(await DrainAsync(readOnly));
        Assert.Empty(await DrainAsync(_deadLetter));
        Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Warning && e.Message == "Route cannot deliver to read-only endpoint 'ReadOnly'");
    }

    // --- #243: a filter that changes the source ---

    private sealed class AddressFilter(Action<IMessageContext> change) : IMessageFilter
    {
        public IMessageContext? Filter(IMessageContext context)
        {
            change(context);
            return context;
        }
    }

    [Fact]
    public async Task AFilterThatClearsTheAddress_DoesNotOpenAWhenNotFromLoopGuard()
    {
        var copies = AddMemory("Copies");
        _broker.AddFilter(new AddressFilter(c => c.Address = null));
        _broker.AddRoute<Order>(r => r.To("Copies").WhenNotFrom("Copies"));

        await _broker.ProcessAsync(Serialize(new Order("1")), "Copies", Ct);

        Assert.Empty(await DrainAsync(copies));
    }

    [Fact]
    public async Task AFilterThatRewritesTheSource_DoesNotChangeWhichRoutesAndTopicsMatch()
    {
        var fromIn = AddMemory("FromIn");
        _broker.AddFilter(new AddressFilter(c => c.Address!.From = "Elsewhere"));
        _broker.AddRoute<Order>(r => r.To("FromIn").WhenFrom("In"));
        AddTopic("in-only", "FromIn", new FromRouteCondition("In"));

        await _broker.ProcessAsync(Serialize(new Order("1")), "In", Ct);

        Assert.Equal(2, (await DrainAsync(fromIn)).Count);
    }
}
