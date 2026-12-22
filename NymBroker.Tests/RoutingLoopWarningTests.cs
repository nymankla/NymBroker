using System.Collections.Immutable;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;

namespace NymBroker.Tests;

/// <summary>
/// <c>StartAsync</c> warns about a route or topic that sends to an endpoint the broker listens on without excluding
/// the messages received there, since each copy would be routed again (#242).
/// </summary>
public sealed class RoutingLoopWarningTests : IAsyncDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public sealed record Order(string Id);

    /// <summary>A custom route: the broker can't see whether its Evaluate checks the source.</summary>
    private sealed class CustomRoute : RouteContext
    {
        public override bool Evaluate(Type messageType, IMessageContext context, JsonElement messageElement)
            => context.Address?.From != DestinationEndpoint && base.Evaluate(messageType, context, messageElement);
    }

    /// <summary>A custom condition: the broker can't see whether it checks the source.</summary>
    private sealed class CustomCondition : IRouteCondition
    {
        public bool Evaluate(IMessageContext context, JsonElement messageElement) => context.Address?.From != "Copies";
    }

    private static readonly IRouteCondition Predicate = new JsonRouteCondition(_ => true);

    private readonly ServiceProvider _services = new ServiceCollection().BuildServiceProvider();
    private readonly CapturingLogger<NymBrokerImpl> _logger = new();
    private readonly NymBrokerImpl _broker;

    public RoutingLoopWarningTests()
    {
        _broker = TestBroker.Create(_services, _logger);
        _broker.AddEndpoint("In", new MemoryQueueEndPoint("In"));
        _broker.AddEndpoint("Copies", new MemoryQueueEndPoint("Copies"));
        _broker.AddEndpoint("Out", new MemoryQueueEndPoint("Out", mode: EndpointMode.WriteOnly));
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();

    private void AddTopic(string endpoint, IRouteCondition? condition = null)
        => _broker.AddTopic(new TopicContext
        {
            TopicName = "orders",
            MessageType = typeof(Order),
            Condition = condition,
            SubscriberEndpoints = ImmutableList.Create(endpoint)
        });

    private async Task<string[]> LoopWarningsAsync()
    {
        await _broker.StartAsync(Ct);
        await _broker.StopAsync(Ct);
        return [.. _logger.Entries.Where(e => e.Level == LogLevel.Warning && e.Message.Contains("routed again", StringComparison.Ordinal))
            .Select(e => e.Message)];
    }

    [Fact]
    public async Task ARouteToAnEndpointTheBrokerListensOn_WithoutASourceGuard_IsWarnedAbout()
    {
        _broker.AddRoute<Order>(r => r.To("Copies").When(_ => true));

        var warning = Assert.Single(await LoopWarningsAsync());
        Assert.StartsWith("The route sends to 'Copies', which the broker also listens on", warning, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ATopicToAnEndpointTheBrokerListensOn_WithoutASourceGuard_IsWarnedAbout()
    {
        AddTopic("Copies", Predicate);

        var warning = Assert.Single(await LoopWarningsAsync());
        Assert.StartsWith("Topic 'orders' sends to 'Copies'", warning, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnOrWithAGuardOnOneSideOnly_IsWarnedAbout()
    {
        _broker.AddRoute<Order>(r => r.To("Copies").Or(new NotFromRouteCondition("Copies"), Predicate));
        AddTopic("Copies", new OrRouteCondition(Predicate, new NotFromRouteCondition("Copies")));

        Assert.Equal(2, (await LoopWarningsAsync()).Length);
    }

    [Fact]
    public async Task RoutesThatExcludeTheirDestinationAsSource_AreNotWarnedAbout()
    {
        _broker.AddRoute<Order>(r => r.To("Copies").WhenNotFrom("copies"));
        _broker.AddRoute<Order>(r => r.To("Copies").WhenFrom("In"));
        _broker.AddRoute<Order>(r => r.To("Copies").And(Predicate, new NotFromRouteCondition("Copies")));
        _broker.AddRoute<Order>(r => r.To("Copies").Or(new FromRouteCondition("In"), new NotFromRouteCondition("Copies")));
        _broker.AddRoute<Order>(r => r.To("Out"));
        _broker.AddRoute(() => new CustomRoute(), r => r.To("Copies"));
        _broker.AddRoute(() => new RouteContext { Condition = new CustomCondition() }, r => r.To("Copies"));

        Assert.Empty(await LoopWarningsAsync());
    }

    [Fact]
    public async Task TopicsThatExcludeTheirEndpointAsSource_AreNotWarnedAbout()
    {
        AddTopic("Copies", new NotFromRouteCondition("Copies"));
        AddTopic("Copies", new AndRouteCondition(Predicate, new FromRouteCondition("In")));
        AddTopic("Copies", new CustomCondition());
        AddTopic("Out");

        Assert.Empty(await LoopWarningsAsync());
    }
}
