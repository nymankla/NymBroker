using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core.Factory;
using NymBroker.Core.Message;

namespace NymBroker.Tests;

/// <summary>
/// Subscribers are resolved by class name, so two classes with the same name must fail when they are registered: the
/// last one used to get the messages of both (#287).
/// </summary>
public sealed class DuplicateSubscriberTests
{
    public sealed class Order;
    public sealed class Invoice;

    /// <summary>How often <see cref="First.Handler"/> was called in one test: a singleton in its container.</summary>
    public sealed class Calls { public int Count; }

    public static class First
    {
        public sealed class Handler(Calls calls) : ISubscribe<Order>
        {
            public Task ReceiveAsync(Order message, IMessageContext context, CancellationToken ct = default)
            {
                Interlocked.Increment(ref calls.Count);
                return Task.CompletedTask;
            }
        }
    }

    public static class Second
    {
        public sealed class Handler : ISubscribe<Order>
        {
            public Task ReceiveAsync(Order message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
        }
    }

    public static class Third
    {
        public sealed class Handler : ISubscribe<Invoice>, IConsume<Invoice>
        {
            public Task ReceiveAsync(Invoice message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
            public Task ConsumeAsync(Invoice message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
        }
    }

    private static NymBrokerBuilder NewBuilder() => new ServiceCollection().AddNymBroker();

    private static void AssertNamesBoth<TFirst, TSecond>(Action register)
    {
        var ex = Assert.Throws<InvalidOperationException>(register);
        Assert.Contains(typeof(TFirst).FullName!, ex.Message);
        Assert.Contains(typeof(TSecond).FullName!, ex.Message);
        Assert.Contains("same class name", ex.Message);
    }

    [Fact]
    public void SameName_OnOneTopic_Throws_NamingBoth()
    {
        var topic = NewBuilder().AddTopic<Order>("orders").SubscribeWith<First.Handler>();

        AssertNamesBoth<First.Handler, Second.Handler>(() => topic.SubscribeWith<Second.Handler>());
    }

    [Fact]
    public void SameName_OnTwoTopics_Throws_NamingBoth()
    {
        var builder = NewBuilder().AddTopic<Order>("a").SubscribeWith<First.Handler>().Build();

        AssertNamesBoth<First.Handler, Second.Handler>(() => builder.AddTopic<Order>("b").SubscribeWith<Second.Handler>());
    }

    [Fact]
    public void SameName_ForAnotherMessageType_Throws_NamingBoth()
    {
        var builder = NewBuilder().AddTopic<Order>("orders").SubscribeWith<First.Handler>().Build();

        AssertNamesBoth<First.Handler, Third.Handler>(() => builder.AddTopic<Invoice>("invoices").SubscribeWith<Third.Handler>());
    }

    [Fact]
    public void AddSubscriber_ChecksTheNameToo_AndRegistersNothingWhenItThrows()
    {
        var builder = NewBuilder().AddSubscriber<First.Handler>();

        AssertNamesBoth<First.Handler, Second.Handler>(() => builder.AddSubscriber<Second.Handler>());

        Assert.Single(builder.Services, d => d.ServiceType == typeof(IMessageSubscriber));
    }

    [Fact]
    public void ConsumerAndSubscriber_MayShareAName()
        => NewBuilder().AddTopic<Order>("orders").SubscribeWith<First.Handler>().Build().AddConsumer<Third.Handler>().Build();

    [Fact]
    public async Task SameClass_OnTwoTopics_StillWorks()
    {
        var calls = new Calls();
        var services = new ServiceCollection().AddSingleton(calls);
        services.AddLogging();
        services.AddNymBroker()
            .AddSubscriber<First.Handler>()
            .AddTopic<Order>("a").SubscribeWith<First.Handler>().Build()
            .AddTopic<Order>("b").SubscribeWith<First.Handler>().Build()
            .Build();
        await using var provider = services.BuildServiceProvider();
        var broker = provider.GetRequiredService<INymBroker>();

        await broker.PublishAsync("a", new Order(), TestContext.Current.CancellationToken);
        await broker.PublishAsync("b", new Order(), TestContext.Current.CancellationToken);

        Assert.Equal(2, calls.Count);
    }
}
