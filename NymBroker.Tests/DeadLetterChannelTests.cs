using NymBroker.Core.Aggregator;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.PubSub;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.Serialize;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace NymBroker.Tests;

public sealed class DeadLetterChannelTests
{
    private sealed class Order { public int Id { get; set; } }

    private sealed class ThrowingConsumer : IConsume<Order>
    {
        public Task ConsumeAsync(Order message, IMessageContext context, CancellationToken ct = default)
            => throw new InvalidOperationException("consumer failure");
    }

    private sealed class OrderConsumer : IConsume<Order>
    {
        public List<Order> Received { get; } = [];
        public Task ConsumeAsync(Order message, IMessageContext context, CancellationToken ct = default)
        {
            Received.Add(message);
            return Task.CompletedTask;
        }
    }

    private static (NymBrokerImpl broker, MemoryQueueEndPoint dlq, MessageSerializerJson serializer)
        BuildBroker(string consumerKey, IMessageConsumer consumer)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKeyedSingleton<IMessageConsumer>(consumerKey, consumer);
        services.AddSingleton<MessageSerializerJson>();
        services.AddSingleton<IAggregator, AggregatorImpl>();
        var sp = services.BuildServiceProvider();

        var dlq = new MemoryQueueEndPoint("DLQ");
        var broker = TestBroker.Create(sp);

        broker.AddEndpoint("DLQ", dlq);
        broker.RegisterConsumer(typeof(Order), consumerKey);
        broker.SetDeadLetterEndpoint("DLQ");

        return (broker, dlq, sp.GetRequiredService<MessageSerializerJson>());
    }

    private static async Task<string> SerializeAsync<T>(MessageSerializerJson serializer, T message) where T : class
    {
        var ctx = new MessageContext<T> { Message = message };
        using var stream = serializer.Serialize(ctx);
        using var reader = new StreamReader(stream);
        return await reader.ReadToEndAsync();
    }

    [Fact]
    public async Task ConsumerFailure_MessageForwardedToDeadLetter()
    {
        var (broker, dlq, serializer) = BuildBroker(nameof(ThrowingConsumer), new ThrowingConsumer());

        var json = await SerializeAsync(serializer, new Order { Id = 7 });
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);

        var items = new List<string>();
        await foreach (var item in dlq.ReadAsync(TestContext.Current.CancellationToken)) items.Add(item);

        Assert.Single(items);
    }

    [Fact]
    public async Task SuccessfulConsumer_NothingSentToDeadLetter()
    {
        var consumer = new OrderConsumer();
        var (broker, dlq, serializer) = BuildBroker(nameof(OrderConsumer), consumer);

        var json = await SerializeAsync(serializer, new Order { Id = 1 });
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);

        Assert.Single(consumer.Received);

        var items = new List<string>();
        await foreach (var item in dlq.ReadAsync(TestContext.Current.CancellationToken)) items.Add(item);
        Assert.Empty(items);
    }

    [Fact]
    public async Task DeadLetterMessage_ContainsOriginalPayload()
    {
        var (broker, dlq, serializer) = BuildBroker(nameof(ThrowingConsumer), new ThrowingConsumer());

        var json = await SerializeAsync(serializer, new Order { Id = 42 });
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);

        var items = new List<string>();
        await foreach (var item in dlq.ReadAsync(TestContext.Current.CancellationToken)) items.Add(item);

        Assert.Contains("42", items[0]);
    }

    /// <summary>The log said "routing to dead letter" although there was no endpoint to route to (#161).</summary>
    [Fact]
    public async Task WithoutDeadLetterEndpoint_TheLogSaysTheMessageIsDropped()
    {
        var logger = new CapturingLogger<NymBrokerImpl>();
        var services = new ServiceCollection();
        services.AddKeyedSingleton<IMessageConsumer>(nameof(ThrowingConsumer), new ThrowingConsumer());
        var broker = TestBroker.Create(services.BuildServiceProvider(), logger);
        broker.RegisterConsumer(typeof(Order), nameof(ThrowingConsumer));

        await broker.PublishAsync(new Order { Id = 1 }, TestContext.Current.CancellationToken);

        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("routing to dead letter"));
        var dropped = Assert.Single(logger.Entries, e => e.Message.Contains("dropped"));
        Assert.Equal(LogLevel.Warning, dropped.Level);
        Assert.Contains("ConsumerFailed", dropped.Message);
    }

    [Fact]
    public async Task WithoutDeadLetterEndpoint_ConsumerFailureDoesNotThrow()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKeyedSingleton<IMessageConsumer>(nameof(ThrowingConsumer), new ThrowingConsumer());
        services.AddSingleton<MessageSerializerJson>();
        services.AddSingleton<IAggregator, AggregatorImpl>();
        var sp = services.BuildServiceProvider();

        var broker = TestBroker.Create(sp);
        broker.RegisterConsumer(typeof(Order), nameof(ThrowingConsumer));

        var serializer = sp.GetRequiredService<MessageSerializerJson>();
        var json = await SerializeAsync(serializer, new Order { Id = 1 });

        // Should not throw — failure is logged and swallowed.
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);
    }
}
