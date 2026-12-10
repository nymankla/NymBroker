using NymBroker.Core.Aggregator;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Factory;
using NymBroker.Core.PubSub;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.Serialize;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace NymBroker.Tests;

public sealed class WireTapTests
{
    private sealed class Event { public string Name { get; set; } = ""; }

    private sealed class EventConsumer : IConsume<Event>
    {
        public List<Event> Received { get; } = [];
        public Task ConsumeAsync(Event message, IMessageContext context, CancellationToken ct = default)
        {
            Received.Add(message);
            return Task.CompletedTask;
        }
    }

    private static (NymBrokerImpl broker, EventConsumer consumer, MemoryQueueEndPoint tap,
        MessageSerializerJson serializer)
        BuildBroker()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var consumer = new EventConsumer();
        services.AddKeyedSingleton<IMessageConsumer>(nameof(EventConsumer), consumer);
        services.AddSingleton<MessageSerializerJson>();
        services.AddSingleton<IAggregator, AggregatorImpl>();
        var sp = services.BuildServiceProvider();

        var tap = new MemoryQueueEndPoint("Tap");
        var broker = TestBroker.Create(sp);

        broker.AddEndpoint("Tap", tap);
        broker.RegisterConsumer(typeof(Event), nameof(EventConsumer));
        broker.AddWireTap("Tap");

        return (broker, consumer, tap, sp.GetRequiredService<MessageSerializerJson>());
    }

    private static async Task<string> SerializeAsync<T>(MessageSerializerJson serializer, T message) where T : class
    {
        var ctx = new MessageContext<T> { Message = message };
        using var stream = serializer.Serialize(ctx);
        using var reader = new StreamReader(stream);
        return await reader.ReadToEndAsync();
    }

    [Fact]
    public async Task MessageCopiedToTap_AndConsumerStillReceives()
    {
        var (broker, consumer, tap, serializer) = BuildBroker();

        var json = await SerializeAsync(serializer, new Event { Name = "test" });
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);

        Assert.Single(consumer.Received);

        var tapItems = new List<string>();
        await foreach (var item in tap.ReadAsync(TestContext.Current.CancellationToken)) tapItems.Add(item);
        Assert.Single(tapItems);
    }

    [Fact]
    public async Task SplitMessage_TapGetsEachPartOnce_NotTheReassembledMessage()
    {
        var (broker, consumer, tap, _) = BuildBroker();
        var inbound = new MemoryQueueEndPoint("In");
        broker.AddEndpoint("In", inbound);
        var ct = TestContext.Current.CancellationToken;

        var name = string.Concat(Enumerable.Range(0, 500).Select(_ => Guid.NewGuid().ToString("N")));
        await broker.PostAsync("In", new Event { Name = name }, ct, splitThresholdBytes: 4096, compress: false);
        var parts = new List<string>();
        await foreach (var part in inbound.ReadAsync(ct)) parts.Add(part);
        Assert.True(parts.Count > 1);

        foreach (var part in parts)
            await broker.ProcessAsync(part, "In", ct);

        Assert.Equal(name, Assert.Single(consumer.Received).Name);
        var tapped = new List<string>();
        await foreach (var item in tap.ReadAsync(ct)) tapped.Add(item);
        Assert.Equal(parts, tapped);
    }

    [Fact]
    public async Task MultipleTaps_AllReceiveCopy()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var consumer = new EventConsumer();
        services.AddKeyedSingleton<IMessageConsumer>(nameof(EventConsumer), consumer);
        services.AddSingleton<MessageSerializerJson>();
        services.AddSingleton<IAggregator, AggregatorImpl>();
        var sp = services.BuildServiceProvider();

        var tap1 = new MemoryQueueEndPoint("Tap1");
        var tap2 = new MemoryQueueEndPoint("Tap2");

        var broker = TestBroker.Create(sp);

        broker.AddEndpoint("Tap1", tap1);
        broker.AddEndpoint("Tap2", tap2);
        broker.RegisterConsumer(typeof(Event), nameof(EventConsumer));
        broker.AddWireTap("Tap1");
        broker.AddWireTap("Tap2");

        var json = await SerializeAsync(sp.GetRequiredService<MessageSerializerJson>(), new Event { Name = "x" });
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);

        var items1 = new List<string>();
        await foreach (var item in tap1.ReadAsync(TestContext.Current.CancellationToken)) items1.Add(item);
        Assert.Single(items1);

        var items2 = new List<string>();
        await foreach (var item in tap2.ReadAsync(TestContext.Current.CancellationToken)) items2.Add(item);
        Assert.Single(items2);
    }

    /// <summary>A send-only tap whose sends wait until <see cref="Release"/>, so a test can see what runs at the same time.</summary>
    private sealed class GatedTap : IEndPoint
    {
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly SemaphoreSlim _sendStarted = new(0);
        private readonly List<byte[]> _received = [];

        public EndpointMode Mode => EndpointMode.WriteOnly;

        public int ReceivedCount { get { lock (_received) return _received.Count; } }

        public async Task PostAsync(byte[] message, CancellationToken ct = default)
        {
            _sendStarted.Release();
            await _release.Task.WaitAsync(ct);
            lock (_received) _received.Add(message);
        }

        public async Task WaitForSendStartAsync()
            => Assert.True(await _sendStarted.WaitAsync(TimeSpan.FromSeconds(5)), "The tap's send did not start.");

        public void Release() => _release.TrySetResult();

        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());
    }

    private static (NymBrokerImpl Broker, EventConsumer Consumer, MessageSerializerJson Serializer) BuildBroker(
        params (string Name, IEndPoint Tap, WireTapOptions? Options)[] taps)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var consumer = new EventConsumer();
        services.AddKeyedSingleton<IMessageConsumer>(nameof(EventConsumer), consumer);
        services.AddSingleton<MessageSerializerJson>();
        services.AddSingleton<IAggregator, AggregatorImpl>();
        var sp = services.BuildServiceProvider();

        var broker = TestBroker.Create(sp);
        broker.RegisterConsumer(typeof(Event), nameof(EventConsumer));
        foreach (var (name, tap, options) in taps)
        {
            broker.AddEndpoint(name, tap);
            broker.AddWireTap(name, options);
        }
        return (broker, consumer, sp.GetRequiredService<MessageSerializerJson>());
    }

    private static WireTapOptions Background(int capacity = 10_000) => new() { SendInBackground = true, BackgroundCapacity = capacity };

    [Fact]
    public async Task SynchronousTaps_AreSentAtTheSameTime_AndProcessingWaitsForBoth()
    {
        // #142: taps were awaited one after another, so each added its full send time to every message.
        var (tap1, tap2) = (new GatedTap(), new GatedTap());
        var (broker, consumer, serializer) = BuildBroker(("Tap1", tap1, null), ("Tap2", tap2, null));

        var processing = broker.ProcessAsync(await SerializeAsync(serializer, new Event { Name = "x" }), "In", TestContext.Current.CancellationToken);

        await tap1.WaitForSendStartAsync();
        await tap2.WaitForSendStartAsync();   // started while tap1's send is still waiting
        Assert.False(processing.IsCompleted);
        Assert.Empty(consumer.Received);

        tap1.Release();
        tap2.Release();
        await processing;
        Assert.Single(consumer.Received);
        Assert.Equal((1, 1), (tap1.ReceivedCount, tap2.ReceivedCount));
    }

    [Fact]
    public async Task BackgroundTap_DoesNotHoldUpProcessing_AndSendsTheCopyLater()
    {
        var tap = new GatedTap();
        var (broker, consumer, serializer) = BuildBroker(("Tap", tap, Background()));
        await broker.StartAsync(TestContext.Current.CancellationToken);

        await broker.ProcessAsync(await SerializeAsync(serializer, new Event { Name = "x" }), "In", TestContext.Current.CancellationToken);

        Assert.Single(consumer.Received);   // processed while the tap's send is still waiting
        await tap.WaitForSendStartAsync();
        tap.Release();
        await broker.StopAsync(TestContext.Current.CancellationToken);
        Assert.Equal(1, tap.ReceivedCount);
    }

    [Fact]
    public async Task BackgroundTap_WhenItsQueueIsFull_DropsTheCopy_AndStillProcessesTheMessage()
    {
        var tap = new GatedTap();
        var (broker, consumer, serializer) = BuildBroker(("Tap", tap, Background(capacity: 1)));
        await broker.StartAsync(TestContext.Current.CancellationToken);
        var json = await SerializeAsync(serializer, new Event { Name = "x" });

        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);
        await tap.WaitForSendStartAsync();   // copy 1 is being sent
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);   // copy 2 waits in the queue
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);   // copy 3 does not fit: dropped

        tap.Release();
        await broker.StopAsync(TestContext.Current.CancellationToken);
        Assert.Equal(3, consumer.Received.Count);
        Assert.Equal(2, tap.ReceivedCount);
    }

    [Fact]
    public async Task BackgroundTap_SendsWhatIsQueued_WhenTheBrokerStops()
    {
        var tap = new GatedTap();
        var (broker, _, serializer) = BuildBroker(("Tap", tap, Background()));
        await broker.StartAsync(TestContext.Current.CancellationToken);
        var json = await SerializeAsync(serializer, new Event { Name = "x" });
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);
        await tap.WaitForSendStartAsync();

        var stopping = broker.StopAsync(TestContext.Current.CancellationToken);
        Assert.False(stopping.IsCompleted);   // waits for the queued copies
        tap.Release();
        await stopping;

        Assert.Equal(2, tap.ReceivedCount);
    }

    [Fact]
    public async Task BackgroundTap_BeforeTheBrokerStarts_SendsTheCopyInline()
    {
        var tap = new MemoryQueueEndPoint("Tap");
        var (broker, consumer, serializer) = BuildBroker(("Tap", tap, Background()));

        await broker.ProcessAsync(await SerializeAsync(serializer, new Event { Name = "x" }), "In", TestContext.Current.CancellationToken);

        Assert.Single(consumer.Received);
        var tapItems = new List<string>();
        await foreach (var item in tap.ReadAsync(TestContext.Current.CancellationToken)) tapItems.Add(item);
        Assert.Single(tapItems);
    }

    [Fact]
    public void AddWireTap_RejectsACapacityBelowOne()
        => Assert.Throws<ArgumentOutOfRangeException>(() => new NymBrokerBuilder(new ServiceCollection())
            .AddWireTap("Tap", o => o.BackgroundCapacity = 0));

    [Fact]
    public async Task TapContainsRawJsonPayload()
    {
        var (broker, _, tap, serializer) = BuildBroker();

        var json = await SerializeAsync(serializer, new Event { Name = "hello" });
        await broker.ProcessAsync(json, "In", TestContext.Current.CancellationToken);

        var tapItems = new List<string>();
        await foreach (var item in tap.ReadAsync(TestContext.Current.CancellationToken)) tapItems.Add(item);

        Assert.Contains("hello", tapItems[0]);
    }
}
