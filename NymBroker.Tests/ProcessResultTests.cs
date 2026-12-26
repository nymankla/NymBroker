using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Factory;
using NymBroker.Core;
using NymBroker.Core.Message;
using NymBroker.Core.Serialize;
using NymBroker.Core.Impl;
using NymBroker.Core.Splitter;

namespace NymBroker.Tests;

/// <summary>
/// The result <see cref="INymBroker.ProcessAsync(byte[], string?, CancellationToken)"/> returns to the source endpoint,
/// for endpoints that dead-letter natively ("Native") and those that rely on the broker's dead-letter endpoint ("Plain").
/// </summary>
public sealed class ProcessResultTests
{
    private const string Native = "Native";
    private const string Plain = "Plain";
    private const string DeadLetters = "DLQ";

    [MessageName("tests.processresult.order")]
    public sealed class ResultOrder
    {
        public int Id { get; set; }
        public string Payload { get; set; } = "";
    }

    public sealed class OkConsumer : IConsume<ResultOrder>
    {
        public Task ConsumeAsync(ResultOrder message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
    }

    public sealed class ThrowingConsumer : IConsume<ResultOrder>
    {
        public Task ConsumeAsync(ResultOrder message, IMessageContext context, CancellationToken ct = default)
            => throw new InvalidOperationException("consumer failed");
    }

    /// <summary>Throws what HttpClient throws on a timeout, while the broker's token is not cancelled.</summary>
    public sealed class TimingOutConsumer : IConsume<ResultOrder>
    {
        public Task ConsumeAsync(ResultOrder message, IMessageContext context, CancellationToken ct = default)
            => throw new TaskCanceledException("The request was canceled due to the configured HttpClient.Timeout.");
    }

    public sealed class TimingOutSubscriber : ISubscribe<ResultOrder>
    {
        public Task ReceiveAsync(ResultOrder message, IMessageContext context, CancellationToken ct = default)
            => throw new TaskCanceledException("The request was canceled due to the configured HttpClient.Timeout.");
    }

    /// <summary>Simulates the broker stopping while the consumer runs: cancels the broker's token, then observes it.</summary>
    public sealed class CancellingConsumer : IConsume<ResultOrder>
    {
        public static CancellationTokenSource? Source { get; set; }

        public Task ConsumeAsync(ResultOrder message, IMessageContext context, CancellationToken ct = default)
        {
            Source!.Cancel();
            ct.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }
    }

    public sealed class ThrowingSubscriber : ISubscribe<ResultOrder>
    {
        public Task ReceiveAsync(ResultOrder message, IMessageContext context, CancellationToken ct = default)
            => throw new InvalidOperationException("subscriber failed");
    }

    /// <summary>Event-driven test endpoint; records what is posted to it and can be told to fail posts.</summary>
    private sealed class FakeEndPoint(bool usesNativeDeadLetter, bool failPosts = false) : IEndPointEventDriven
    {
        public ConcurrentQueue<byte[]> Posted { get; } = new();
        public bool UsesNativeDeadLetter => usesNativeDeadLetter;

        public Task PostAsync(byte[] message, CancellationToken ct = default)
        {
            if (failPosts) throw new IOException("destination unavailable");
            Posted.Enqueue(message);
            return Task.CompletedTask;
        }

        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());
        public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct) => Task.CompletedTask;
        public Task StopListeningAsync() => Task.CompletedTask;
    }

    private sealed record Harness(INymBroker Broker, MemoryQueueEndPoint DeadLetterQueue, FakeEndPoint NativeEndPoint, MessageSerializerJson Serializer)
    {
        public async Task<List<string>> DrainDeadLettersAsync()
        {
            var items = new List<string>();
            await foreach (var item in DeadLetterQueue.ReadAsync(TestContext.Current.CancellationToken)) items.Add(item);
            return items;
        }
    }

    private static Harness Build(Action<NymBrokerBuilder> configure)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var nativeEndPoint = new FakeEndPoint(usesNativeDeadLetter: true);

        var builder = services.AddNymBroker()
            .AddMemoryEndPoint(DeadLetters)
            .WithDeadLetterEndpoint(DeadLetters);
        builder.Services.AddKeyedSingleton<IEndPoint>(Native, nativeEndPoint);
        builder.RegisterEndpoint(Native);
        builder.Services.AddKeyedSingleton<IEndPoint>(Plain, new FakeEndPoint(usesNativeDeadLetter: false));
        builder.RegisterEndpoint(Plain);
        configure(builder);
        builder.Build();

        var sp = services.BuildServiceProvider();
        return new Harness(
            sp.GetRequiredService<INymBroker>(),
            (MemoryQueueEndPoint)sp.GetRequiredKeyedService<IEndPoint>(DeadLetters),
            nativeEndPoint,
            sp.GetRequiredService<MessageSerializerJson>());
    }

    private static byte[] Envelope<T>(MessageSerializerJson serializer, T message, DateTime? created = null) where T : class
    {
        var context = new MessageContext<T> { Message = message };
        if (created.HasValue) context.Created = created.Value;
        using var stream = serializer.Serialize(context);
        using var copy = new MemoryStream();
        stream.CopyTo(copy);
        return copy.ToArray();
    }

    // --- Success ---

    [Theory]
    [InlineData(Native)]
    [InlineData(Plain)]
    public async Task Success_ReturnsCompleted(string source)
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 1 }), source, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        Assert.Empty(await h.DrainDeadLettersAsync());
    }

    // --- Undecodable bytes: dead-lettered on both paths (previously dropped) ---

    [Fact]
    public async Task DeserializationFailure_Native_ReturnsDeadLetter()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());

        var result = await h.Broker.ProcessAsync("not json at all", Native, TestContext.Current.CancellationToken);

        var dead = Assert.IsType<ProcessResult.DeadLetter>(result.Value);
        Assert.Equal(DeadLetterReasons.DeserializationFailed, dead.Reason);
        Assert.NotNull(result.Exception);
        Assert.Empty(await h.DrainDeadLettersAsync());
    }

    [Fact]
    public async Task DeserializationFailure_Plain_PostsToDeadLetterEndpoint_AndCompletes()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());

        var result = await h.Broker.ProcessAsync("not json at all", Plain, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        var item = Assert.Single(await h.DrainDeadLettersAsync());
        var ctx = (RawMessageContext)new MessageSerializerJson().Deserialize(item);
        Assert.Equal(DeadLetterReasons.DeserializationFailed, ctx.DeadLetter!.Reason);
        Assert.Equal("not json at all", Encoding.UTF8.GetString(Convert.FromBase64String(
            MessageSerializerJson.DeserializeMessage<UndecodableMessage>(ctx)!.PayloadBase64)));
    }

    // --- Expired ---

    [Fact]
    public async Task Expired_Native_ReturnsDeadLetter()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>().DiscardMessagesOlderThan(TimeSpan.FromMinutes(1)));
        var raw = Envelope(h.Serializer, new ResultOrder { Id = 2 }, DateTime.UtcNow.AddHours(-1));

        var result = await h.Broker.ProcessAsync(raw, Native, TestContext.Current.CancellationToken);

        var dead = Assert.IsType<ProcessResult.DeadLetter>(result.Value);
        Assert.Equal(DeadLetterReasons.Expired, dead.Reason);
        Assert.Empty(await h.DrainDeadLettersAsync());
    }

    [Fact]
    public async Task Expired_Plain_PostsToDeadLetterEndpoint_AndCompletes()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>().DiscardMessagesOlderThan(TimeSpan.FromMinutes(1)));
        var raw = Envelope(h.Serializer, new ResultOrder { Id = 2 }, DateTime.UtcNow.AddHours(-1));

        var result = await h.Broker.ProcessAsync(raw, Plain, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        Assert.Single(await h.DrainDeadLettersAsync());
    }

    // --- Split message with an unknown compression codec ---

    [Theory]
    [InlineData(Native, typeof(ProcessResult.DeadLetter), 0)]
    [InlineData(Plain, typeof(ProcessResult.Completed), 1)]
    public async Task UnknownCompression_IsDeadLettered(string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());
        var part = Envelope(h.Serializer, new SplitMessage
        {
            CorrelationId = Guid.NewGuid(),
            CorrelationSequence = 0,
            GroupSize = 1,
            Body = Convert.ToBase64String("payload"u8.ToArray()),
            Compression = "lz4"
        });

        var result = await h.Broker.ProcessAsync(part, source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        if (expected == typeof(ProcessResult.DeadLetter))
            Assert.Equal(DeadLetterReasons.UnknownCompression, Assert.IsType<ProcessResult.DeadLetter>(result.Value).Reason);
        Assert.Equal(expectedOnDeadLetterEndpoint, (await h.DrainDeadLettersAsync()).Count);
    }

    // --- A payload the consumer's or subscriber's type can't be read from (#256) ---

    /// <summary>An envelope for <see cref="ResultOrder"/> with <paramref name="payload"/> as its message.</summary>
    private static byte[] OrderEnvelope(string payload) => Encoding.UTF8.GetBytes(
        $$"""{"id":"{{Guid.NewGuid()}}","messageType":"tests.processresult.order","created":"{{DateTime.UtcNow:O}}","message":{{payload}}}""");

    [Theory]
    [InlineData("""{"id":"abc"}""", Native, typeof(ProcessResult.DeadLetter), 0)]
    [InlineData("""{"id":"abc"}""", Plain, typeof(ProcessResult.Completed), 1)]
    [InlineData("null", Native, typeof(ProcessResult.DeadLetter), 0)]
    [InlineData("null", Plain, typeof(ProcessResult.Completed), 1)]
    public async Task PayloadThatDoesNotFitTheConsumer_IsDeadLettered(string payload, string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());

        var result = await h.Broker.ProcessAsync(OrderEnvelope(payload), source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        if (expected == typeof(ProcessResult.DeadLetter))
            Assert.Equal(DeadLetterReasons.PayloadDeserializationFailed, Assert.IsType<ProcessResult.DeadLetter>(result.Value).Reason);
        var deadLetters = await h.DrainDeadLettersAsync();
        Assert.Equal(expectedOnDeadLetterEndpoint, deadLetters.Count);
        Assert.All(deadLetters, d => Assert.Contains(DeadLetterReasons.PayloadDeserializationFailed, d, StringComparison.Ordinal));
    }

    [Fact]
    public async Task PayloadThatDoesNotFitATopicSubscriber_IsSentNowhere_AndDeadLettered()
    {
        var archive = new MemoryQueueEndPoint("Archive");
        var h = Build(b =>
        {
            b.Services.AddKeyedSingleton<IEndPoint>("Archive", archive);
            b.RegisterEndpoint("Archive");
            b.AddRoute<ResultOrder>(r => r.To("Archive"))
                .AddTopic<ResultOrder>("orders").SubscribeWith<ThrowingSubscriber>().Build();
        });

        var result = await h.Broker.ProcessAsync(OrderEnvelope("""{"id":"abc"}"""), Native, TestContext.Current.CancellationToken);

        Assert.Equal(DeadLetterReasons.PayloadDeserializationFailed, Assert.IsType<ProcessResult.DeadLetter>(result.Value).Reason);
        Assert.Empty(await archive.ReadAsync(TestContext.Current.CancellationToken).ToListAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task SplitPartThatIsNotBase64_IsDeadLettered()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());
        var part = Envelope(h.Serializer, new SplitMessage { CorrelationId = Guid.NewGuid(), GroupSize = 2, Body = "not base64!" });

        var result = await h.Broker.ProcessAsync(part, Native, TestContext.Current.CancellationToken);

        Assert.Equal(DeadLetterReasons.PayloadDeserializationFailed, Assert.IsType<ProcessResult.DeadLetter>(result.Value).Reason);
    }

    // --- Split message whose reassembled bytes don't decompress (#186) ---

    [Theory]
    [InlineData("zstd", Native, typeof(ProcessResult.DeadLetter), 0)]
    [InlineData("brotli", Native, typeof(ProcessResult.DeadLetter), 0)]
    [InlineData("zstd", Plain, typeof(ProcessResult.Completed), 1)]
    public async Task CorruptCompressedSplitMessage_IsDeadLettered_AsDecompressionFailed(string codec, string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());
        var correlationId = Guid.NewGuid();
        var garbage = Enumerable.Range(0, 4096).Select(i => (byte)(i * 151 % 251)).ToArray();
        SplitMessage Part(int sequence) => new()
        {
            CorrelationId = correlationId,
            CorrelationSequence = sequence,
            GroupSize = 2,
            Body = Convert.ToBase64String(garbage[(sequence * 2048)..((sequence + 1) * 2048)]),
            Compression = codec
        };

        Assert.Equal(ProcessResult.Completed.Instance, await h.Broker.ProcessAsync(Envelope(h.Serializer, Part(0)), source, TestContext.Current.CancellationToken));
        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, Part(1)), source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        if (expected == typeof(ProcessResult.DeadLetter))
        {
            var deadLetter = Assert.IsType<ProcessResult.DeadLetter>(result.Value);
            Assert.Equal(DeadLetterReasons.DecompressionFailed, deadLetter.Reason);
            Assert.Contains(correlationId.ToString(), deadLetter.Description);
        }
        Assert.Equal(expectedOnDeadLetterEndpoint, (await h.DrainDeadLettersAsync()).Count);
    }

    // --- Split message over the size limit (decompression bomb, GHSA-h662-fqjq-w6mw) ---

    private static byte[] SplitPart(MessageSerializerJson serializer, byte[] body, string? compression) => Envelope(serializer, new SplitMessage
    {
        CorrelationId = Guid.NewGuid(),
        CorrelationSequence = 0,
        GroupSize = 1,
        Body = Convert.ToBase64String(body),
        Compression = compression
    });

    [Theory]
    [InlineData("zstd", Native, typeof(ProcessResult.DeadLetter), 0)]
    [InlineData("brotli", Native, typeof(ProcessResult.DeadLetter), 0)]
    [InlineData("zstd", Plain, typeof(ProcessResult.Completed), 1)]
    public async Task DecompressionBomb_IsDeadLettered_AsMessageTooLarge(string codec, string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b => b.AddConsumer<OkConsumer>().LimitSplitMessageSize(1024 * 1024));
        ICompressor compressor = codec == "zstd" ? new ZstandardCompressor() : new BrotliCompressor();
        var bomb = compressor.Compress(new byte[8 * 1024 * 1024]);   // a few KB that expand to 8 MiB

        var result = await h.Broker.ProcessAsync(SplitPart(h.Serializer, bomb, codec), source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        if (expected == typeof(ProcessResult.DeadLetter))
            Assert.Equal(DeadLetterReasons.MessageTooLarge, Assert.IsType<ProcessResult.DeadLetter>(result.Value).Reason);
        Assert.Equal(expectedOnDeadLetterEndpoint, (await h.DrainDeadLettersAsync()).Count);
    }

    [Fact]
    public async Task DecompressionBomb_OverTheDefaultLimit_IsDeadLettered()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>());
        var bomb = new ZstandardCompressor().Compress(new byte[NymBrokerImpl.DefaultMaxSplitMessageBytes + 1]);

        var result = await h.Broker.ProcessAsync(SplitPart(h.Serializer, bomb, "zstd"), Native, TestContext.Current.CancellationToken);

        Assert.Equal(DeadLetterReasons.MessageTooLarge, Assert.IsType<ProcessResult.DeadLetter>(result.Value).Reason);
    }

    [Fact]
    public async Task UncompressedSplitMessage_OverTheLimit_IsDeadLettered()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>().LimitSplitMessageSize(1024));

        var result = await h.Broker.ProcessAsync(SplitPart(h.Serializer, new byte[2048], null), Native, TestContext.Current.CancellationToken);

        Assert.Equal(DeadLetterReasons.MessageTooLarge, Assert.IsType<ProcessResult.DeadLetter>(result.Value).Reason);
    }

    [Fact]
    public async Task SplitMessage_UnderTheLimit_IsStillProcessed()
    {
        var h = Build(b => b.AddConsumer<OkConsumer>().LimitSplitMessageSize(64 * 1024));
        var envelope = Envelope(h.Serializer, new ResultOrder { Id = 7 });

        var result = await h.Broker.ProcessAsync(SplitPart(h.Serializer, new ZstandardCompressor().Compress(envelope), "zstd"), Native,
            TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void LimitSplitMessageSize_NotPositive_Throws(int maxBytes)
        => Assert.Throws<ArgumentOutOfRangeException>(() => new ServiceCollection().AddNymBroker().LimitSplitMessageSize(maxBytes));

    // --- Consumer throws: native endpoints retry (transport dead-letters at its limit) ---

    [Fact]
    public async Task ConsumerFailure_Native_ReturnsRetry_WithException()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>());

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 3 }), Native, TestContext.Current.CancellationToken);

        var retry = Assert.IsType<ProcessResult.Retry>(result.Value);
        Assert.IsType<InvalidOperationException>(retry.Exception);
        Assert.Equal("consumer failed", retry.Description);
        Assert.Empty(await h.DrainDeadLettersAsync());
    }

    [Fact]
    public async Task ConsumerFailure_Plain_PostsToDeadLetterEndpoint_AndCompletes()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>());

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 3 }), Plain, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        Assert.Single(await h.DrainDeadLettersAsync());
    }

    // --- Consumer registered with RetryOnFailure = false: dead-lettered at once ---

    [Fact]
    public async Task ConsumerFailure_RetryOff_Native_ReturnsDeadLetter()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>(o => o.RetryOnFailure = false));

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 3 }), Native, TestContext.Current.CancellationToken);

        var dead = Assert.IsType<ProcessResult.DeadLetter>(result.Value);
        Assert.Equal(DeadLetterReasons.ConsumerFailed, dead.Reason);
        Assert.Equal("consumer failed", dead.Description);
        Assert.IsType<InvalidOperationException>(result.Exception);
        Assert.Empty(await h.DrainDeadLettersAsync());
    }

    [Fact]
    public async Task ConsumerFailure_RetryOff_Plain_PostsToDeadLetterEndpoint_AndCompletes()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>(o => o.RetryOnFailure = false));

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 3 }), Plain, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        var item = Assert.Single(await h.DrainDeadLettersAsync());
        var ctx = (RawMessageContext)new MessageSerializerJson().Deserialize(item);
        Assert.Equal(DeadLetterReasons.ConsumerFailed, ctx.DeadLetter!.Reason);
    }

    [Fact]
    public async Task ConsumerFailure_RetryOnExplicitlyTrue_Native_ReturnsRetry()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>(o => o.RetryOnFailure = true));

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 3 }), Native, TestContext.Current.CancellationToken);

        Assert.IsType<ProcessResult.Retry>(result.Value);
    }

    [Fact]
    public void AddConsumer_SameConsumerWithDifferentRetryOption_Throws()
    {
        var builder = new ServiceCollection().AddNymBroker().AddConsumer<ThrowingConsumer>();

        builder.AddConsumer<ThrowingConsumer>(o => o.RetryOnFailure = true); // same options: a no-op
        Assert.Throws<InvalidOperationException>(() => builder.AddConsumer<ThrowingConsumer>(o => o.RetryOnFailure = false));
    }

    // --- A consumer's own cancellation (e.g. an HTTP timeout) is a failure, not a shutdown ---

    [Theory]
    [InlineData(Native, typeof(ProcessResult.Retry), 0)]
    [InlineData(Plain, typeof(ProcessResult.Completed), 1)]
    public async Task ConsumerTimeout_IsAFailure_NotAShutdown(string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b => b.AddConsumer<TimingOutConsumer>());

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 5 }), source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        if (expected == typeof(ProcessResult.Retry))
            Assert.IsType<TaskCanceledException>(result.Exception);
        Assert.Equal(expectedOnDeadLetterEndpoint, (await h.DrainDeadLettersAsync()).Count);
    }

    [Theory]
    [InlineData(Native, typeof(ProcessResult.Retry), 0)]
    [InlineData(Plain, typeof(ProcessResult.Completed), 1)]
    public async Task SubscriberTimeout_IsAFailure_NotAShutdown(string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b => b.AddTopic<ResultOrder>("orders").SubscribeWith<TimingOutSubscriber>().Build());

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 6 }), source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        Assert.Equal(expectedOnDeadLetterEndpoint, (await h.DrainDeadLettersAsync()).Count);
    }

    [Fact]
    public async Task Cancellation_OfTheBrokersToken_StillPropagates()
    {
        var h = Build(b => b.AddConsumer<CancellingConsumer>());
        using var cts = new CancellationTokenSource();
        CancellingConsumer.Source = cts;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 7 }), Native, cts.Token));
        Assert.Empty(await h.DrainDeadLettersAsync());
    }

    // --- Topic fan-out throws ---

    [Theory]
    [InlineData(Native, typeof(ProcessResult.Retry), 0)]
    [InlineData(Plain, typeof(ProcessResult.Completed), 1)]
    public async Task TopicFailure_IsRetriedNatively_OrDeadLettered(string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b => b.AddTopic<ResultOrder>("orders").SubscribeWith<ThrowingSubscriber>().Build());

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 4 }), source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        Assert.Equal(expectedOnDeadLetterEndpoint, (await h.DrainDeadLettersAsync()).Count);
    }

    // --- Posting to a route's destination throws: settled like a topic failure (#241) ---

    [Theory]
    [InlineData(Native, typeof(ProcessResult.Retry), 0)]
    [InlineData(Plain, typeof(ProcessResult.Completed), 1)]
    public async Task RouteDestinationFailure_IsRetriedNatively_OrDeadLettered(string source, Type expected, int expectedOnDeadLetterEndpoint)
    {
        var h = Build(b =>
        {
            b.Services.AddKeyedSingleton<IEndPoint>("Failing", new FakeEndPoint(usesNativeDeadLetter: false, failPosts: true));
            b.RegisterEndpoint("Failing");
            b.AddRoute<ResultOrder>(r => r.To("Failing"));
        });

        var result = await h.Broker.ProcessAsync(Envelope(h.Serializer, new ResultOrder { Id = 5 }), source, TestContext.Current.CancellationToken);

        Assert.IsType(expected, result.Value);
        Assert.Equal(expectedOnDeadLetterEndpoint, (await h.DrainDeadLettersAsync()).Count);
    }

    // --- Split messages: the part that completes the group carries the reassembled result ---

    [Fact]
    public async Task SplitMessage_LastPartCarriesInnerResult()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>());
        var payload = string.Concat(Enumerable.Range(0, 60).Select(_ => Guid.NewGuid().ToString("N")));
        await h.Broker.PostAsync(Native, new ResultOrder { Id = 6, Payload = payload }, TestContext.Current.CancellationToken,
            splitThresholdBytes: 400, compress: false);
        var parts = h.NativeEndPoint.Posted.ToList();
        Assert.True(parts.Count > 1);

        var results = new List<ProcessResult>();
        foreach (var part in parts)
            results.Add(await h.Broker.ProcessAsync(part, Native, TestContext.Current.CancellationToken));

        Assert.All(results.Take(parts.Count - 1), r => Assert.Equal(ProcessResult.Completed.Instance, r));
        Assert.IsType<ProcessResult.Retry>(results[^1].Value);
    }

    /// <summary>
    /// A transport like RabbitMQ dead-letters the received bytes, which are only the last part, so the broker posts the
    /// whole message to its dead-letter endpoint when it has one (#254).
    /// </summary>
    [Fact]
    public async Task SplitMessage_DeadLetteredOnATransportThatKeepsOnlyThePart_IsPostedWholeByTheBroker()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>(o => o.RetryOnFailure = false));
        var payload = string.Concat(Enumerable.Range(0, 60).Select(_ => Guid.NewGuid().ToString("N")));
        await h.Broker.PostAsync(Native, new ResultOrder { Id = 6, Payload = payload }, TestContext.Current.CancellationToken,
            splitThresholdBytes: 400, compress: false);

        foreach (var part in h.NativeEndPoint.Posted.ToList())
            Assert.Equal(ProcessResult.Completed.Instance, await h.Broker.ProcessAsync(part, Native, TestContext.Current.CancellationToken));

        var dead = h.Serializer.Deserialize(Assert.Single(await h.DrainDeadLettersAsync()));
        Assert.Equal(DeadLetterReasons.ConsumerFailed, dead.DeadLetter?.Reason);
        Assert.Equal(Native, dead.DeadLetter?.SourceEndpoint);
        Assert.Equal(MessageTypeName.Get(typeof(ResultOrder)), dead.MessageType);
        Assert.Contains(payload, Assert.IsType<RawMessageContext>(dead).RawMessage.GetRawText());
    }

    // --- PublishAsync has no transport: non-native behaviour, a Retry surfaces as an exception ---

    [Fact]
    public async Task PublishAsync_ConsumerFailure_IsDeadLetteredByBroker_WithoutThrowing()
    {
        var h = Build(b => b.AddConsumer<ThrowingConsumer>());

        await h.Broker.PublishAsync(new ResultOrder { Id = 7 }, TestContext.Current.CancellationToken);

        Assert.Single(await h.DrainDeadLettersAsync());
    }

    [Fact]
    public async Task PublishAsync_RouteFailure_IsDeadLettered()
    {
        var h = Build(b =>
        {
            b.Services.AddKeyedSingleton<IEndPoint>("Failing", new FakeEndPoint(usesNativeDeadLetter: false, failPosts: true));
            b.RegisterEndpoint("Failing");
            b.AddRoute<ResultOrder>(r => r.To("Failing"));
        });

        await h.Broker.PublishAsync(new ResultOrder { Id = 8 }, TestContext.Current.CancellationToken);

        Assert.Single(await h.DrainDeadLettersAsync());
    }

    [Fact]
    public async Task PublishAsync_DeadLetterEndpointFailure_Throws()
    {
        var h = Build(b =>
        {
            b.Services.AddKeyedSingleton<IEndPoint>("Failing", new FakeEndPoint(usesNativeDeadLetter: false, failPosts: true));
            b.RegisterEndpoint("Failing");
            b.AddRoute<ResultOrder>(r => r.To("Failing"));
            b.WithDeadLetterEndpoint("Failing");
        });

        await Assert.ThrowsAsync<IOException>(() => h.Broker.PublishAsync(new ResultOrder { Id = 9 }, TestContext.Current.CancellationToken));
    }

    // --- Defaults and helpers ---

    [Fact]
    public void InProcessEndpoints_DoNotDeadLetterNatively()
    {
        Assert.False(((IEndPointEventDriven)new MemoryQueueEndPoint("m")).UsesNativeDeadLetter);
    }

    [Fact]
    public void FailureText_CombinesReasonAndDescription()
    {
        Assert.Equal("Expired: too old", ((ProcessResult)new ProcessResult.DeadLetter(DeadLetterReasons.Expired, "too old")).FailureText);
        Assert.Equal("Expired", ((ProcessResult)new ProcessResult.DeadLetter(DeadLetterReasons.Expired)).FailureText);
        Assert.Equal("boom", ((ProcessResult)new ProcessResult.Retry(new InvalidOperationException("boom"))).FailureText);
        Assert.Null(((ProcessResult)ProcessResult.Completed.Instance).FailureText);
    }

    [Fact]
    public async Task MemoryEndpoint_LogsAndContinues_WhenResultIsNotCompleted()
    {
        var logger = new CapturingLogger<MemoryQueueEndPoint>();
        var ep = new MemoryQueueEndPoint("mem", logger: logger);
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await ep.StartListeningAsync((_, _) =>
        {
            if (Interlocked.Increment(ref calls) == 2) handled.TrySetResult();
            return Task.FromResult<ProcessResult>(calls == 1 ? new ProcessResult.Retry(new InvalidOperationException("nope")) : ProcessResult.Completed.Instance);
        }, cts.Token);

        await ep.EnqueueAsync("{}", TestContext.Current.CancellationToken);
        await ep.EnqueueAsync("{}", TestContext.Current.CancellationToken);
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Contains(logger.Entries, e => e.Level == Microsoft.Extensions.Logging.LogLevel.Error && e.Message.Contains("cannot be redelivered"));
        await cts.CancelAsync();
    }

    [Fact]
    public async Task MemoryEndpoint_KeepsListening_WhenTheHandlerThrowsItsOwnCancellation()
    {
        // Before the fix the handler's TaskCanceledException ended the listener loop silently.
        var logger = new CapturingLogger<MemoryQueueEndPoint>();
        var ep = new MemoryQueueEndPoint("mem", logger: logger);
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await ep.StartListeningAsync((_, _) =>
        {
            if (Interlocked.Increment(ref calls) == 1) throw new TaskCanceledException("timed out");
            handled.TrySetResult();
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, cts.Token);

        await ep.EnqueueAsync("{}", TestContext.Current.CancellationToken);
        await ep.EnqueueAsync("{}", TestContext.Current.CancellationToken);
        await handled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Contains(logger.Entries, e => e.Level == Microsoft.Extensions.Logging.LogLevel.Error && e.Message.Contains("Unhandled error dispatching"));
        await cts.CancelAsync();
    }
}
