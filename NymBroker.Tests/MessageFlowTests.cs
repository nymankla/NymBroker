using System.Text;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Consume;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;
using NymBroker.Core.Filter;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Serialize;
using NymBroker.Core.Transform;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace NymBroker.Tests;

public sealed class MessageFlowTests
{
    private sealed class OrderMessage
    {
        public int Id { get; set; }
    }

    private sealed class OrderConsumer(TaskCompletionSource<OrderMessage>? delivered = null) : IConsume<OrderMessage>
    {
        public List<OrderMessage> Received { get; } = [];
        public IMessageContext? LastContext { get; private set; }

        public Task ConsumeAsync(OrderMessage message, IMessageContext context, CancellationToken ct = default)
        {
            Received.Add(message);
            LastContext = context;
            delivered?.TrySetResult(message);
            return Task.CompletedTask;
        }
    }

    private sealed class CallbackFilter(Func<IMessageContext, IMessageContext?> filter) : IMessageFilter
    {
        public IMessageContext? Filter(IMessageContext context) => filter(context);
    }

    private static (NymBrokerImpl Broker, ServiceProvider Provider) CreateBroker(
        string consumerKey, IMessageConsumer consumer)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKeyedSingleton<IMessageConsumer>(consumerKey, consumer);
        services.AddSingleton<MessageSerializerJson>();
        services.AddSingleton<IAggregator, AggregatorImpl>();
        var provider = services.BuildServiceProvider();

        var broker = TestBroker.Create(provider);
        broker.RegisterConsumer(typeof(OrderMessage), consumerKey);

        return (broker, provider);
    }

    private static async Task<string> SerializeAsync<T>(MessageSerializerJson serializer, T message) where T : class
    {
        using var stream = serializer.Serialize(new MessageContext<T> { Message = message });
        using var reader = new StreamReader(stream);
        return await reader.ReadToEndAsync();
    }

    [Fact]
    public async Task ProcessAsync_ChainedFiltersRunInOrder_BeforeConsumerDispatch()
    {
        var consumer = new OrderConsumer();
        var (broker, provider) = CreateBroker(nameof(OrderConsumer), consumer);
        await using var _ = provider;
        var expectedCorrelationId = Guid.NewGuid();
        var secondFilterObserved = Guid.Empty;

        broker.AddFilter(new CallbackFilter(context =>
        {
            context.CorrelationId = expectedCorrelationId;
            return context;
        }));
        broker.AddFilter(new CallbackFilter(context =>
        {
            secondFilterObserved = context.CorrelationId;
            return context;
        }));

        await broker.ProcessAsync(
            await SerializeAsync(provider.GetRequiredService<MessageSerializerJson>(), new OrderMessage { Id = 7 }),
            "Source",
            TestContext.Current.CancellationToken);

        Assert.Equal(expectedCorrelationId, secondFilterObserved);
        Assert.Equal(expectedCorrelationId, consumer.LastContext?.CorrelationId);
        Assert.Equal(7, Assert.Single(consumer.Received).Id);
    }

    [Fact]
    public async Task ProcessAsync_FilterReturnsAnotherContextType_ReturnsRetryInsteadOfDroppingTheMessage()
    {
        // #139: a filter that returned its own IMessageContext got the message acknowledged (Completed) and lost.
        var consumer = new OrderConsumer();
        var (broker, provider) = CreateBroker(nameof(OrderConsumer), consumer);
        await using var _ = provider;
        broker.AddFilter(new CallbackFilter(_ => new MessageContext<OrderMessage> { Message = new OrderMessage { Id = 1 } }));

        var result = await broker.ProcessAsync(
            await SerializeAsync(provider.GetRequiredService<MessageSerializerJson>(), new OrderMessage { Id = 7 }),
            "Source",
            TestContext.Current.CancellationToken);

        Assert.IsType<ProcessResult.Retry>(result.Value);
        Assert.IsType<InvalidOperationException>(result.Exception);
        Assert.Empty(consumer.Received);
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    public async Task ProcessAsync_EmptyOrWhitespacePayload_DoesNotDispatch(string payload)
    {
        var consumer = new OrderConsumer();
        var (broker, provider) = CreateBroker(nameof(OrderConsumer), consumer);
        await using var _ = provider;

        await broker.ProcessAsync(payload, "Source", TestContext.Current.CancellationToken);

        Assert.Empty(consumer.Received);
    }

    [Fact]
    public async Task FileEndpoint_ExistingMessageIsProcessedAndArchivedByBroker()
    {
        var root = Path.Combine(Path.GetTempPath(), $"nymbroker-file-flow-{Guid.NewGuid():N}");
        var readPath = Path.Combine(root, "in");
        var postPath = Path.Combine(root, "out");
        Directory.CreateDirectory(readPath);
        var delivered = new TaskCompletionSource<OrderMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new OrderConsumer(delivered);
        var (broker, provider) = CreateBroker(nameof(OrderConsumer), consumer);
        await using var _ = provider;

        try
        {
            var serializer = provider.GetRequiredService<MessageSerializerJson>();
            var inputFile = Path.Combine(readPath, "order.json");
            await File.WriteAllTextAsync(
                inputFile,
                await SerializeAsync(serializer, new OrderMessage { Id = 42 }),
                TestContext.Current.CancellationToken);

            var endpoint = new FileEndPoint(
                "FileIn",
                new FileSettings { ReadPath = readPath, PostPath = postPath, IsAbsolutePath = true },
                NullLogger<FileEndPoint>.Instance);
            broker.AddEndpoint("FileIn", endpoint);

            await broker.StartAsync(TestContext.Current.CancellationToken);
            var message = await delivered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            await broker.StopAsync(TestContext.Current.CancellationToken);

            Assert.Equal(42, message.Id);
            Assert.False(File.Exists(inputFile));
            Assert.True(File.Exists(Path.ChangeExtension(inputFile, ".processed")));
        }
        finally
        {
            await broker.StopAsync(TestContext.Current.CancellationToken);
            Directory.Delete(root, recursive: true);
        }
    }

    /// <summary>Records the bytes it gets and drops the message.</summary>
    private sealed class CapturingTransformer : IInputTransformer
    {
        public TaskCompletionSource<byte[]> Input { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public RawMessageContext? Transform(ReadOnlySpan<byte> input, string? sourceEndpoint)
        {
            Input.TrySetResult(input.ToArray());
            return null;
        }
    }

    public static TheoryData<byte[]> FilesThatAreNotPlainUtf8 => new()
    {
        new byte[] { 0x41, 0xE5, 0xE4, 0xF6, 0x42 },   // Latin-1
        new byte[] { 0xEF, 0xBB, 0xBF, 0x7B, 0x7D }    // UTF-8 with a byte order mark
    };

    [Theory]
    [MemberData(nameof(FilesThatAreNotPlainUtf8))]
    public async Task FileEndpoint_PassesTheFilesBytesOnUnchanged(byte[] content)
    {
        var transformer = new CapturingTransformer();
        var (broker, provider) = CreateBroker(nameof(OrderConsumer), new OrderConsumer());
        await using var _ = provider;
        broker.AddInputTransformer(transformer, "FileIn");

        Assert.Equal(content, await ReceiveFileAsync(broker, content, transformer.Input.Task));
    }

    [Theory]
    [InlineData("utf-8")]
    [InlineData("utf-16")]
    [InlineData("utf-16BE")]
    public async Task FileEndpoint_EnvelopeWithAByteOrderMark_IsProcessed(string encodingName)
    {
        var delivered = new TaskCompletionSource<OrderMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var (broker, provider) = CreateBroker(nameof(OrderConsumer), new OrderConsumer(delivered));
        await using var _ = provider;
        var encoding = Encoding.GetEncoding(encodingName);
        var envelope = await SerializeAsync(provider.GetRequiredService<MessageSerializerJson>(), new OrderMessage { Id = 42 });

        var message = await ReceiveFileAsync(broker, [.. encoding.GetPreamble(), .. encoding.GetBytes(envelope)], delivered.Task);

        Assert.Equal(42, message.Id);
    }

    /// <summary>Drops a file for a File endpoint named <c>FileIn</c> and runs the broker until <paramref name="received"/>.</summary>
    private static async Task<T> ReceiveFileAsync<T>(NymBrokerImpl broker, byte[] content, Task<T> received)
    {
        var ct = TestContext.Current.CancellationToken;
        var root = Path.Combine(Path.GetTempPath(), $"nymbroker-file-bytes-{Guid.NewGuid():N}");
        var readPath = Path.Combine(root, "in");
        Directory.CreateDirectory(readPath);
        try
        {
            await File.WriteAllBytesAsync(Path.Combine(readPath, "input.json"), content, ct);
            broker.AddEndpoint("FileIn", new FileEndPoint("FileIn",
                new FileSettings { ReadPath = readPath, PostPath = Path.Combine(root, "out"), IsAbsolutePath = true }, NullLogger<FileEndPoint>.Instance));
            await broker.StartAsync(ct);
            return await received.WaitAsync(TimeSpan.FromSeconds(5), ct);
        }
        finally
        {
            await broker.StopAsync(ct);
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task FileEndpoint_EmptyFileCanBeProcessedAfterWriterCompletesIt()
    {
        var root = Path.Combine(Path.GetTempPath(), $"nymbroker-file-ready-{Guid.NewGuid():N}");
        var readPath = Path.Combine(root, "in");
        var postPath = Path.Combine(root, "out");
        Directory.CreateDirectory(readPath);

        try
        {
            var inputFile = Path.Combine(readPath, "order.json");
            await File.WriteAllTextAsync(inputFile, string.Empty, TestContext.Current.CancellationToken);
            var endpoint = new FileEndPoint(
                "FileIn",
                new FileSettings { ReadPath = readPath, PostPath = postPath, IsAbsolutePath = true },
                NullLogger<FileEndPoint>.Instance);

            var earlyReads = new List<string>();
            await foreach (var item in endpoint.ReadAsync(TestContext.Current.CancellationToken))
                earlyReads.Add(item);

            Assert.Empty(earlyReads);
            await File.WriteAllTextAsync(inputFile, """{"complete":true}""", TestContext.Current.CancellationToken);

            var completedReads = new List<string>();
            await foreach (var item in endpoint.ReadAsync(TestContext.Current.CancellationToken))
                completedReads.Add(item);

            Assert.Equal("""{"complete":true}""", Assert.Single(completedReads));
            Assert.True(File.Exists(Path.ChangeExtension(inputFile, ".processed")));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }
}
