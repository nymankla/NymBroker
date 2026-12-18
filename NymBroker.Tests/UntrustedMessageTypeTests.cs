using System.Text;
using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;

namespace NymBroker.Tests;

/// <summary>
/// The <c>messageType</c> of a received envelope comes from the transport. It may only select a type the application
/// registered, and the payload is turned into an object only for a consumer that takes it (GHSA-766x-968x-vxgc).
/// Each test uses its own message type, because the constructor counters are static.
/// </summary>
public sealed class UntrustedMessageTypeTests
{
    private const string In = "In";

    /// <summary>A type with a side effect in its constructor, as a sender would look for.</summary>
    public sealed class UnregisteredGadget
    {
        public static int Constructed;
        public UnregisteredGadget() => Interlocked.Increment(ref Constructed);
        public string? Value { get; set; }
    }

    public sealed class RoutedOnlyMessage
    {
        public static int Constructed;
        public RoutedOnlyMessage() => Interlocked.Increment(ref Constructed);
        public string? Value { get; set; }
    }

    public sealed class ConsumedMessage
    {
        public static int Constructed;
        public ConsumedMessage() => Interlocked.Increment(ref Constructed);
        public string? Value { get; set; }
    }

    public sealed class ConsumedMessageConsumer : IConsume<ConsumedMessage>
    {
        public static int Received;

        public Task ConsumeAsync(ConsumedMessage message, IMessageContext context, CancellationToken ct)
        {
            Interlocked.Increment(ref Received);
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task AnUnregisteredClrTypeName_IsNotLoaded_NorDeserialized_NorRegistered()
    {
        await using var sp = Build(_ => { });
        var broker = sp.GetRequiredService<NymBrokerImpl>();

        var result = await broker.ProcessAsync(Envelope(typeof(UnregisteredGadget).AssemblyQualifiedName!), In, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        Assert.Equal(0, Volatile.Read(ref UnregisteredGadget.Constructed));
        Assert.Null(sp.GetRequiredService<MessageTypeRegistry>().Resolve(typeof(UnregisteredGadget).FullName));
    }

    [Fact]
    public async Task ARegisteredTypeWithoutAConsumer_IsNotDeserialized()
    {
        // Registered by a route that does not match: the broker falls through to consumer dispatch, which has no consumer.
        await using var sp = Build(b => b.AddMemoryEndPoint("Out").AddRoute<RoutedOnlyMessage>(r => r.To("Out").When(_ => false)));
        var broker = sp.GetRequiredService<NymBrokerImpl>();

        var result = await broker.ProcessAsync(Envelope(MessageTypeName.Get(typeof(RoutedOnlyMessage))), In, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        Assert.Equal(0, Volatile.Read(ref RoutedOnlyMessage.Constructed));
    }

    [Fact]
    public async Task ARegisteredTypeWithAConsumer_IsStillDelivered()
    {
        await using var sp = Build(b => b.AddConsumer<ConsumedMessageConsumer>());
        var broker = sp.GetRequiredService<NymBrokerImpl>();

        var result = await broker.ProcessAsync(Envelope(MessageTypeName.Get(typeof(ConsumedMessage))), In, TestContext.Current.CancellationToken);

        Assert.Equal(ProcessResult.Completed.Instance, result);
        Assert.Equal(1, Volatile.Read(ref ConsumedMessageConsumer.Received));
    }

    private static ServiceProvider Build(Action<NymBrokerBuilder> configure)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var builder = services.AddNymBroker().AddMemoryEndPoint(In);
        configure(builder);
        builder.Build();
        return services.BuildServiceProvider();
    }

    private static byte[] Envelope(string messageType)
        => Encoding.UTF8.GetBytes(
            $$$"""{"id":"{{{Guid.NewGuid()}}}","correlationId":"{{{Guid.NewGuid()}}}","messageType":"{{{messageType}}}","created":"2026-01-01T00:00:00Z","message":{"value":"x"}}""");
}
