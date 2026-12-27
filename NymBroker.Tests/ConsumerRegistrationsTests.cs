using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core.Factory;
using NymBroker.Core.Message;

namespace NymBroker.Tests;

/// <summary>The rules for consumers without a builder or broker (#284). <see cref="DuplicateConsumerTests"/> checks them through <c>AddConsumer</c>.</summary>
public sealed class ConsumerRegistrationsTests
{
    private readonly ServiceCollection _services = [];
    private readonly ConsumerRegistrations _consumers;

    public ConsumerRegistrationsTests() => _consumers = new ConsumerRegistrations(_services);

    private sealed class Order;
    private sealed class Invoice;

    private sealed class Both : IConsume<Order>, IConsume<Invoice>
    {
        public Task ConsumeAsync(Order message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
        public Task ConsumeAsync(Invoice message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
    }

    private sealed class OnlyInvoice : IConsume<Invoice>
    {
        public Task ConsumeAsync(Invoice message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
    }

    private static class Other
    {
        public sealed class OnlyInvoice : IConsume<Order>
        {
            public Task ConsumeAsync(Order message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
        }
    }

    private void AssertUnchangedBy(Action register, string expectedMessage)
    {
        var (entries, services) = (_consumers.All.Count, _services.Count);
        Assert.Contains(expectedMessage, Assert.Throws<InvalidOperationException>(register).Message);
        Assert.Equal((entries, services), (_consumers.All.Count, _services.Count));
    }

    [Fact]
    public void Discovered_AddsEveryMessageType_AndOneService()
    {
        _consumers.AddDiscovered<Both>(new ConsumerOptions { RetryOnFailure = false });

        Assert.Equal([typeof(Order), typeof(Invoice)], _consumers.All.Select(c => c.MessageType));
        Assert.All(_consumers.All, c => Assert.True(c is { Dispatcher: null, Settings.RetryOnFailure: false }));
        Assert.Equal(nameof(Both), Assert.Single(_services).ServiceKey);
    }

    [Fact]
    public void Typed_AddsOneMessageTypePerCall_AndOneService()
    {
        _consumers.AddTyped<Both, Order>(new ConsumerOptions());
        _consumers.AddTyped<Both, Invoice>(new ConsumerOptions());
        _consumers.AddTyped<Both, Invoice>(new ConsumerOptions());   // again: no change

        Assert.Equal([typeof(Order), typeof(Invoice)], _consumers.All.Select(c => c.MessageType));
        Assert.All(_consumers.All, c => Assert.NotNull(c.Dispatcher));
        Assert.Single(_services);
    }

    [Fact]
    public void SameConsumer_WithOtherOptions_Throws()
    {
        _consumers.AddDiscovered<Both>(new ConsumerOptions());
        _consumers.AddDiscovered<Both>(new ConsumerOptions());   // the same options: no change

        AssertUnchangedBy(() => _consumers.AddDiscovered<Both>(new ConsumerOptions { ConcurrencyLimit = 1 }), "already registered with other options");
    }

    [Fact]
    public void MixingTheTwoStyles_Throws()
    {
        _consumers.AddDiscovered<Both>(new ConsumerOptions());

        AssertUnchangedBy(() => _consumers.AddTyped<Both, Order>(new ConsumerOptions()), "use either registration style, not both");
    }

    [Fact]
    public void SecondConsumerForAMessageType_Throws()
    {
        _consumers.AddTyped<OnlyInvoice, Invoice>(new ConsumerOptions());

        // Both also consumes Order, which is free: nothing of it may be registered.
        AssertUnchangedBy(() => _consumers.AddDiscovered<Both>(new ConsumerOptions()), "already has consumer 'OnlyInvoice', so 'Both'");
        AssertUnchangedBy(() => _consumers.AddTyped<Both, Invoice>(new ConsumerOptions()), "already has consumer 'OnlyInvoice', so 'Both'");
    }

    [Fact]
    public void AnotherClassWithTheSameName_Throws()
    {
        _consumers.AddTyped<OnlyInvoice, Invoice>(new ConsumerOptions());

        AssertUnchangedBy(() => _consumers.AddDiscovered<Other.OnlyInvoice>(new ConsumerOptions()), "same class name");
        AssertUnchangedBy(() => _consumers.AddTyped<Other.OnlyInvoice, Order>(new ConsumerOptions()), "same class name");
    }

    [Fact]
    public void AddConsumer_WithoutOptions_NamesTheParameter()
    {
        var builder = new ServiceCollection().AddNymBroker();
        Assert.Equal("configure", Assert.Throws<ArgumentNullException>(() => builder.AddConsumer<OnlyInvoice>(null!)).ParamName);
        Assert.Equal("configure", Assert.Throws<ArgumentNullException>(() => builder.AddConsumer<OnlyInvoice, Invoice>(null!)).ParamName);
    }
}
