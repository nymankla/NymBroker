using System.Diagnostics.CodeAnalysis;
using NymBroker.Core.Consume;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using Microsoft.Extensions.DependencyInjection;

namespace NymBroker.Core.Factory;

/// <summary>
/// The registered consumers and their rules: one consumer per message type, one class per class name, and one set of
/// options per consumer. Every check runs before anything is registered, so a call that throws leaves nothing behind.
/// </summary>
internal sealed class ConsumerRegistrations(IServiceCollection services)
{
    private readonly List<ConsumerRegistration> _all = [];

    /// <summary>One entry per consumer and message type.</summary>
    public IReadOnlyList<ConsumerRegistration> All => _all;

    /// <summary>Registers a consumer for every <c>IConsume&lt;T&gt;</c> it implements, found through reflection.</summary>
    public void AddDiscovered<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.Interfaces)] TConsumer>(ConsumerOptions options)
        where TConsumer : class, IMessageConsumer
    {
        var messageTypes = typeof(TConsumer).GetInterfaces()
            .Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IConsume<>))
            .Select(i => i.GetGenericArguments()[0])
            .Distinct()
            .ToList();

        if (messageTypes.Count == 0)
            throw new InvalidOperationException($"{typeof(TConsumer).Name} must implement IConsume<T>.");

        // Registering the same consumer twice is harmless, unless the options disagree.
        if (IsRegistered(typeof(TConsumer), options)) return;

        EnsureUniqueName(typeof(TConsumer));
        foreach (var messageType in messageTypes)
            EnsureNoConsumerFor(messageType, typeof(TConsumer));

        foreach (var messageType in messageTypes)
            _all.Add(new ConsumerRegistration(typeof(TConsumer), messageType, options.ToSettings(), Dispatcher: null));

        services.AddKeyedTransient<IMessageConsumer, TConsumer>(typeof(TConsumer).Name);
    }

    /// <summary>Registers a consumer for one message type, called without reflection.</summary>
    public void AddTyped<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TConsumer, TMessage>(ConsumerOptions options)
        where TConsumer : class, IMessageConsumer, IConsume<TMessage>
        where TMessage : class
    {
        // A typed consumer is registered once per message type it handles; the first call also adds the keyed service.
        var known = IsRegistered(typeof(TConsumer), options);
        if (known)
        {
            if (_all.Any(c => c.ConsumerType == typeof(TConsumer) && c.Dispatcher is null))
                throw new InvalidOperationException($"Consumer '{typeof(TConsumer).Name}' was registered through reflection-based discovery; use either registration style, not both.");
            if (_all.Any(c => c.ConsumerType == typeof(TConsumer) && c.MessageType == typeof(TMessage))) return;
        }
        else
            EnsureUniqueName(typeof(TConsumer));

        EnsureNoConsumerFor(typeof(TMessage), typeof(TConsumer));
        _all.Add(new ConsumerRegistration(typeof(TConsumer), typeof(TMessage), options.ToSettings(), DispatchTyped<TMessage>));
        if (!known) services.AddKeyedTransient<IMessageConsumer, TConsumer>(typeof(TConsumer).Name);
    }

    private static Task DispatchTyped<TMessage>(IMessageConsumer consumer, object message, IMessageContext context, CancellationToken ct)
        where TMessage : class
        => ((IConsume<TMessage>)consumer).ConsumeAsync((TMessage)message, context, ct);

    /// <summary>True when the consumer is registered already; throws when it was registered with other options.</summary>
    private bool IsRegistered(Type consumerType, ConsumerOptions options)
    {
        var registered = _all.FirstOrDefault(c => c.ConsumerType == consumerType);
        if (registered is null) return false;
        if (!registered.Settings.SameAs(options.ToSettings()))
            throw new InvalidOperationException(
                $"Consumer '{consumerType.Name}' is already registered with other options ({registered.Settings}); " +
                "register it once, with the options it should have.");
        return true;
    }

    /// <summary>Consumers are keyed services by class name, so two different classes with the same name would collide.</summary>
    private void EnsureUniqueName(Type consumerType)
    {
        var sameName = _all.FirstOrDefault(c => c.ConsumerType.Name == consumerType.Name);
        if (sameName is not null)
            throw new InvalidOperationException(
                $"Consumers '{sameName.ConsumerType.FullName}' and '{consumerType.FullName}' have the same class name; " +
                "consumers are registered by class name, so give one of them a different name.");
    }

    /// <summary>A message type has exactly one consumer: a second one would silently replace the first.</summary>
    private void EnsureNoConsumerFor(Type messageType, Type consumerType)
    {
        var existing = _all.FirstOrDefault(c => c.MessageType == messageType);
        if (existing is not null)
            throw ConsumerDispatcher.DuplicateConsumer(messageType, existing.ConsumerType.Name, consumerType.Name);
    }
}

/// <summary>One message type of a registered consumer.</summary>
/// <param name="Dispatcher">Calls the consumer without reflection; null for one registered through discovery of its <c>IConsume&lt;T&gt;</c> interfaces.</param>
internal sealed record ConsumerRegistration(Type ConsumerType, Type MessageType, ConsumerSettings Settings,
    Func<IMessageConsumer, object, IMessageContext, CancellationToken, Task>? Dispatcher);
