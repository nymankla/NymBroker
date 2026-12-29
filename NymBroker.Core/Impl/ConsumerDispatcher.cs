using System.Collections.Concurrent;
using System.Diagnostics;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using NymBroker.Core.Consume;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Message;
using Microsoft.Extensions.DependencyInjection;

namespace NymBroker.Core.Impl;

internal sealed class ConsumerDispatcher(IServiceScopeFactory scopeFactory)
{
    // Read for every consumed message.
    private ImmutableDictionary<Type, RegisteredConsumer> _consumers = ImmutableDictionary<Type, RegisteredConsumer>.Empty;

    private static readonly ConcurrentDictionary<Type, ConsumerCall> CallCache = new();

    /// <summary>The consumer of each message type that has one.</summary>
    public IEnumerable<RegisteredConsumer> Registrations => _consumers.Values;

    /// <summary>
    /// Registers the consumer of a message type. Registering the same one (by service key) again is a no-op; a different
    /// one for a type that already has a consumer throws, instead of silently replacing it.
    /// </summary>
    public void Register(RegisteredConsumer consumer)
        => ImmutableInterlocked.Update(ref _consumers, WithConsumer, consumer);

    private static ImmutableDictionary<Type, RegisteredConsumer> WithConsumer(ImmutableDictionary<Type, RegisteredConsumer> consumers, RegisteredConsumer consumer)
    {
        if (!consumers.TryGetValue(consumer.MessageType, out var existing)) return consumers.Add(consumer.MessageType, consumer);
        if (existing.ServiceKey == consumer.ServiceKey) return consumers;
        throw DuplicateConsumer(consumer.MessageType, existing.ServiceKey, consumer.ServiceKey);
    }

    internal static InvalidOperationException DuplicateConsumer(Type messageType, string existingConsumer, string newConsumer)
        => new($"Message type '{MessageTypeName.Get(messageType)}' already has consumer '{existingConsumer}', so '{newConsumer}' " +
               "cannot also consume it — each message type has exactly one consumer. " +
               "To handle a message in several places, use a topic with ISubscribe<T> subscribers (AddTopic<T>(...).SubscribeWith<...>()).");

    /// <summary>The consumer registered for exactly <paramref name="messageType"/>, or null.</summary>
    public RegisteredConsumer? Find(Type messageType) => _consumers.GetValueOrDefault(messageType);

    public async Task DispatchAsync(RegisteredConsumer registration, object message, IMessageContext context, CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var consumer = scope.ServiceProvider.GetRequiredKeyedService<IMessageConsumer>(registration.ServiceKey);
        var call = registration.Call ?? ReflectionCall(registration.MessageType);
        var tags = ConsumedTags(registration, context);
        try
        {
            await call(consumer, message, context, ct);
            tags.Add("outcome", "success");
            NymBrokerDiagnostics.MessagesConsumed.Add(1, tags);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch
        {
            tags.Add("outcome", "failure");
            NymBrokerDiagnostics.MessagesConsumed.Add(1, tags);
            throw;
        }
    }

    private static TagList ConsumedTags(RegisteredConsumer registration, IMessageContext context) => new()
    {
        { "source", context.Address?.From ?? "unknown" },
        { "message_type", MessageTypeName.Get(registration.MessageType) },
        { "consumer", registration.ServiceKey },
        { "kind", "consumer" }
    };

    /// <summary>The compiled call of a consumer registered through reflection-based discovery (not under Native AOT).</summary>
    private static ConsumerCall ReflectionCall(Type messageType)
    {
        if (!RuntimeFeature.IsDynamicCodeSupported)
            throw new InvalidOperationException("Native AOT requires AddConsumer<TConsumer, TMessage>() for consumer dispatch.");
        return CallCache.GetOrAdd(messageType, BuildCall);
    }

    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "This reflection fallback is used only when dynamic code is supported; Native AOT dispatch uses registered delegates.")]
    private static ConsumerCall BuildCall(Type messageType)
        => DispatchDelegate.Compile<IMessageConsumer>(typeof(IConsume<>).MakeGenericType(messageType), nameof(IConsume<object>.ConsumeAsync));
}
