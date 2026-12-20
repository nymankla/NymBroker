using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using NymBroker.Core.Consume;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.PubSub;

public sealed class SubscriberDispatcher(IServiceScopeFactory scopeFactory, ILogger<SubscriberDispatcher> logger)
{
    // Keyed by subscriber and message type: one class may implement ISubscribe<T> for several topics' types (#183).
    // Static, because an entry depends on nothing but its key: every broker in the process would add the same one.
    private static readonly ConcurrentDictionary<(Type Subscriber, Type Message), Func<IMessageSubscriber, object, IMessageContext, CancellationToken, Task>> DispatchCache = new();

    /// <summary>
    /// Adds the compile-time call of <typeparamref name="TSubscriber"/>'s <c>ISubscribe&lt;T&gt;</c>, so a topic built with
    /// <c>SubscribeWith</c> needs no reflection to reach its subscriber and works under Native AOT.
    /// </summary>
    internal static void Register<TSubscriber, T>() where TSubscriber : class, ISubscribe<T> where T : class
        => DispatchCache.TryAdd((typeof(TSubscriber), typeof(T)),
            static (subscriber, message, context, ct) => ((ISubscribe<T>)subscriber).ReceiveAsync((T)message, context, ct));

    /// <summary>
    /// Delivers <paramref name="message"/> to each subscriber through its <c>ISubscribe&lt;T&gt;</c> for the message's
    /// runtime type, or the one interface whose <c>T</c> the message is assignable to.
    /// </summary>
    public Task DispatchAsync(
        IReadOnlyList<(Type SubscriberType, string ServiceKey)> subscribers,
        object message,
        IMessageContext context,
        CancellationToken ct)
        => DispatchAsync(subscribers, message.GetType(), message, context, ct);

    /// <summary>The broker's overload: <paramref name="messageType"/> is the topic's message type, which picks the subscriber's interface.</summary>
    internal async Task DispatchAsync(
        IReadOnlyList<(Type SubscriberType, string ServiceKey)> subscribers,
        Type messageType,
        object message,
        IMessageContext context,
        CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var delivery = new Delivery(messageType, message, context);
        List<Exception>? failures = null;
        foreach (var subscriber in subscribers)
        {
            if (await InvokeAsync(scope.ServiceProvider, subscriber, delivery, ct) is { } failure)
                (failures ??= []).Add(failure);
        }

        if (failures != null)
            throw new AggregateException("One or more topic subscribers failed.", failures);
    }

    /// <summary>The message given to every subscriber of one delivery, and the topic's message type that picks their interface.</summary>
    private readonly record struct Delivery(Type MessageType, object Message, IMessageContext Context);

    /// <summary>Runs one subscriber; returns its exception (logged), or null. Only the caller's cancellation is rethrown.</summary>
    private async Task<Exception?> InvokeAsync(IServiceProvider services, (Type SubscriberType, string ServiceKey) registration,
        Delivery delivery, CancellationToken ct)
    {
        var (subscriberType, serviceKey) = registration;
        var (messageType, message, context) = delivery;
        var invoked = false;
        try
        {
            var subscriber = services.GetRequiredKeyedService<IMessageSubscriber>(serviceKey);
            var dispatch = DispatchCache.GetOrAdd((subscriberType, messageType), ReflectionDispatcher);
            invoked = true;
            await dispatch(subscriber, message, context, ct);
            RecordConsumed(context, message, serviceKey, "success");
            return null;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            if (invoked)
                RecordConsumed(context, message, serviceKey, "failure");
            logger.LogError(ex, "Subscriber {Subscriber} failed processing message type {MessageType}",
                subscriberType.Name, message.GetType().Name);
            return ex;
        }
    }

    private static void RecordConsumed(IMessageContext context, object message, string serviceKey, string outcome)
    {
        var tags = new TagList
        {
            { "source", context.Address?.From ?? "unknown" },
            { "message_type", MessageTypeName.Get(message.GetType()) },
            { "consumer", serviceKey },
            { "kind", "subscriber" },
            { "outcome", outcome }
        };
        NymBrokerDiagnostics.MessagesConsumed.Add(1, tags);
    }

    /// <summary>The compiled call for a subscriber that no <c>SubscribeWith</c> registered for this message type (not under Native AOT).</summary>
    private static Func<IMessageSubscriber, object, IMessageContext, CancellationToken, Task> ReflectionDispatcher((Type Subscriber, Type Message) key)
        => RuntimeFeature.IsDynamicCodeSupported
            ? BuildDispatcher(key)
            : throw new InvalidOperationException(
                $"Native AOT requires AddTopic<{key.Message.Name}>(...).SubscribeWith<{key.Subscriber.Name}>() for topic subscriber dispatch.");

    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "This reflection fallback is used only when dynamic code is supported; Native AOT dispatch uses the delegates SubscribeWith registers.")]
    [UnconditionalSuppressMessage("Trimming", "IL2072", Justification = "The ISubscribe<T> interface found on the subscriber keeps ReceiveAsync: the subscriber implements it. Only reached when dynamic code is supported.")]
    private static Func<IMessageSubscriber, object, IMessageContext, CancellationToken, Task> BuildDispatcher((Type Subscriber, Type Message) key)
        => DispatchDelegate.Compile<IMessageSubscriber>(SubscribeInterface(key.Subscriber, key.Message), nameof(ISubscribe<object>.ReceiveAsync));

    /// <summary>
    /// The subscriber's <c>ISubscribe&lt;messageType&gt;</c>; otherwise its only <c>ISubscribe&lt;T&gt;</c> whose
    /// <c>T</c> the message type is assignable to. None, or several, throws.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "Reads the subscriber's interfaces; only reached when dynamic code is supported (Native AOT dispatch uses the delegates SubscribeWith registers).")]
    internal static Type SubscribeInterface(Type subscriberType, Type messageType)
    {
        var candidates = subscriberType.GetInterfaces()
            .Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(ISubscribe<>))
            .ToList();
        if (candidates.Find(i => i.GenericTypeArguments[0] == messageType) is { } exact)
            return exact;

        var assignable = candidates.FindAll(i => i.GenericTypeArguments[0].IsAssignableFrom(messageType));
        return assignable.Count switch
        {
            1 => assignable[0],
            0 => throw new InvalidOperationException(
                $"Subscriber {subscriberType.FullName} does not implement ISubscribe<T> for message type {messageType.FullName}."),
            _ => throw new InvalidOperationException(
                $"Subscriber {subscriberType.FullName} implements ISubscribe<T> for several types that {messageType.FullName} is assignable to: " +
                string.Join(", ", assignable.Select(i => i.GenericTypeArguments[0].Name)) + ".")
        };
    }
}
