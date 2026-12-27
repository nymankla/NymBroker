using System.Diagnostics.CodeAnalysis;
using NymBroker.Core.Consume;
using Microsoft.Extensions.DependencyInjection;

namespace NymBroker.Core.Factory;

/// <summary>Registers topic subscribers as keyed services by class name, so every name must belong to one class.</summary>
internal sealed class SubscriberRegistrations(IServiceCollection services)
{
    private readonly Dictionary<string, Type> _byName = [];

    /// <summary>Registers a subscriber; the same class may be added again, e.g. for another topic.</summary>
    /// <exception cref="InvalidOperationException">Another class with the same name is registered: it would be replaced without an error (#287).</exception>
    public void Add<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TSubscriber>() where TSubscriber : class, IMessageSubscriber
    {
        var type = typeof(TSubscriber);
        if (!_byName.TryAdd(type.Name, type) && _byName[type.Name] != type)
            throw new InvalidOperationException(
                $"Subscribers '{_byName[type.Name].FullName}' and '{type.FullName}' have the same class name; " +
                "subscribers are registered by class name, so give one of them a different name.");

        services.AddKeyedTransient<IMessageSubscriber, TSubscriber>(type.Name);
    }
}
