using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using NymBroker.Core.Outbox;

namespace NymBroker.Core.Factory;

public sealed partial class NymBrokerBuilder
{
    /// <summary>
    /// Adds a transactional outbox backed by the store <paramref name="factory"/> creates (what the <c>NymBroker.Outbox.*</c>
    /// packages call): registers <see cref="IOutbox"/>, and a hosted dispatcher that sends committed rows, started after
    /// the broker. One outbox per broker; the last registration wins.
    /// </summary>
    /// <exception cref="ArgumentException">An option set by <paramref name="configure"/> is out of range.</exception>
    public NymBrokerBuilder AddOutboxStore<TStore>(Func<IServiceProvider, TStore> factory, Action<OutboxOptions>? configure = null)
        where TStore : class, IOutboxStore
    {
        ArgumentNullException.ThrowIfNull(factory);
        var options = new OutboxOptions();
        configure?.Invoke(options);
        options.Validate();

        BrokerServices.Replace(_services, factory);
        BrokerServices.Replace<IOutboxStore>(_services, sp => sp.GetRequiredService<TStore>());
        BrokerServices.Replace(_services, _ => options);
        _services.TryAddSingleton<IOutbox, Outbox.Outbox>();
        _registrations.Outbox = true;
        return this;
    }
}
