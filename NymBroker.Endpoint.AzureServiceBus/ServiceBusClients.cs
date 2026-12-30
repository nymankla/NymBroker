using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Azure.Messaging.ServiceBus;

namespace NymBroker.Endpoint.AzureServiceBus;

/// <summary>
/// One <see cref="ServiceBusClient"/> per namespace, shared by the Service Bus endpoints the builder registers (#138). A
/// client holds one AMQP connection and is meant to be a singleton; each endpoint creates its own senders, processors
/// and receivers on it. Clients are keyed by connection string (as a hash), or by namespace and credential instance.
/// The container owns this instance and disposes the clients; an endpoint created directly has an instance of its own.
/// </summary>
/// <param name="create">For the tests; null: a real client.</param>
internal sealed class ServiceBusClients(Func<AzureServiceBusSettings, ServiceBusClient>? create = null) : IAsyncDisposable
{
    private readonly Func<AzureServiceBusSettings, ServiceBusClient> _create = create ?? Create;
    private readonly ConcurrentDictionary<object, Lazy<ServiceBusClient>> _clients = new();
    private readonly Lock _lock = new();
    private bool _disposed;

    /// <summary>
    /// The client for <paramref name="settings"/>'s namespace. Throws once disposed: a client created then would have no
    /// owner and keep its connection open until the process exits (#217). Creating a client doesn't connect, so it is
    /// done under the lock, which makes the check and the creation one step for <see cref="DisposeAsync"/>.
    /// </summary>
    public ServiceBusClient Get(AzureServiceBusSettings settings)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _clients.GetOrAdd(Key(settings),
                (_, s) => new Lazy<ServiceBusClient>(() => _create(s), LazyThreadSafetyMode.ExecutionAndPublication), settings).Value;
        }
    }

    public async ValueTask DisposeAsync()
    {
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
        }
        foreach (var client in _clients.Values.Where(static c => c.IsValueCreated))
            await client.Value.DisposeAsync();
        _clients.Clear();
    }

    private static ServiceBusClient Create(AzureServiceBusSettings settings)
        => settings.ConnectionString is not null
            ? new ServiceBusClient(settings.ConnectionString)
            : new ServiceBusClient(settings.FullyQualifiedNamespace, settings.Credential);

    /// <summary>The connection string only as a hash; a credential compares by instance, so only the same object shares.</summary>
    internal static object Key(AzureServiceBusSettings settings)
        => settings.ConnectionString is { } connectionString
            ? "cs:" + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(connectionString)))
            : ("ns", settings.FullyQualifiedNamespace?.ToUpperInvariant(), settings.Credential);
}
