using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace NymBroker.Endpoint.RabbitMq;

/// <summary>Which of the shared connections an endpoint uses.</summary>
internal enum RabbitMqConnectionRole
{
    Publish,
    Consume
}

/// <summary>
/// The connections the RabbitMQ endpoints open (#138). The builder registers one instance for the container, so its
/// endpoints share one publishing and one consuming connection per broker: RabbitMQ advises separate connections for
/// the two, because flow control that blocks a publishing connection would otherwise stall its consumers too, and each
/// endpoint's channels sit on them. An endpoint created directly gets an instance of its own with a single connection,
/// as before. The library's automatic recovery restores a lost connection with all its channels and consumers.
/// </summary>
/// <param name="clientName">The connection name the server shows: <c>(role) =&gt; name</c>.</param>
/// <param name="separateRoles">False: one connection serves both roles (an endpoint's own instance).</param>
internal sealed class RabbitMqConnections(ILogger logger, Func<RabbitMqConnectionRole, string> clientName, bool separateRoles) : IAsyncDisposable
{
    private readonly ConcurrentDictionary<string, IConnection> _connections = new();
    private readonly SemaphoreSlim _lock = new(1, 1);
    private bool _disposed;

    /// <summary>The builder's shared instance: one publishing and one consuming connection per broker.</summary>
    public static RabbitMqConnections Shared(ILogger logger)
        => new(logger, static role => role == RabbitMqConnectionRole.Publish ? "NymBroker publish" : "NymBroker consume", separateRoles: true);

    /// <summary>The open connection for <paramref name="settings"/> and <paramref name="role"/>, opening (or reopening) it if needed.</summary>
    public async Task<IConnection> GetAsync(RabbitMqSettings settings, RabbitMqConnectionRole role, CancellationToken ct)
    {
        role = separateRoles ? role : RabbitMqConnectionRole.Publish;
        var key = Key(settings, role);
        if (_connections.TryGetValue(key, out var open) && open.IsOpen)
            return open;

        await _lock.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_connections.TryGetValue(key, out var existing))
            {
                if (existing.IsOpen) return existing;
                await DisposeQuietlyAsync(existing);
            }

            var name = clientName(role);
            var connection = await CreateConnectionFactory(settings, name).CreateConnectionAsync(ct);
            _connections[key] = connection;
            logger.LogInformation("RabbitMQ connection '{Connection}' opened to {Host}:{Port}{Tls}", name, settings.HostName, settings.Port,
                settings.UseTls ? " (TLS)" : "");
            return connection;
        }
        finally
        {
            _lock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _lock.WaitAsync();
        try
        {
            if (_disposed) return;
            _disposed = true;
            foreach (var connection in _connections.Values)
                await DisposeQuietlyAsync(connection);
            _connections.Clear();
        }
        finally
        {
            _lock.Release();
        }
    }

    private async ValueTask DisposeQuietlyAsync(IConnection connection)
    {
        try
        {
            await connection.DisposeAsync();
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Closing RabbitMQ connection '{Connection}' failed", connection.ClientProvidedName);
        }
    }

    internal static ConnectionFactory CreateConnectionFactory(RabbitMqSettings settings, string? connectionName = null) => new()
    {
        ClientProvidedName = connectionName,
        HostName = settings.HostName,
        Port = settings.Port,
        UserName = settings.User,
        Password = settings.Password,
        VirtualHost = settings.VirtualHost,
        // AcceptablePolicyErrors stays None: an untrusted, expired or mismatched server certificate fails the connection.
        Ssl = new SslOption
        {
            Enabled = settings.UseTls,
            ServerName = settings.TlsServerName ?? settings.HostName,
            CertPath = settings.ClientCertificatePath ?? string.Empty,
            CertPassphrase = settings.ClientCertificatePassword ?? string.Empty
        }
    };

    /// <summary>Everything that makes two connections different; the password only as a hash.</summary>
    internal static string Key(RabbitMqSettings s, RabbitMqConnectionRole role)
    {
        var secrets = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes($"{s.Password}\0{s.ClientCertificatePassword}")));
        return string.Join('|', role, s.HostName, s.Port, s.VirtualHost, s.User, secrets, s.UseTls, s.TlsServerName, s.ClientCertificatePath);
    }
}
