using System.Data.Common;
using NymBroker.Core.Endpoint;

namespace NymBroker.Shared;

/// <summary>
/// Opens the connections of a queue-table endpoint and creates its table on the first one, for the four SQL endpoints:
/// each has a <c>…QueueSchema</c> derived from this with only what its database needs, so they open, create and fail alike.
/// </summary>
internal abstract class QueueTableSchema<TConnection>(bool autoCreateTable) where TConnection : DbConnection
{
    private readonly AsyncOnce _created = new();

    /// <summary>
    /// Opens <paramref name="connection"/> with the endpoint's table in place (unless <c>AutoCreateTable</c> is off), and
    /// disposes it if any of that fails. A failed creation is tried again with the next connection.
    /// </summary>
    public async Task<TConnection> OpenAsync(TConnection connection, CancellationToken ct)
    {
        try
        {
            await connection.OpenAsync(ct);
            await ConfigureAsync(connection, ct);
            if (autoCreateTable)
                await EnsureCreatedAsync(connection, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>Settings that belong to a connection, applied to each one before the table is created. Default: none.</summary>
    protected virtual Task ConfigureAsync(TConnection connection, CancellationToken ct) => Task.CompletedTask;

    /// <summary>Creates the table once for this endpoint; most connections find it done and pay nothing.</summary>
    protected virtual Task EnsureCreatedAsync(TConnection connection, CancellationToken ct)
        => _created.RunAsync((Schema: this, Connection: connection), static (s, ct) => s.Schema.CreateAsync(s.Connection, ct), ct);

    /// <summary>Creates the tables and indexes, or brings older ones up to date. Other instances may be doing the same.</summary>
    protected abstract Task CreateAsync(TConnection connection, CancellationToken ct);
}
