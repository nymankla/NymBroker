using System.Data;
using System.Data.Common;
using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Idempotency;
using NymBroker.Shared;

namespace NymBroker.Idempotency.Sqlite;

/// <summary>
/// Durable <see cref="IIdempotencyStore"/> in SQLite: restart-safe deduplication on one host.
/// One persistent connection, serialized (<see cref="SqliteStoreConnection"/>), which also creates the table when it opens.
/// The operations are the shared <c>IdempotencyStoreCore</c>; this class adds the SQL, the id type (text) and the claim.
/// </summary>
public sealed class SqliteIdempotencyStore : IExpiringIdempotencyStore, ITransactionalIdempotencyStore, IAsyncDisposable
{
    private readonly SqliteStoreConnection _db;
    private readonly IdempotencyStoreCore<SqliteConnection> _core;

    public SqliteIdempotencyStore(SqliteIdempotencySettings settings, ILogger<SqliteIdempotencyStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _db = new SqliteStoreConnection(new SqliteStoreFile(settings.ConnectionString, settings.UseWal), settings.AutoCreateTable ? SqliteIdempotencySql.CreateSchema(settings.TableName) : null,
            logger, $"Idempotency table {settings.TableName}");
        var sql = new IdempotencyStatements(
            SqliteIdempotencySql.Complete(settings.TableName),
            SqliteIdempotencySql.Release(settings.TableName),
            SqliteIdempotencySql.DeleteExpired(settings.TableName));
        _core = new IdempotencyStoreCore<SqliteConnection>(
            new Dialect(sql, SqliteIdempotencySql.Claim(settings.TableName), SqliteIdempotencySql.ExistingStatus(settings.TableName)),
            new ExpiringStoreTimes(settings.LeaseSeconds, settings.TtlSeconds, settings.CleanupBatchSize), OpenAsync,
            static _ => Task.CompletedTask);   // the connection creates the table when it opens
    }

    public ValueTask<IdempotencyClaimResult> TryClaimAsync(Guid messageId, CancellationToken ct = default) => _core.TryClaimAsync(messageId, ct);

    public ValueTask CompleteAsync(Guid messageId, CancellationToken ct = default) => _core.CompleteAsync(messageId, ct);

    /// <summary>
    /// Marks the message handled in the caller's <see cref="SqliteTransaction"/>, on a table in the same database file
    /// (<see cref="IInbox"/>). The table already exists: the broker claimed the message on the store's own connection.
    /// </summary>
    public Task CompleteInTransactionAsync(Guid messageId, DbTransaction transaction, CancellationToken ct = default)
        => _core.CompleteInTransactionAsync(messageId, transaction, ct);

    public ValueTask ReleaseAsync(Guid messageId, CancellationToken ct = default) => _core.ReleaseAsync(messageId, ct);

    /// <summary>Deletes expired rows in batches of <see cref="SqliteIdempotencySettings.CleanupBatchSize"/>. Returns the number deleted.</summary>
    public Task<int> DeleteExpiredAsync(CancellationToken ct = default) => _core.DeleteExpiredAsync(ct);

    public ValueTask DisposeAsync() => _db.DisposeAsync();

    private async Task<StoreConnection> OpenAsync(CancellationToken ct)
    {
        var lease = await _db.AcquireAsync(ct);
        return new StoreConnection(lease.Connection, lease);
    }

    /// <summary>
    /// Two statements (upsert, then the live row's status) on the one connection, held for both by the lease: no round
    /// trip to save, unlike the server databases.
    /// </summary>
    private sealed class Dialect(IdempotencyStatements sql, string claimSql, string existingStatusSql) : IdempotencyDialect(sql)
    {
        public override (DbType Type, object Value) Id(Guid messageId) => (DbType.String, messageId.ToString("D"));

        public override async Task<IdempotencyClaimResult> ClaimAsync(DbConnection connection, Guid messageId, int leaseSeconds, CancellationToken ct)
        {
            await using var command = Command(connection, claimSql, messageId);
            StoreCommand.Add(command, "@leaseSeconds", DbType.Int32, leaseSeconds);
            if (await command.ExecuteScalarAsync(ct) is not null)
                return IdempotencyClaimResult.Claimed;

            await using var statusCommand = Command(connection, existingStatusSql, messageId);
            return await statusCommand.ExecuteScalarAsync(ct) is { } status
                ? FromStatus(Convert.ToInt64(status, CultureInfo.InvariantCulture))
                : IdempotencyClaimResult.InProgress;   // the row expired or vanished in between: let the transport retry
        }
    }
}
