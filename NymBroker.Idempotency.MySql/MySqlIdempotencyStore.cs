using System.Data;
using System.Data.Common;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Idempotency;
using NymBroker.Shared;

namespace NymBroker.Idempotency.MySql;

/// <summary>
/// Durable <see cref="IIdempotencyStore"/> in a MySQL 8.0+ / MariaDB 10.6+ table: duplicates are detected across restarts
/// and across every broker instance that uses the same table. One pooled <see cref="MySqlConnection"/> per operation
/// (not thread-safe). The operations are the shared <c>IdempotencyStoreCore</c>; this class adds the SQL, the id type
/// (<c>BINARY(16)</c>) and the claim.
/// </summary>
public sealed class MySqlIdempotencyStore : IExpiringIdempotencyStore, ITransactionalIdempotencyStore
{
    private readonly MySqlIdempotencySettings _settings;
    private readonly ILogger<MySqlIdempotencyStore> _logger;
    private readonly string _table;
    private readonly IdempotencyStoreCore<MySqlConnection> _core;
    private readonly AsyncOnce _schema = new();

    public MySqlIdempotencyStore(MySqlIdempotencySettings settings, ILogger<MySqlIdempotencyStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _settings = settings;
        _logger = logger;
        _table = MySqlIdempotencySql.QuoteTableName(settings.TableName);
        var sql = new IdempotencyStatements(
            MySqlIdempotencySql.Complete(_table),
            MySqlIdempotencySql.Release(_table),
            MySqlIdempotencySql.DeleteExpired(_table));
        _core = new IdempotencyStoreCore<MySqlConnection>(new Dialect(sql, MySqlIdempotencySql.Claim(_table)),
            new ExpiringStoreTimes(settings.LeaseSeconds, settings.TtlSeconds, settings.CleanupBatchSize), OpenAsync, EnsureSchemaAsync);
    }

    public ValueTask<IdempotencyClaimResult> TryClaimAsync(Guid messageId, CancellationToken ct = default) => _core.TryClaimAsync(messageId, ct);

    public ValueTask CompleteAsync(Guid messageId, CancellationToken ct = default) => _core.CompleteAsync(messageId, ct);

    /// <summary>Marks the message handled in the caller's <see cref="MySqlTransaction"/>, on a table in that database (<see cref="IInbox"/>).</summary>
    public Task CompleteInTransactionAsync(Guid messageId, DbTransaction transaction, CancellationToken ct = default)
        => _core.CompleteInTransactionAsync(messageId, transaction, ct);

    public ValueTask ReleaseAsync(Guid messageId, CancellationToken ct = default) => _core.ReleaseAsync(messageId, ct);

    /// <summary>Deletes all expired rows, in batches of <see cref="MySqlIdempotencySettings.CleanupBatchSize"/>. Returns the number deleted.</summary>
    public Task<int> DeleteExpiredAsync(CancellationToken ct = default) => _core.DeleteExpiredAsync(ct);

    private async Task<StoreConnection> OpenAsync(CancellationToken ct)
        => new(await PooledConnection.OpenAsync(new MySqlConnection(_settings.ConnectionString), ct));

    private Task EnsureSchemaAsync(CancellationToken ct)
        => _settings.AutoCreateTable ? _schema.RunAsync(this, static (self, ct) => self.CreateSchemaAsync(ct), ct) : Task.CompletedTask;

    private async Task CreateSchemaAsync(CancellationToken ct)
    {
        await using var connection = await OpenAsync(ct);
        await using var command = StoreCommand.Create(connection.Connection, MySqlIdempotencySql.CreateSchema(_table));
        await command.ExecuteNonQueryAsync(ct);
        _logger.LogDebug("Idempotency table {Table} is ready", _settings.TableName);
    }

    private sealed class Dialect(IdempotencyStatements sql, string claimSql) : IdempotencyDialect(sql)
    {
        public override (DbType Type, object Value) Id(Guid messageId) => (DbType.Binary, messageId.ToByteArray());

        /// <summary>
        /// The upsert, then the row read back in the same batch: column 1 says whether this call took the claim (its
        /// <c>@token</c> is on the row), column 0 is the row's status.
        /// </summary>
        public override async Task<IdempotencyClaimResult> ClaimAsync(DbConnection connection, Guid messageId, int leaseSeconds, CancellationToken ct)
        {
            await using var command = Command(connection, claimSql, messageId);
            StoreCommand.Add(command, "@token", DbType.Binary, Guid.NewGuid().ToByteArray());
            StoreCommand.Add(command, "@leaseSeconds", DbType.Int32, leaseSeconds);

            await using var reader = await command.ExecuteReaderAsync(ct);
            do
            {
                if (await reader.ReadAsync(ct))
                    return ToClaimResult(reader);
            } while (await reader.NextResultAsync(ct));

            // The row vanished between the upsert and the read: let the transport retry.
            return IdempotencyClaimResult.InProgress;
        }

        private static IdempotencyClaimResult ToClaimResult(DbDataReader reader)
        {
            if (reader.GetInt64(1) == 1) return IdempotencyClaimResult.Claimed;
            return reader.GetInt32(0) == MySqlIdempotencySql.Completed ? IdempotencyClaimResult.Duplicate : IdempotencyClaimResult.InProgress;
        }
    }
}
