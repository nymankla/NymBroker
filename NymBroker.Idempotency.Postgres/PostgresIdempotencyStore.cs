using System.Data;
using System.Data.Common;
using Microsoft.Extensions.Logging;
using Npgsql;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Idempotency;
using NymBroker.Shared;

namespace NymBroker.Idempotency.Postgres;

/// <summary>
/// Durable <see cref="IIdempotencyStore"/> in PostgreSQL, shared by all broker instances using the same table.
/// Each operation opens a pooled connection from a thread-safe data source. The operations are the shared
/// <c>IdempotencyStoreCore</c>; this class adds the SQL, the id type and the one-statement claim.
/// </summary>
public sealed class PostgresIdempotencyStore : IExpiringIdempotencyStore, ITransactionalIdempotencyStore, IAsyncDisposable
{
    private readonly PostgresIdempotencySettings _settings;
    private readonly ILogger<PostgresIdempotencyStore> _logger;
    private readonly NpgsqlDataSource _dataSource;
    private readonly IdempotencyStoreCore<NpgsqlConnection> _core;
    private readonly AsyncOnce _schema = new();

    public PostgresIdempotencyStore(PostgresIdempotencySettings settings, ILogger<PostgresIdempotencyStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _settings = settings;
        _logger = logger;
        _dataSource = NpgsqlDataSource.Create(settings.ConnectionString);
        var sql = new IdempotencyStatements(
            PostgresIdempotencySql.Complete(settings.TableName),
            PostgresIdempotencySql.Release(settings.TableName),
            PostgresIdempotencySql.DeleteExpired(settings.TableName));
        _core = new IdempotencyStoreCore<NpgsqlConnection>(new Dialect(sql, PostgresIdempotencySql.Claim(settings.TableName)),
            new ExpiringStoreTimes(settings.LeaseSeconds, settings.TtlSeconds, settings.CleanupBatchSize), OpenAsync, EnsureSchemaAsync);
    }

    public ValueTask<IdempotencyClaimResult> TryClaimAsync(Guid messageId, CancellationToken ct = default) => _core.TryClaimAsync(messageId, ct);

    public ValueTask CompleteAsync(Guid messageId, CancellationToken ct = default) => _core.CompleteAsync(messageId, ct);

    /// <summary>Marks the message handled in the caller's <see cref="NpgsqlTransaction"/>, on a table in that database (<see cref="IInbox"/>).</summary>
    public Task CompleteInTransactionAsync(Guid messageId, DbTransaction transaction, CancellationToken ct = default)
        => _core.CompleteInTransactionAsync(messageId, transaction, ct);

    public ValueTask ReleaseAsync(Guid messageId, CancellationToken ct = default) => _core.ReleaseAsync(messageId, ct);

    /// <summary>Deletes expired rows in batches of <see cref="PostgresIdempotencySettings.CleanupBatchSize"/>. Returns the number deleted.</summary>
    public Task<int> DeleteExpiredAsync(CancellationToken ct = default) => _core.DeleteExpiredAsync(ct);

    public ValueTask DisposeAsync() => _dataSource.DisposeAsync();

    private async Task<StoreConnection> OpenAsync(CancellationToken ct) => new(await _dataSource.OpenConnectionAsync(ct));

    private Task EnsureSchemaAsync(CancellationToken ct)
        => _settings.AutoCreateTable ? _schema.RunAsync(this, static (self, ct) => self.CreateSchemaAsync(ct), ct) : Task.CompletedTask;

    private async Task CreateSchemaAsync(CancellationToken ct)
    {
        await PostgresStoreSchema.CreateAsync(_dataSource, PostgresIdempotencySql.CreateSchema(_settings.TableName), _settings.TableName, ct);
        _logger.LogDebug("Idempotency table {Table} is ready", _settings.TableName);
    }

    private sealed class Dialect(IdempotencyStatements sql, string claimSql) : IdempotencyDialect(sql)
    {
        public override (DbType Type, object Value) Id(Guid messageId) => (DbType.Guid, messageId);

        /// <summary>One statement and one round trip on every path (#150); it returns the outcome code.</summary>
        public override async Task<IdempotencyClaimResult> ClaimAsync(DbConnection connection, Guid messageId, int leaseSeconds, CancellationToken ct)
        {
            await using var command = Command(connection, claimSql, messageId);
            StoreCommand.Add(command, "@leaseSeconds", DbType.Int32, leaseSeconds);
            return FromCode(await command.ExecuteScalarAsync(ct));
        }
    }
}
