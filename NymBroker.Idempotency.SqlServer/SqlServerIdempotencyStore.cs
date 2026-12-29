using System.Data;
using System.Data.Common;
using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Idempotency;
using NymBroker.Shared;

namespace NymBroker.Idempotency.SqlServer;

/// <summary>
/// Durable <see cref="IIdempotencyStore"/> in a SQL Server table: duplicates are detected across restarts and across
/// every broker instance that uses the same table. One pooled <see cref="SqlConnection"/> per operation (not thread-safe).
/// The operations are the shared <c>IdempotencyStoreCore</c>; this class adds the SQL, the id type and the claim.
/// </summary>
public sealed class SqlServerIdempotencyStore : IExpiringIdempotencyStore, ITransactionalIdempotencyStore
{
    private readonly SqlServerIdempotencySettings _settings;
    private readonly ILogger<SqlServerIdempotencyStore> _logger;
    private readonly IdempotencyStoreCore<SqlConnection> _core;
    private readonly AsyncOnce _schema = new();

    public SqlServerIdempotencyStore(SqlServerIdempotencySettings settings, ILogger<SqlServerIdempotencyStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _settings = settings;
        _logger = logger;
        var sql = new IdempotencyStatements(
            SqlServerIdempotencySql.Complete(settings.TableName),
            SqlServerIdempotencySql.Release(settings.TableName),
            SqlServerIdempotencySql.DeleteExpired(settings.TableName));
        _core = new IdempotencyStoreCore<SqlConnection>(new Dialect(sql, SqlServerIdempotencySql.Claim(settings.TableName)),
            new ExpiringStoreTimes(settings.LeaseSeconds, settings.TtlSeconds, settings.CleanupBatchSize), OpenAsync, EnsureSchemaAsync);
    }

    public ValueTask<IdempotencyClaimResult> TryClaimAsync(Guid messageId, CancellationToken ct = default) => _core.TryClaimAsync(messageId, ct);

    public ValueTask CompleteAsync(Guid messageId, CancellationToken ct = default) => _core.CompleteAsync(messageId, ct);

    /// <summary>Marks the message handled in the caller's <see cref="SqlTransaction"/>, on a table in that database (<see cref="IInbox"/>).</summary>
    public Task CompleteInTransactionAsync(Guid messageId, DbTransaction transaction, CancellationToken ct = default)
        => _core.CompleteInTransactionAsync(messageId, transaction, ct);

    public ValueTask ReleaseAsync(Guid messageId, CancellationToken ct = default) => _core.ReleaseAsync(messageId, ct);

    /// <summary>Deletes all expired rows, in batches of <see cref="SqlServerIdempotencySettings.CleanupBatchSize"/>. Returns the number deleted.</summary>
    public Task<int> DeleteExpiredAsync(CancellationToken ct = default) => _core.DeleteExpiredAsync(ct);

    private async Task<StoreConnection> OpenAsync(CancellationToken ct)
        => new(await PooledConnection.OpenAsync(new SqlConnection(_settings.ConnectionString), ct));

    private Task EnsureSchemaAsync(CancellationToken ct)
        => _settings.AutoCreateTable ? _schema.RunAsync(this, static (self, ct) => self.CreateSchemaAsync(ct), ct) : Task.CompletedTask;

    private async Task CreateSchemaAsync(CancellationToken ct)
    {
        await using var connection = await OpenAsync(ct);
        await using var command = StoreCommand.Create(connection.Connection, SqlServerIdempotencySql.CreateSchema(_settings.TableName));
        await command.ExecuteNonQueryAsync(ct);
        _logger.LogDebug("Idempotency table {Table} is ready", _settings.TableName);
    }

    private sealed class Dialect(IdempotencyStatements sql, string claimSql) : IdempotencyDialect(sql)
    {
        public override (DbType Type, object Value) Id(Guid messageId) => (DbType.Guid, messageId);

        /// <summary>One batch that returns the outcome code (see <c>SqlServerIdempotencySql.Claim</c>).</summary>
        public override async Task<IdempotencyClaimResult> ClaimAsync(DbConnection connection, Guid messageId, int leaseSeconds, CancellationToken ct)
        {
            await using var command = Command(connection, claimSql, messageId);
            StoreCommand.Add(command, "@leaseSeconds", DbType.Int32, leaseSeconds);
            return SqlServerIdempotencySql.ClaimResult(await command.ExecuteScalarAsync(ct));
        }

        /// <summary>The statement runs with NOCOUNT ON and selects the number deleted.</summary>
        public override async Task<int> DeleteBatchAsync(DbCommand command, CancellationToken ct)
            => Convert.ToInt32(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }
}
