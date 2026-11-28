using System.Data;
using System.Data.Common;
using Microsoft.Extensions.Logging;
using Npgsql;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Scheduling;
using NymBroker.Shared;

namespace NymBroker.Scheduling.Postgres;

/// <summary>
/// Durable <see cref="IScheduleStore"/> in PostgreSQL, shared by all broker instances using the same table: each
/// occurrence of a named scheduled action runs once, and missed runs can be caught up after a restart.
/// Each operation opens a pooled connection from a thread-safe data source. The operations are the shared
/// <c>ScheduleStoreCore</c>; this class adds the SQL and the parameter types.
/// </summary>
public sealed class PostgresScheduleStore : IScheduleStore, IAsyncDisposable
{
    private readonly PostgresScheduleStoreSettings _settings;
    private readonly ILogger<PostgresScheduleStore> _logger;
    private readonly NpgsqlDataSource _dataSource;
    private readonly ScheduleStoreCore _core;
    private readonly AsyncOnce _schema = new();

    public PostgresScheduleStore(PostgresScheduleStoreSettings settings, ILogger<PostgresScheduleStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _settings = settings;
        _logger = logger;
        _dataSource = NpgsqlDataSource.Create(settings.ConnectionString);
        _core = new ScheduleStoreCore(
            new Dialect(new ScheduleStatements(PostgresScheduleSql.GetLastRun(settings.TableName), PostgresScheduleSql.Claim(settings.TableName))),
            OpenAsync, EnsureSchemaAsync);
    }

    public ValueTask<DateTimeOffset?> GetLastRunAsync(string name, CancellationToken ct = default) => _core.GetLastRunAsync(name, ct);

    public ValueTask<bool> TryClaimAsync(string name, DateTimeOffset occurrence, CancellationToken ct = default)
        => _core.TryClaimAsync(name, occurrence, ct);

    public ValueTask DisposeAsync() => _dataSource.DisposeAsync();

    private async Task<StoreConnection> OpenAsync(CancellationToken ct) => new(await _dataSource.OpenConnectionAsync(ct));

    private Task EnsureSchemaAsync(CancellationToken ct)
        => _settings.AutoCreateTable ? _schema.RunAsync(this, static (self, ct) => self.CreateSchemaAsync(ct), ct) : Task.CompletedTask;

    private async Task CreateSchemaAsync(CancellationToken ct)
    {
        await PostgresStoreSchema.CreateAsync(_dataSource, PostgresScheduleSql.CreateSchema(_settings.TableName), _settings.TableName, ct);
        _logger.LogDebug("Schedule table {Table} is ready", _settings.TableName);
    }

    private sealed class Dialect(ScheduleStatements sql) : ScheduleDialect(sql)
    {
        // DateTimeOffset maps to timestamptz, which Npgsql requires in UTC.
        public override void AddClaimParameters(DbCommand command, DateTimeOffset occurrence)
            => StoreCommand.Add(command, "@occurrence", DbType.DateTimeOffset, occurrence.ToUniversalTime());
    }
}
