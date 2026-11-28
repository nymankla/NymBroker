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
    // False when the data source was passed in (the builder's shared one, or the application's): its owner disposes it.
    private readonly bool _ownsDataSource;
    private readonly ScheduleStoreCore _core;
    private readonly AsyncOnce _schema = new();

    /// <summary>Creates the store with a data source (connection pool) of its own, from <c>ConnectionString</c>.</summary>
    public PostgresScheduleStore(PostgresScheduleStoreSettings settings, ILogger<PostgresScheduleStore> logger)
        : this(Validated(settings), logger, PostgresDataSources.Create(settings.ConnectionString), ownsDataSource: true)
    {
    }

    /// <summary>
    /// Creates the store on <paramref name="dataSource"/>, so it shares that connection pool (#138); the store does not
    /// dispose it, and <c>ConnectionString</c> is not used. The builder passes one data source per connection string,
    /// shared with the other PostgreSQL endpoints and stores.
    /// </summary>
    public PostgresScheduleStore(PostgresScheduleStoreSettings settings, ILogger<PostgresScheduleStore> logger, NpgsqlDataSource dataSource)
        : this(ValidatedWithoutConnectionString(settings), logger, dataSource ?? throw new ArgumentNullException(nameof(dataSource)), ownsDataSource: false)
    {
    }

    private static PostgresScheduleStoreSettings Validated(PostgresScheduleStoreSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        return settings;
    }

    private static PostgresScheduleStoreSettings ValidatedWithoutConnectionString(PostgresScheduleStoreSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.ValidateWithoutConnectionString();
        return settings;
    }

    private PostgresScheduleStore(PostgresScheduleStoreSettings settings, ILogger<PostgresScheduleStore> logger, NpgsqlDataSource dataSource, bool ownsDataSource)
    {
        _settings = settings;
        _logger = logger;
        _dataSource = dataSource;
        _ownsDataSource = ownsDataSource;
        _core = new ScheduleStoreCore(
            new Dialect(new ScheduleStatements(PostgresScheduleSql.GetLastRun(settings.TableName), PostgresScheduleSql.Claim(settings.TableName))),
            OpenAsync, EnsureSchemaAsync);
    }

    public ValueTask<DateTimeOffset?> GetLastRunAsync(string name, CancellationToken ct = default) => _core.GetLastRunAsync(name, ct);

    public ValueTask<bool> TryClaimAsync(string name, DateTimeOffset occurrence, CancellationToken ct = default)
        => _core.TryClaimAsync(name, occurrence, ct);

    public ValueTask DisposeAsync() => _ownsDataSource ? _dataSource.DisposeAsync() : ValueTask.CompletedTask;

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

    /// <summary>The data source this store opens its connections from (tests check it is the shared one).</summary>
    internal NpgsqlDataSource DataSource => _dataSource;
}
