using System.Data;
using System.Data.Common;
using Microsoft.Extensions.Logging;
using Npgsql;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Outbox;
using NymBroker.Shared;

namespace NymBroker.Outbox.Postgres;

/// <summary>
/// <see cref="IOutboxStore"/> in a PostgreSQL table, shared by every instance of the application. Messages are written in
/// the caller's <see cref="NpgsqlTransaction"/>; the dispatcher opens pooled connections from a thread-safe data source.
/// </summary>
public sealed class PostgresOutboxStore : IOutboxStore, IAsyncDisposable
{
    private readonly PostgresOutboxSettings _settings;
    private readonly ILogger<PostgresOutboxStore> _logger;
    private readonly NpgsqlDataSource _dataSource;
    // False when the data source was passed in (the builder's shared one, or the application's): its owner disposes it.
    private readonly bool _ownsDataSource;
    private readonly OutboxStoreCore<NpgsqlConnection> _core;
    private readonly AsyncOnce _schema = new();

    /// <summary>Creates the store with a data source (connection pool) of its own, from <c>ConnectionString</c>.</summary>
    public PostgresOutboxStore(PostgresOutboxSettings settings, ILogger<PostgresOutboxStore> logger)
        : this(Validated(settings), logger, PostgresDataSources.Create(settings.ConnectionString), ownsDataSource: true)
    {
    }

    /// <summary>
    /// Creates the store on <paramref name="dataSource"/>, so it shares that connection pool (#138); the store does not
    /// dispose it, and <c>ConnectionString</c> is not used. The builder passes one data source per connection string,
    /// shared with the other PostgreSQL endpoints and stores.
    /// </summary>
    public PostgresOutboxStore(PostgresOutboxSettings settings, ILogger<PostgresOutboxStore> logger, NpgsqlDataSource dataSource)
        : this(ValidatedWithoutConnectionString(settings), logger, dataSource ?? throw new ArgumentNullException(nameof(dataSource)), ownsDataSource: false)
    {
    }

    private static PostgresOutboxSettings Validated(PostgresOutboxSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        return settings;
    }

    private static PostgresOutboxSettings ValidatedWithoutConnectionString(PostgresOutboxSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.ValidateWithoutConnectionString();
        return settings;
    }

    private PostgresOutboxStore(PostgresOutboxSettings settings, ILogger<PostgresOutboxStore> logger, NpgsqlDataSource dataSource, bool ownsDataSource)
    {
        _settings = settings;
        _logger = logger;
        _dataSource = dataSource;
        _ownsDataSource = ownsDataSource;
        _core = new OutboxStoreCore<NpgsqlConnection>(new Dialect(PostgresOutboxSql.Statements(settings.TableName)), OpenAsync, EnsureSchemaAsync);
    }

    public Task AddAsync(DbTransaction transaction, OutboxMessage message, CancellationToken ct = default) => _core.AddAsync(transaction, message, ct);
    public Task<IReadOnlyList<ClaimedOutboxMessage>> ClaimAsync(Guid claimId, int maxCount, TimeSpan leaseTimeout, CancellationToken ct = default) => _core.ClaimAsync(claimId, maxCount, leaseTimeout, ct);
    public Task MarkSentAsync(long id, Guid claimId, CancellationToken ct = default) => _core.MarkSentAsync(id, claimId, ct);
    public Task RetryLaterAsync(long id, Guid claimId, TimeSpan delay, string error, CancellationToken ct = default) => _core.RetryLaterAsync(id, claimId, delay, error, ct);
    public Task MarkFailedAsync(long id, Guid claimId, string error, CancellationToken ct = default) => _core.MarkFailedAsync(id, claimId, error, ct);
    public Task ReleaseAsync(long id, Guid claimId, CancellationToken ct = default) => _core.ReleaseAsync(id, claimId, ct);

    public ValueTask DisposeAsync() => _ownsDataSource ? _dataSource.DisposeAsync() : ValueTask.CompletedTask;

    private async Task<StoreConnection> OpenAsync(CancellationToken ct) => new(await _dataSource.OpenConnectionAsync(ct));

    private Task EnsureSchemaAsync(CancellationToken ct)
        => _settings.AutoCreateTable ? _schema.RunAsync(this, static (self, ct) => self.CreateSchemaAsync(ct), ct) : Task.CompletedTask;

    private async Task CreateSchemaAsync(CancellationToken ct)
    {
        await PostgresStoreSchema.CreateAsync(_dataSource, PostgresOutboxSql.CreateSchema(_settings.TableName), _settings.TableName, ct);
        _logger.LogDebug("Outbox table {Table} is ready", _settings.TableName);
    }

    private sealed class Dialect(OutboxStatements sql) : OutboxDialect(sql)
    {
        public override void AddClaimId(DbCommand command, Guid claimId) => Add(command, "@claimId", DbType.Guid, claimId);

        // DateTimeOffset maps to timestamptz, which Npgsql requires in UTC.
        public override void AddTime(DbCommand command, string name, DateTimeOffset? value) => Add(command, name, DbType.DateTimeOffset, value?.ToUniversalTime());

        public override DateTimeOffset ReadTime(DbDataReader reader, int ordinal) => reader.GetFieldValue<DateTimeOffset>(ordinal);
    }

    /// <summary>The data source this store opens its connections from (tests check it is the shared one).</summary>
    internal NpgsqlDataSource DataSource => _dataSource;
}
