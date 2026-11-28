using System.Data;
using System.Data.Common;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Scheduling;
using NymBroker.Shared;

namespace NymBroker.Scheduling.MySql;

/// <summary>
/// Durable <see cref="IScheduleStore"/> in a MySQL 8.0+ / MariaDB 10.6+ table, shared by every broker instance that
/// uses it: each occurrence of a named scheduled action runs once, and missed runs can be caught up after a restart.
/// One pooled <see cref="MySqlConnection"/> per operation (not thread-safe). The operations are the shared
/// <c>ScheduleStoreCore</c>; this class adds the SQL and the parameter types.
/// </summary>
public sealed class MySqlScheduleStore : IScheduleStore
{
    private readonly MySqlScheduleStoreSettings _settings;
    private readonly ILogger<MySqlScheduleStore> _logger;
    private readonly string _table;
    private readonly ScheduleStoreCore _core;
    private readonly AsyncOnce _schema = new();

    public MySqlScheduleStore(MySqlScheduleStoreSettings settings, ILogger<MySqlScheduleStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _settings = settings;
        _logger = logger;
        _table = MySqlScheduleSql.QuoteTableName(settings.TableName);
        _core = new ScheduleStoreCore(new Dialect(new ScheduleStatements(MySqlScheduleSql.GetLastRun(_table), MySqlScheduleSql.Claim(_table))),
            OpenAsync, EnsureSchemaAsync);
    }

    public ValueTask<DateTimeOffset?> GetLastRunAsync(string name, CancellationToken ct = default) => _core.GetLastRunAsync(name, ct);

    public ValueTask<bool> TryClaimAsync(string name, DateTimeOffset occurrence, CancellationToken ct = default)
        => _core.TryClaimAsync(name, occurrence, ct);

    private Task EnsureSchemaAsync(CancellationToken ct)
        => _settings.AutoCreateTable ? _schema.RunAsync(this, static (self, ct) => self.CreateSchemaAsync(ct), ct) : Task.CompletedTask;

    private async Task CreateSchemaAsync(CancellationToken ct)
    {
        await using var connection = await OpenAsync(ct);
        await using var command = StoreCommand.Create(connection.Connection, MySqlScheduleSql.CreateSchema(_table));
        await command.ExecuteNonQueryAsync(ct);
        _logger.LogDebug("Schedule table {Table} is ready", _settings.TableName);
    }

    private async Task<StoreConnection> OpenAsync(CancellationToken ct)
        => new(await PooledConnection.OpenAsync(new MySqlConnection(_settings.ConnectionString), ct));

    private sealed class Dialect(ScheduleStatements sql) : ScheduleDialect(sql)
    {
        public override void AddClaimParameters(DbCommand command, DateTimeOffset occurrence)
        {
            StoreCommand.Add(command, "@occurrence", DbType.DateTime, occurrence.UtcDateTime);
            StoreCommand.Add(command, "@token", DbType.Binary, Guid.NewGuid().ToByteArray());
        }

        /// <summary>The upsert, then the row read back in the same batch: 1 when its <c>@token</c> is this call's.</summary>
        public override async Task<bool> ClaimAsync(DbCommand command, CancellationToken ct)
        {
            await using var reader = await command.ExecuteReaderAsync(ct);
            do
            {
                if (await reader.ReadAsync(ct))
                    return reader.GetInt64(0) == 1;
            } while (await reader.NextResultAsync(ct));

            return false;
        }
    }
}
