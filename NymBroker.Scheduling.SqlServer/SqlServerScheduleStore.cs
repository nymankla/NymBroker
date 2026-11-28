using System.Data;
using System.Data.Common;
using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Scheduling;
using NymBroker.Shared;

namespace NymBroker.Scheduling.SqlServer;

/// <summary>
/// Durable <see cref="IScheduleStore"/> in a SQL Server table, shared by every broker instance that uses it: each
/// occurrence of a named scheduled action runs once, and missed runs can be caught up after a restart.
/// One pooled <see cref="SqlConnection"/> per operation (not thread-safe). The operations are the shared
/// <c>ScheduleStoreCore</c>; this class adds the SQL and the parameter types.
/// </summary>
public sealed class SqlServerScheduleStore : IScheduleStore
{
    private readonly SqlServerScheduleStoreSettings _settings;
    private readonly ILogger<SqlServerScheduleStore> _logger;
    private readonly ScheduleStoreCore _core;
    private readonly AsyncOnce _schema = new();

    public SqlServerScheduleStore(SqlServerScheduleStoreSettings settings, ILogger<SqlServerScheduleStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _settings = settings;
        _logger = logger;
        _core = new ScheduleStoreCore(
            new Dialect(new ScheduleStatements(SqlServerScheduleSql.GetLastRun(settings.TableName), SqlServerScheduleSql.Claim(settings.TableName))),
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
        await using var command = StoreCommand.Create(connection.Connection, SqlServerScheduleSql.CreateSchema(_settings.TableName));
        await command.ExecuteNonQueryAsync(ct);
        _logger.LogDebug("Schedule table {Table} is ready", _settings.TableName);
    }

    private async Task<StoreConnection> OpenAsync(CancellationToken ct)
        => new(await PooledConnection.OpenAsync(new SqlConnection(_settings.ConnectionString), ct));

    private sealed class Dialect(ScheduleStatements sql) : ScheduleDialect(sql)
    {
        // NVARCHAR(200), the column's size: one cached plan whatever the name's length.
        public override void AddName(DbCommand command, string name)
        {
            base.AddName(command, name);
            command.Parameters["@name"].Size = 200;
        }

        public override void AddClaimParameters(DbCommand command, DateTimeOffset occurrence)
            => StoreCommand.Add(command, "@occurrence", DbType.DateTime2, occurrence.UtcDateTime);

        /// <summary>The batch selects 1 when it took the occurrence.</summary>
        public override async Task<bool> ClaimAsync(DbCommand command, CancellationToken ct)
            => Convert.ToInt32(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) == 1;
    }
}
