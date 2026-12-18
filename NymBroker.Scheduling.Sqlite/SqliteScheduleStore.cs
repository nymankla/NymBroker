using System.Data;
using System.Data.Common;
using System.Globalization;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Scheduling;
using NymBroker.Shared;

namespace NymBroker.Scheduling.Sqlite;

/// <summary>
/// Durable <see cref="IScheduleStore"/> in SQLite: named scheduled actions remember their last run across restarts on
/// one host. One persistent connection, serialized (<see cref="SqliteStoreConnection"/>), which also creates the table
/// when it opens. The operations are the shared <c>ScheduleStoreCore</c>; this class adds the SQL and stores times as
/// Unix milliseconds.
/// </summary>
public sealed class SqliteScheduleStore : IScheduleStore, IAsyncDisposable
{
    private readonly SqliteStoreConnection _db;
    private readonly ScheduleStoreCore _core;

    public SqliteScheduleStore(SqliteScheduleStoreSettings settings, ILogger<SqliteScheduleStore> logger)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Validate();
        _db = new SqliteStoreConnection(new SqliteStoreFile(settings.ConnectionString, settings.UseWal), settings.AutoCreateTable ? SqliteScheduleSql.CreateSchema(settings.TableName) : null,
            logger, $"Schedule table {settings.TableName}");
        _core = new ScheduleStoreCore(
            new Dialect(new ScheduleStatements(SqliteScheduleSql.GetLastRun(settings.TableName), SqliteScheduleSql.Claim(settings.TableName))),
            OpenAsync, static _ => Task.CompletedTask);   // the connection creates the table when it opens
    }

    public ValueTask<DateTimeOffset?> GetLastRunAsync(string name, CancellationToken ct = default) => _core.GetLastRunAsync(name, ct);

    public ValueTask<bool> TryClaimAsync(string name, DateTimeOffset occurrence, CancellationToken ct = default)
        => _core.TryClaimAsync(name, occurrence, ct);

    public ValueTask DisposeAsync() => _db.DisposeAsync();

    private async Task<StoreConnection> OpenAsync(CancellationToken ct)
    {
        var lease = await _db.AcquireAsync(ct);
        return new StoreConnection(lease.Connection, lease);
    }

    private sealed class Dialect(ScheduleStatements sql) : ScheduleDialect(sql)
    {
        public override void AddClaimParameters(DbCommand command, DateTimeOffset occurrence)
            => StoreCommand.Add(command, "@occurrence", DbType.Int64, occurrence.ToUnixTimeMilliseconds());

        public override DateTimeOffset? ReadLastRun(object? value)
            => value is null or DBNull ? null : DateTimeOffset.FromUnixTimeMilliseconds(Convert.ToInt64(value, CultureInfo.InvariantCulture));
    }
}
