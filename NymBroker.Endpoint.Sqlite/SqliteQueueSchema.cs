using System.Globalization;
using System.Text;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using NymBroker.Shared;

namespace NymBroker.Endpoint.Sqlite;

/// <summary>Sets the pragmas of the endpoint's connection, and creates its tables or migrates them from an older version.</summary>
internal sealed class SqliteQueueSchema(SqliteSettings settings, ILogger logger) : QueueTableSchema<SqliteConnection>(settings.AutoCreateTable)
{
    /// <summary>
    /// For every connection, unlike the pooled databases: an in-memory database is gone with its connection, so a new one
    /// has no table. The endpoint keeps one connection, so this still runs once.
    /// </summary>
    protected override Task EnsureCreatedAsync(SqliteConnection connection, CancellationToken ct) => CreateAsync(connection, ct);

    protected override async Task ConfigureAsync(SqliteConnection connection, CancellationToken ct)
    {
        var pragmas = new StringBuilder();
        if (!IsInMemory(settings.ConnectionString))
        {
            pragmas.Append(CultureInfo.InvariantCulture, $"PRAGMA journal_mode = {settings.JournalMode.ToString().ToUpperInvariant()};");
            pragmas.Append(CultureInfo.InvariantCulture, $"PRAGMA synchronous = {settings.Synchronous.ToString().ToUpperInvariant()};");
        }
        pragmas.Append(CultureInfo.InvariantCulture, $"PRAGMA busy_timeout = {(long)Math.Max(0, settings.BusyTimeout.TotalMilliseconds)};");
        pragmas.Append("PRAGMA temp_store = MEMORY;");

        await using var command = connection.CreateCommand();
        command.CommandText = pragmas.ToString();
        await command.ExecuteNonQueryAsync(ct);
    }

    private static bool IsInMemory(string connectionString)
    {
        var builder = new SqliteConnectionStringBuilder(connectionString);
        return builder.Mode == SqliteOpenMode.Memory
               || string.Equals(builder.DataSource, ":memory:", StringComparison.OrdinalIgnoreCase)
               || string.IsNullOrEmpty(builder.DataSource);
    }

    /// <summary>
    /// Creates the table, or migrates an older one. The version is detected per table from its columns
    /// (<c>PRAGMA user_version</c> is per database file, and one file may hold several endpoint tables);
    /// <c>user_version</c> is still set to 2 once a table is at the current schema.
    /// </summary>
    protected override async Task CreateAsync(SqliteConnection connection, CancellationToken ct)
    {
        await using var tx = connection.BeginTransaction(deferred: false);   // BEGIN IMMEDIATE, so instances can start together
        var columns = await GetColumnTypesAsync(connection, settings.TableName, tx, ct);
        var isCurrent = columns.TryGetValue("Payload", out var payloadType)
                        && string.Equals(payloadType, "BLOB", StringComparison.OrdinalIgnoreCase)
                        && columns.ContainsKey("QueueId");
        string? backup = null;
        if (columns.Count == 0 || isCurrent)
            await ExecuteAsync(connection, SqliteQueueSql.CreateTable(settings.TableName), tx, ct);
        else
            backup = await MigrateAsync(connection, tx, columns.ContainsKey("QueueId") && columns.ContainsKey("MessageId"), ct);
        await tx.CommitAsync(ct);

        if (backup is not null)
            logger.LogInformation("Migrated SQLite queue table '{Table}' to schema version {Version}; the previous table was kept as '{Backup}'",
                settings.TableName, SqliteQueueSql.SchemaVersion, backup);
    }

    private async Task<string> MigrateAsync(SqliteConnection connection, SqliteTransaction tx, bool fromVersion1, CancellationToken ct)
    {
        var table = settings.TableName;
        var backup = $"{table}_{(fromVersion1 ? "v1" : "Legacy")}_{DateTime.UtcNow:yyyyMMddHHmmss}";

        await ExecuteAsync(connection, $"ALTER TABLE {SqliteQueueSql.Quote(table)} RENAME TO {SqliteQueueSql.Quote(backup)}", tx, ct);
        await ExecuteAsync(connection, SqliteQueueSql.DropVersion1Indexes(table), tx, ct);
        await ExecuteAsync(connection, SqliteQueueSql.CreateTable(table), tx, ct);
        await ExecuteAsync(connection, fromVersion1
            ? SqliteQueueSql.CopyFromVersion1(table, backup)
            : SqliteQueueSql.CopyFromLegacy(table, backup), tx, ct);
        return backup;
    }

    private static async Task<Dictionary<string, string>> GetColumnTypesAsync(SqliteConnection connection, string table, SqliteTransaction tx, CancellationToken ct)
    {
        var columns = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await using var command = connection.CreateCommand();
        command.Transaction = tx;
        command.CommandText = "SELECT name, type FROM pragma_table_info($table)";
        command.Parameters.AddWithValue("$table", table);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            columns[reader.GetString(0)] = reader.GetString(1);
        return columns;
    }

    private static async Task ExecuteAsync(SqliteConnection connection, string sql, SqliteTransaction? tx, CancellationToken ct)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.Transaction = tx;
        await command.ExecuteNonQueryAsync(ct);
    }
}
