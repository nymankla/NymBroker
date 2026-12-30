using Microsoft.Data.SqlClient;
using NymBroker.Shared;

namespace NymBroker.Endpoint.SqlServer;

/// <summary>Creates the endpoint's tables and indexes; the script takes a database-wide lock, so instances can start together.</summary>
internal sealed class SqlServerQueueSchema(SqlServerSettings settings) : QueueTableSchema<SqlConnection>(settings.AutoCreateTable)
{
    protected override async Task CreateAsync(SqlConnection connection, CancellationToken ct)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = SqlServerQueueSql.CreateSchema(settings.TableName);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
