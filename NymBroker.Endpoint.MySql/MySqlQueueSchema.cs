using Microsoft.Extensions.Logging;
using MySqlConnector;
using NymBroker.Shared;

namespace NymBroker.Endpoint.MySql;

/// <summary>Creates the endpoint's tables, and adds the completed-at index to a table from an older version.</summary>
internal sealed class MySqlQueueSchema(MySqlSettings settings, ILogger logger) : QueueTableSchema<MySqlConnection>(settings.AutoCreateTable)
{
    private readonly string _table = MySqlQueueSql.QuoteTableName(settings.TableName);

    protected override async Task CreateAsync(MySqlConnection connection, CancellationToken ct)
    {
        await using (var cmd = new MySqlCommand(MySqlQueueSql.CreateSchema(_table), connection))
            await cmd.ExecuteNonQueryAsync(ct);

        await using (var find = new MySqlCommand(MySqlQueueSql.FindCompletedAtIndex(_table), connection))
        {
            if (await find.ExecuteScalarAsync(ct) is not null)
                return;
        }

        try
        {
            await using var add = new MySqlCommand(MySqlQueueSql.AddCompletedAtIndex(_table), connection);
            await add.ExecuteNonQueryAsync(ct);
        }
        catch (MySqlException ex) when (ex.ErrorCode == MySqlErrorCode.DuplicateKeyName)
        {
            logger.LogDebug("Another instance added the completed-at index to {Table} first", _table);
        }
    }
}
