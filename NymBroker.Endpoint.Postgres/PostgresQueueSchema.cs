using Npgsql;
using NymBroker.Shared;

namespace NymBroker.Endpoint.Postgres;

/// <summary>Creates the endpoint's tables and indexes in one transaction under an advisory lock, so instances can start together.</summary>
internal sealed class PostgresQueueSchema(PostgresSettings settings) : QueueTableSchema<NpgsqlConnection>(settings.AutoCreateTable)
{
    protected override async Task CreateAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        // Key by unqualified name so qualified and search-path references to the same table coordinate.
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (var schemaLock = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('nymbroker:queue:' || CAST(@name AS name)::text, 0));", connection, transaction))
        {
            schemaLock.Parameters.AddWithValue("name", PostgresIdentifier.Split(settings.TableName)[^1]);
            await schemaLock.ExecuteNonQueryAsync(ct);
        }
        await using (var cmd = new NpgsqlCommand(PostgresQueueSql.CreateSchema(settings.TableName), connection, transaction))
            await cmd.ExecuteNonQueryAsync(ct);
        await transaction.CommitAsync(ct);
    }
}
