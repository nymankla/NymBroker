using System.Data;
using System.Data.Common;

namespace NymBroker.Shared;

/// <summary>
/// A connection for one store operation: a pooled one disposed afterwards, or a lease on a shared one (SQLite's single
/// connection), released afterwards. Every store core opens its connections through this.
/// </summary>
internal sealed class StoreConnection(DbConnection connection, IDisposable? lease = null) : IAsyncDisposable
{
    public DbConnection Connection => connection;

    public ValueTask DisposeAsync()
    {
        if (lease is null) return connection.DisposeAsync();
        lease.Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <summary>Provider-neutral commands and parameters for the store cores; a dialect sets provider types where it must.</summary>
internal static class StoreCommand
{
    public static DbCommand Create(DbConnection connection, string sql, DbTransaction? transaction = null)
    {
        var command = connection.CreateCommand();
        command.CommandText = sql;
        command.Transaction = transaction;
        return command;
    }

    public static void Add(DbCommand command, string name, DbType type, object? value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.DbType = type;
        parameter.Value = value ?? DBNull.Value;
        command.Parameters.Add(parameter);
    }
}
