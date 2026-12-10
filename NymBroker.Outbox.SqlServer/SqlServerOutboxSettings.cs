using NymBroker.Shared;

namespace NymBroker.Outbox.SqlServer;

public sealed class SqlServerOutboxSettings
{
    /// <summary>
    /// Required: the SQL Server database the outbox table is in, the one your transactions are on.
    /// There is no default.
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>Schema-qualified table name. Every instance of the application uses the same table.</summary>
    public string TableName { get; set; } = "dbo.nymbroker_outbox";

    public bool AutoCreateTable { get; set; } = true;

    /// <summary>Throws <see cref="ArgumentException"/> if a setting is invalid. Runs at registration and in the store's constructor.</summary>
    public void Validate()
    {
        OutboxSettingsCheck.RequireConnectionString(ConnectionString);
        if (string.IsNullOrWhiteSpace(TableName) || TableName.Split('.').Any(string.IsNullOrWhiteSpace))
            throw new ArgumentException($"TableName '{TableName}' is not a valid (optionally schema-qualified) table name.", nameof(TableName));
    }
}
