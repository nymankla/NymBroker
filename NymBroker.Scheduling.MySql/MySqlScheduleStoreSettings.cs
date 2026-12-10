namespace NymBroker.Scheduling.MySql;

public sealed class MySqlScheduleStoreSettings
{
    /// <summary>Required: the MySQL connection string. There is no default, so a missing setting fails at registration instead of reaching a local server.</summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>Table name, optionally database-qualified. Brokers using the same table share their schedules.</summary>
    public string TableName { get; set; } = "nymbroker_schedule";

    public bool AutoCreateTable { get; set; } = true;

    /// <summary>Throws <see cref="ArgumentException"/> if a setting is invalid. Runs at registration and in the store's constructor.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(ConnectionString))
            throw new ArgumentException("ConnectionString is required.", nameof(ConnectionString));
        MySqlScheduleSql.QuoteTableName(TableName);
    }
}
