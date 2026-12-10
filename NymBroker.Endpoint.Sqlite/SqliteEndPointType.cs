namespace NymBroker.Endpoint.Sqlite;

/// <summary>Endpoint <c>Type</c> names used in <c>queuesettings.json</c> for SQLite endpoints; both are read by <c>WithSqlite()</c>.</summary>
public static class SqliteEndPointType
{
    public const string Sqlite = "Sqlite";

    /// <summary>The earlier name of the SQLite type, still accepted. Prefer <see cref="Sqlite"/>: <c>"Sql"</c> reads like SQL Server.</summary>
    public const string Sql = "Sql";
}
