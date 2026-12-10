namespace NymBroker.Core.Factory;

/// <summary>
/// The endpoint types Core loads itself, for <see cref="Configuration.EndPointConfiguration.Type"/>.
/// The type is an open string: each endpoint package defines its own name (e.g. <c>SqlServerEndPointType.SqlServer</c>,
/// <c>SqliteEndPointType.Sqlite</c>) and picks its entries up in a <c>With*()</c> builder extension, so config files can
/// declare endpoint types that Core does not know about. Matching is case-insensitive.
/// </summary>
public static class EndPointType
{
    public const string File     = "File";
    public const string Memory   = "Memory";

    [Obsolete("Use RabbitMqEndPointType.RabbitMq in NymBroker.Endpoint.RabbitMq. Each endpoint package defines its own type name.")]
    public const string RabbitMq = "RabbitMq";

    [Obsolete("Use SqliteEndPointType.Sqlite (or SqliteEndPointType.Sql, the same earlier name) in NymBroker.Endpoint.Sqlite. \"Sql\" is the SQLite type, not SQL Server.")]
    public const string Sql      = "Sql";

    [Obsolete("Use PostgresEndPointType.Postgres in NymBroker.Endpoint.Postgres. Each endpoint package defines its own type name.")]
    public const string Postgres = "Postgres";

    /// <summary>An earlier list of type names; it never covered every package (SqlServer, MySql, AzureServiceBus, AwsSqs, Http and Sqlite are missing).</summary>
    [Obsolete("Incomplete: each endpoint package defines its own type name (<X>EndPointType). Core itself loads only File and Memory.")]
#pragma warning disable CS0618 // the obsolete list keeps its obsolete values unchanged
    public static IReadOnlyList<string> BuiltIn { get; } = [File, RabbitMq, Memory, Sql, Postgres];
#pragma warning restore CS0618
}
