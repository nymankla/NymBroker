using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.SqlServer;

/// <summary>
/// Generated metadata for reading <see cref="SqlServerSettings"/> from a configuration file (<c>WithSqlServer()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(SqlServerSettings))]
internal sealed partial class SqlServerJsonContext : JsonSerializerContext;

/// <summary>Generated metadata for the finalize statement's <c>@items</c> JSON (camelCase, as the SQL reads it).</summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(SqlServerEndPoint.FinalizeItem[]))]
internal sealed partial class SqlServerFinalizeJsonContext : JsonSerializerContext;
