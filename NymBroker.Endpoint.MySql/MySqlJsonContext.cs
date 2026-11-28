using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.MySql;

/// <summary>
/// Generated metadata for reading <see cref="MySqlSettings"/> from a configuration file (<c>WithMySql()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(MySqlSettings))]
internal sealed partial class MySqlJsonContext : JsonSerializerContext;

/// <summary>Generated metadata for the finalize statement's <c>@items</c> JSON (camelCase, as the SQL reads it).</summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(MySqlEndPoint.FinalizeItem[]))]
internal sealed partial class MySqlFinalizeJsonContext : JsonSerializerContext;
