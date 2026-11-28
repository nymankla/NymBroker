using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.Postgres;

/// <summary>
/// Generated metadata for reading <see cref="PostgresSettings"/> from a configuration file (<c>WithPostgres()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(PostgresSettings))]
internal sealed partial class PostgresJsonContext : JsonSerializerContext;
