using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.Sqlite;

/// <summary>
/// Generated metadata for reading <see cref="SqliteSettings"/> from a configuration file (<c>WithSqlite()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(SqliteSettings))]
internal sealed partial class SqliteJsonContext : JsonSerializerContext;
