using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.Http;

/// <summary>
/// Generated metadata for reading <see cref="HttpSettings"/> from a configuration file (<c>WithHttp()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(HttpSettings))]
internal sealed partial class HttpJsonContext : JsonSerializerContext;
