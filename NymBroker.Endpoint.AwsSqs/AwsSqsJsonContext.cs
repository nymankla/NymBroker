using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.AwsSqs;

/// <summary>
/// Generated metadata for reading <see cref="AwsSqsSettings"/> from a configuration file (<c>WithAwsSqs()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(AwsSqsSettings))]
internal sealed partial class AwsSqsJsonContext : JsonSerializerContext;
