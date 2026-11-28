using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.RabbitMq;

/// <summary>
/// Generated metadata for reading <see cref="RabbitMqSettings"/> from a configuration file (<c>WithRabbitMq()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(RabbitMqSettings))]
internal sealed partial class RabbitMqJsonContext : JsonSerializerContext;
