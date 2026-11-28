using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.AzureServiceBus;

/// <summary>
/// Generated metadata for reading <see cref="AzureServiceBusSettings"/> from a configuration file (<c>WithAzureServiceBus()</c>), so it works in
/// trimmed and Native AOT applications (#147). The options match Core's: camelCase, case-insensitive.
/// </summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(AzureServiceBusSettings))]
internal sealed partial class AzureServiceBusJsonContext : JsonSerializerContext;
