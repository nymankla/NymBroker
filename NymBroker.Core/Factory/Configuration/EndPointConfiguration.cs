using System.Text.Json.Serialization.Metadata;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;

namespace NymBroker.Core.Factory.Configuration;

public sealed class EndPointConfiguration
{
    public string Name { get; set; } = string.Empty;
    /// <summary>
    /// Endpoint type name — one of <see cref="EndPointType"/> or a name defined by an extension package.
    /// Unknown types are loaded as-is and left for the matching <c>With*()</c> extension to process.
    /// </summary>
    public string Type { get; set; } = string.Empty;
    public EndpointMode Mode { get; set; } = EndpointMode.ReadWrite;

    /// <summary>Case-insensitive check of <see cref="Type"/> against an endpoint type name.</summary>
    public bool IsType(string type) => string.Equals(Type, type, StringComparison.OrdinalIgnoreCase);

    /// <summary>Raw JSON config object — deserialized to the concrete settings type per <see cref="Type"/>.</summary>
    public JsonElement? Config { get; set; }

    public FileSettings ToFileSettings() => GetSettings(Serialize.CoreJsonContext.Default.FileSettings);

    /// <summary>
    /// Deserializes <see cref="Config"/> (camelCase, case-insensitive) into an endpoint's settings type with reflection-based
    /// metadata; a missing <c>Config</c> gives the type's defaults. Prefer the <see cref="JsonTypeInfo{T}"/> overload.
    /// </summary>
    [RequiresUnreferencedCode("Use the overload that accepts JsonTypeInfo<T> in trimmed or Native AOT applications.")]
    [RequiresDynamicCode("Use the overload that accepts JsonTypeInfo<T> in Native AOT applications.")]
    public T GetSettings<T>() where T : class, new()
        => GetSettings(Serialize.MessageSerializerJson.JsonOptions.GetTypeInfo<T>());

    /// <summary>
    /// Deserializes <see cref="Config"/> into an endpoint's settings type with generated metadata, so it works in trimmed
    /// and Native AOT applications (#147); a missing <c>Config</c> gives the type's defaults. The transport packages'
    /// <c>With…()</c> extensions pass a context with the same options: camelCase, case-insensitive.
    /// </summary>
    public T GetSettings<T>(JsonTypeInfo<T> typeInfo) where T : class, new()
    {
        ArgumentNullException.ThrowIfNull(typeInfo);
        if (!Config.HasValue) return new();

        // Each value is converted to its property's kind first: configuration from IConfiguration is all strings (#185).
        var config = ConfigurationValues.Coerce(System.Text.Json.Nodes.JsonNode.Parse(Config.Value.GetRawText()), typeInfo);
        return config.Deserialize(typeInfo) ?? new();
    }
}
