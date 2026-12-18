using System.Collections.Frozen;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace NymBroker.Core.Factory.Configuration;

/// <summary>
/// Converts configuration values to the JSON kind of the property they bind to (#185). <c>IConfiguration</c> holds only
/// strings, so <see cref="BrokerConfigurationReader"/> writes every value as a string; only the settings type knows that
/// <c>"5"</c> is an <c>int</c> and <c>"123456"</c> a password. A JSON file can have the opposite mismatch (<c>"password": 123456</c>).
/// The target types come from the settings type's own <see cref="JsonTypeInfo"/> (generated or reflection), so every
/// package's JSON context is used as it is.
/// </summary>
internal static class ConfigurationValues
{
    /// <summary>The node with each value converted where its property's type needs another JSON kind; anything else unchanged.</summary>
    public static JsonNode? Coerce(JsonNode? node, JsonTypeInfo typeInfo) => typeInfo.Kind switch
    {
        JsonTypeInfoKind.Object when node is JsonObject obj => CoerceObject(obj, typeInfo),
        JsonTypeInfoKind.Enumerable when node is JsonArray array && ElementInfo(typeInfo) is { } element => CoerceItems(array, element),
        JsonTypeInfoKind.Dictionary when node is JsonObject obj && ElementInfo(typeInfo) is { } element => CoerceValues(obj, element),
        JsonTypeInfoKind.None when node is JsonValue value => CoerceValue(value, typeInfo.Type),
        _ => node
    };

    private static JsonObject CoerceObject(JsonObject obj, JsonTypeInfo typeInfo)
    {
        var comparison = typeInfo.Options.PropertyNameCaseInsensitive ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        foreach (var name in obj.Select(static p => p.Key).ToList())
        {
            var property = typeInfo.Properties.FirstOrDefault(p => string.Equals(p.Name, name, comparison));
            if (property != null && typeInfo.Options.TryGetTypeInfo(property.PropertyType, out var propertyInfo))
                Set(obj, name, propertyInfo);
        }
        return obj;
    }

    private static JsonArray CoerceItems(JsonArray array, JsonTypeInfo element)
    {
        for (var i = 0; i < array.Count; i++)
        {
            // Objects and arrays are changed in place; only a converted value is a new node, without a parent.
            if (Coerce(array[i], element) is var coerced && !ReferenceEquals(coerced, array[i]))
                array[i] = coerced;
        }
        return array;
    }

    private static JsonObject CoerceValues(JsonObject obj, JsonTypeInfo element)
    {
        foreach (var name in obj.Select(static p => p.Key).ToList())
            Set(obj, name, element);
        return obj;
    }

    /// <summary>Objects and arrays are changed in place; only a converted value is a new node, without a parent, put in its place.</summary>
    private static void Set(JsonObject obj, string name, JsonTypeInfo typeInfo)
    {
        var current = obj[name];
        if (Coerce(current, typeInfo) is var coerced && !ReferenceEquals(coerced, current))
            obj[name] = coerced;
    }

    private static JsonTypeInfo? ElementInfo(JsonTypeInfo typeInfo)
        => typeInfo.ElementType is { } type && typeInfo.Options.TryGetTypeInfo(type, out var info) ? info : null;

    /// <summary>A string for a bool or number property becomes that bool or number; a number or bool for a string property becomes its text.</summary>
    private static JsonNode CoerceValue(JsonValue value, Type type)
    {
        var target = Nullable.GetUnderlyingType(type) ?? type;
        return value.GetValueKind() switch
        {
            JsonValueKind.String when target == typeof(bool) && bool.TryParse(value.GetValue<string>(), out var b) => JsonValue.Create(b),
            JsonValueKind.String when IsNumber(target) && ToNumber(value.GetValue<string>()) is { } number => number,
            JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False when target == typeof(string) => JsonValue.Create(value.ToJsonString()),
            _ => value
        };
    }

    private static readonly FrozenSet<Type> NumberTypes = new[]
    {
        typeof(int), typeof(long), typeof(short), typeof(byte), typeof(uint), typeof(ulong), typeof(ushort), typeof(sbyte),
        typeof(double), typeof(float), typeof(decimal)
    }.ToFrozenSet();

    private static bool IsNumber(Type type) => NumberTypes.Contains(type);

    /// <summary>The number the text holds, written as a JSON number (decimal first, so no digits are lost); null if it holds none.</summary>
    private static JsonValue? ToNumber(string text)
        => decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? JsonValue.Create(d)
         : double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var f) && double.IsFinite(f) ? JsonValue.Create(f)
         : null;
}
