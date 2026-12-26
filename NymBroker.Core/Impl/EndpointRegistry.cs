using System.Collections;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using NymBroker.Core.Endpoint;

namespace NymBroker.Core.Impl;

/// <summary>
/// The broker's endpoints by name (case-insensitive), shared by the classes that look them up. Thread-safe via
/// replacement: it is written at configuration time and read for every message.
/// </summary>
internal sealed class EndpointRegistry : IEnumerable<KeyValuePair<string, IEndPoint>>
{
    /// <summary>The endpoints as they are now; a later <see cref="Add"/> does not change it.</summary>
    public FrozenDictionary<string, IEndPoint> All { get; private set; } = Registry.Empty<IEndPoint>();

    /// <summary>The name of the broker's own dead-letter endpoint; null when none is configured.</summary>
    public string? DeadLetterName { get; set; }

    public IEndPoint this[string name] => All[name];

    /// <summary>Adds the endpoint, or replaces the one with the same name.</summary>
    public void Add(string name, IEndPoint endpoint) => All = Registry.With(All, name, endpoint);

    public bool TryGetValue(string name, [MaybeNullWhen(false)] out IEndPoint endpoint) => All.TryGetValue(name, out endpoint);

    public FrozenDictionary<string, IEndPoint>.Enumerator GetEnumerator() => All.GetEnumerator();

    IEnumerator<KeyValuePair<string, IEndPoint>> IEnumerable<KeyValuePair<string, IEndPoint>>.GetEnumerator()
        => ((IEnumerable<KeyValuePair<string, IEndPoint>>)All).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => ((IEnumerable)All).GetEnumerator();
}

/// <summary>Dictionaries by endpoint name that are replaced on write, which happens at configuration time, and fast to read.</summary>
internal static class Registry
{
    public static FrozenDictionary<string, T> Empty<T>()
        => new Dictionary<string, T>().ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

    public static FrozenDictionary<string, T> With<T>(FrozenDictionary<string, T> registry, string key, T value)
        => new Dictionary<string, T>(registry, registry.Comparer) { [key] = value }.ToFrozenDictionary(registry.Comparer);
}
