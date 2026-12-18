using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Message;

namespace NymBroker.Core.Impl;

internal sealed class MessageTypeRegistry
{
    private ImmutableDictionary<string, Type> _messageTypes = ImmutableDictionary<string, Type>.Empty;

    public MessageTypeRegistry()
    {
        Register(typeof(SplitMessage));
        Register(typeof(UndecodableMessage));
    }

    public void Register(Type messageType)
    {
        ImmutableInterlocked.Update(ref _messageTypes, dict =>
        {
            dict = dict.SetItem(MessageTypeName.Get(messageType), messageType);
            if (!string.IsNullOrWhiteSpace(messageType.FullName))
                dict = dict.SetItem(messageType.FullName, messageType);
            if (!string.IsNullOrWhiteSpace(messageType.AssemblyQualifiedName))
                dict = dict.SetItem(messageType.AssemblyQualifiedName, messageType);
            return dict;
        });
    }

    /// <summary>
    /// The registered type for a name from a received envelope, or null. Only types registered at configuration time
    /// (by a consumer, route or topic) are returned: the name comes from the transport, so resolving it with reflection
    /// would let a sender load any type in the process and have the payload deserialized into it (GHSA-766x-968x-vxgc).
    /// </summary>
    public Type? Resolve(string? messageType)
        => !string.IsNullOrWhiteSpace(messageType) && _messageTypes.TryGetValue(messageType, out var resolved) ? resolved : null;

    /// <summary>
    /// The type for a name from the application's own configuration (a configured topic): a registered type, else the
    /// CLR type with that full or assembly-qualified name, which is then registered. Never call it with a name from a
    /// received message.
    /// </summary>
    public Type? ResolveConfigured(string messageType)
    {
        if (Resolve(messageType) is { } registered)
            return registered;
        if (!RuntimeFeature.IsDynamicCodeSupported || ResolveByReflection(messageType) is not { } resolved)
            return null;
        Register(resolved);
        return resolved;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2057", Justification = "Only for type names in the application's own configuration, and only when dynamic code is supported; Native AOT callers register message types explicitly.")]
    private static Type? ResolveByReflection(string messageType)
        => Type.GetType(messageType, throwOnError: false);
}
