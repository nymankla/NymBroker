using System.Text.Json;
using NymBroker.Core.Message;

namespace NymBroker.Core.Route;

public sealed class JsonRouteCondition(Func<JsonElement, bool> predicate) : IRouteCondition, IDescribedRouteCondition
{
    public bool Evaluate(IMessageContext context, JsonElement messageElement) => predicate(messageElement);

    string IDescribedRouteCondition.Describe() => "predicate";
}

public sealed class FromRouteCondition(string sourceEndpoint) : IRouteCondition, IDescribedRouteCondition
{
    internal string SourceEndpoint => sourceEndpoint;

    public bool Evaluate(IMessageContext context, JsonElement messageElement)
        => RouteConditions.IsSource(context.Address?.From, sourceEndpoint);

    string IDescribedRouteCondition.Describe() => $"from {sourceEndpoint}";
}

public sealed class NotFromRouteCondition(string sourceEndpoint) : IRouteCondition, IDescribedRouteCondition
{
    internal string SourceEndpoint => sourceEndpoint;

    public bool Evaluate(IMessageContext context, JsonElement messageElement)
        => !RouteConditions.IsSource(context.Address?.From, sourceEndpoint);

    string IDescribedRouteCondition.Describe() => $"not from {sourceEndpoint}";
}

public sealed class MessageAgeRouteCondition(TimeSpan age) : IRouteCondition, IDescribedRouteCondition
{
    /// <summary>True when the message is at least <c>age</c> old; false when <c>Created</c> is unset, since its age is unknown.</summary>
    public bool Evaluate(IMessageContext context, JsonElement messageElement)
        => context.Created != default && context.Created <= DateTime.UtcNow.Subtract(age);

    string IDescribedRouteCondition.Describe() => $"older than {age}";
}

public sealed class AndRouteCondition(IRouteCondition lhs, IRouteCondition rhs) : IRouteCondition, IDescribedRouteCondition
{
    internal IRouteCondition Left => lhs;
    internal IRouteCondition Right => rhs;

    public bool Evaluate(IMessageContext context, JsonElement messageElement)
        => lhs.Evaluate(context, messageElement) && rhs.Evaluate(context, messageElement);

    string IDescribedRouteCondition.Describe() => $"{RouteConditions.Describe(lhs)} and {RouteConditions.Describe(rhs)}";
}

public sealed class OrRouteCondition(IRouteCondition lhs, IRouteCondition rhs) : IRouteCondition, IDescribedRouteCondition
{
    internal IRouteCondition Left => lhs;
    internal IRouteCondition Right => rhs;

    public bool Evaluate(IMessageContext context, JsonElement messageElement)
        => lhs.Evaluate(context, messageElement) || rhs.Evaluate(context, messageElement);

    string IDescribedRouteCondition.Describe() => $"({RouteConditions.Describe(lhs)} or {RouteConditions.Describe(rhs)})";
}

/// <summary>A built-in condition that can say what it checks, for <see cref="INymBroker.Describe"/>.</summary>
internal interface IDescribedRouteCondition
{
    string Describe();
}

/// <summary>Helpers for building condition chains in the fluent route and topic builders.</summary>
internal static class RouteConditions
{
    /// <summary>
    /// The one source comparison for routes and topics: <paramref name="from"/> (the endpoint the broker received the
    /// message on, null for a publish) is <paramref name="endpoint"/>, ignoring case as endpoint names do.
    /// </summary>
    internal static bool IsSource(string? from, string endpoint)
        => string.Equals(from, endpoint, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// True when <paramref name="condition"/> rejects every message received on <paramref name="endpoint"/>, whatever its
    /// payload. Predicates and age checks don't: a copy has the same payload and <c>created</c> time. A custom condition
    /// counts as excluding it, since the broker can't see whether it checks the source.
    /// </summary>
    internal static bool ExcludesSource(IRouteCondition? condition, string endpoint) => condition switch
    {
        null => false,
        NotFromRouteCondition notFrom => IsSource(endpoint, notFrom.SourceEndpoint),
        FromRouteCondition from => !IsSource(endpoint, from.SourceEndpoint),
        AndRouteCondition and => ExcludesSource(and.Left, endpoint) || ExcludesSource(and.Right, endpoint),
        OrRouteCondition or => ExcludesSource(or.Left, endpoint) && ExcludesSource(or.Right, endpoint),
        IDescribedRouteCondition => false,
        _ => true
    };

    /// <summary>AND-s two optional conditions; null means "no condition".</summary>
    internal static IRouteCondition? Combine(IRouteCondition? existing, IRouteCondition? added)
        => existing is null ? added
         : added is null ? existing
         : new AndRouteCondition(existing, added);

    /// <summary>The condition as text; a custom <see cref="IRouteCondition"/> is shown by its type name.</summary>
    internal static string Describe(IRouteCondition condition)
        => condition is IDescribedRouteCondition described ? described.Describe() : condition.GetType().Name;
}
