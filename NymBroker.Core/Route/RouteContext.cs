using System.Text.Json;
using NymBroker.Core.Message;

namespace NymBroker.Core.Route;

/// <summary>
/// One route: the message type, destination, source filter and condition it matches on. Subclass it and override
/// <see cref="Evaluate"/> for custom logic. The broker copies a plain <see cref="RouteContext"/> when the route is
/// registered, but uses a subclass as it is, so don't change a subclass instance after <c>AddRoute</c>.
/// </summary>
public class RouteContext
{
    /// <summary>Message type this route applies to. Use <see cref="IAnyMessage"/> to match all types.</summary>
    public Type MessageType { get; set; } = typeof(IAnyMessage);

    public string DestinationEndpoint { get; set; } = string.Empty;

    /// <summary>When set, only matches messages that arrived from this source endpoint.</summary>
    public string? SourceEndpoint { get; set; }

    /// <summary>When set, excludes messages that arrived from this source endpoint.</summary>
    public string? ExcludedSourceEndpoint { get; set; }

    /// <summary>Optional predicate evaluated against the message payload element.</summary>
    public IRouteCondition? Condition { get; set; }

    public virtual bool Evaluate(Type messageType, IMessageContext context, JsonElement messageElement)
        => MatchesType(messageType)
           && MatchesSource(context.Address?.From)
           && (Condition == null || Condition.Evaluate(context, messageElement));

    private bool MatchesType(Type messageType) => MessageType == typeof(IAnyMessage) || MessageType == messageType;

    /// <summary>
    /// True when no message received on <paramref name="endpoint"/> can match, whatever its payload, so a copy this
    /// route sends there is not routed again (#242). A subclass counts as excluding it: its Evaluate may check the source.
    /// </summary>
    internal bool ExcludesSource(string endpoint)
        => GetType() != typeof(RouteContext) || !MatchesSource(endpoint) || RouteConditions.ExcludesSource(Condition, endpoint);

    /// <summary>The source filter: <see cref="SourceEndpoint"/> must match, <see cref="ExcludedSourceEndpoint"/> must not.</summary>
    private bool MatchesSource(string? from)
        => (SourceEndpoint == null || RouteConditions.IsSource(from, SourceEndpoint))
           && (ExcludedSourceEndpoint == null || !RouteConditions.IsSource(from, ExcludedSourceEndpoint));
}
