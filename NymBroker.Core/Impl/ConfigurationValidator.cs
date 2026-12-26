using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Route;

namespace NymBroker.Core.Impl;

/// <summary>Checks a broker's configuration when it starts.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class ConfigurationValidator(BrokerComponents parts, ILogger logger)
{
    /// <summary>Checks that every endpoint the configuration names exists and can be used that way; throws otherwise.</summary>
    public void Validate()
    {
        foreach (var route in parts.Router.Routes)
            ValidateTarget(route.DestinationEndpoint, "Route target");

        foreach (var topic in parts.Router.Topics)
            foreach (var epName in topic.SubscriberEndpoints)
                ValidateTarget(epName, $"Topic '{topic.TopicName}' target");

        if (parts.Endpoints.DeadLetterName != null)
            ValidateTarget(parts.Endpoints.DeadLetterName, "Dead letter endpoint");

        foreach (var tapName in parts.WireTaps.EndpointNames)
            ValidateTarget(tapName, "Wire tap endpoint");

        foreach (var outName in parts.Sender.TransformedEndpoints)
        {
            ValidateTarget(outName, "Output transformer endpoint");
            ValidateOutputTransformerNotReadBack(outName);
        }

        WarnAboutRoutingLoops();
    }

    /// <summary>
    /// Warns about a route or topic that sends to an endpoint the broker listens on without excluding messages received
    /// there: if the endpoint reads back what is sent to it, every copy is routed again, without end (#242). A warning,
    /// not an error: the broker can't see whether an endpoint reads back (a File endpoint reads another folder by
    /// default), nor whether a custom condition or <see cref="RouteContext"/> subclass checks the source.
    /// </summary>
    private void WarnAboutRoutingLoops()
    {
        foreach (var route in parts.Router.Routes.Where(r => ReadsBack(r.DestinationEndpoint) && !r.ExcludesSource(r.DestinationEndpoint)))
            WarnAboutRoutingLoop("The route", route.DestinationEndpoint);

        foreach (var topic in parts.Router.Topics)
            foreach (var name in topic.SubscriberEndpoints.Where(n => ReadsBack(n) && !RouteConditions.ExcludesSource(topic.Condition, n)))
                WarnAboutRoutingLoop($"Topic '{topic.TopicName}'", name);

        bool ReadsBack(string endpoint) => EndpointListeners.IsListenedOn(parts.Endpoints[endpoint]);
    }

    private void WarnAboutRoutingLoop(string sender, string endpoint)
        => logger.LogWarning(
            "{Sender} sends to '{Endpoint}', which the broker also listens on, and doesn't exclude messages received there: if the endpoint reads back what is sent to it, each copy is routed again without end. Add WhenFrom with the source endpoint or WhenNotFrom(\"{Endpoint}\"), or make '{Endpoint}' WriteOnly if the broker doesn't need to read it",
            sender, endpoint, endpoint, endpoint);

    // The broker would read back the transformed bytes and could not decode them.
    private void ValidateOutputTransformerNotReadBack(string outName)
    {
        if (EndpointListeners.IsListenedOn(parts.Endpoints[outName])
            && !parts.Decoder.HasGlobalTransformer && !parts.Decoder.HasTransformer(outName))
            throw new InvalidOperationException(
                $"Endpoint '{outName}' has an output transformer and the broker also listens on it. Make it WriteOnly, or add an input transformer that reads the transformed format.");
    }

    // A missing target would only show up when the first message is lost, so fail at startup instead.
    private void ValidateTarget(string name, string what)
    {
        if (!parts.Endpoints.TryGetValue(name, out var endpoint))
            throw new InvalidOperationException($"{what} '{name}' is not a registered endpoint.");
        if (endpoint.Mode == EndpointMode.ReadOnly)
            throw new InvalidOperationException(
                $"{what} '{name}' is read-only and cannot receive messages.");
    }
}
