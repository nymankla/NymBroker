using NymBroker.Core.Route;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    /// <summary>Registers a route built by <c>NymBrokerBuilder.AddRoute</c> (replayed from its blueprint).</summary>
    internal void AddRoute(RouteContext route)
    {
        // A plain RouteContext is copied, so an app that kept the instance (a factory route) can't change it after
        // StartAsync validated it (#248). A subclass is kept: its Evaluate may read its own state.
        if (route.GetType() == typeof(RouteContext))
            route = new RouteContext
            {
                MessageType = route.MessageType,
                DestinationEndpoint = route.DestinationEndpoint,
                SourceEndpoint = route.SourceEndpoint,
                ExcludedSourceEndpoint = route.ExcludedSourceEndpoint,
                Condition = route.Condition
            };

        _messageTypeRegistry.Register(route.MessageType);
        _routes = _routes.Add(route);
    }
}
