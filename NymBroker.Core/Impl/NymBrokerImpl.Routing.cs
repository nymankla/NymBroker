using NymBroker.Core.Route;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    /// <summary>Registers a route built by <c>NymBrokerBuilder.AddRoute</c> (replayed from its blueprint).</summary>
    internal void AddRoute(RouteContext route)
    {
        _messageTypeRegistry.Register(route.MessageType);
        _routes = _routes.Add(route);
    }
}
