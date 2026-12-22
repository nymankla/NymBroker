using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.PubSub;
using NymBroker.Core.Route;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;

namespace NymBroker.Tests;

/// <summary>A broker built by hand, without the DI builder; consumers and subscribers are resolved from <c>services</c>.</summary>
internal static class TestBroker
{
    public static NymBrokerImpl Create(IServiceProvider services, ILogger<NymBrokerImpl>? logger = null,
        MessageSerializerJson? serializer = null, ICompressor? compressor = null, TimeProvider? timeProvider = null)
    {
        var scopes = services.GetRequiredService<IServiceScopeFactory>();
        return new NymBrokerImpl(
            serializer ?? new MessageSerializerJson(),
            new AggregatorImpl(NullLogger<AggregatorImpl>.Instance),
            new MessageTypeRegistry(),
            new ConsumerDispatcher(scopes, NullLogger<ConsumerDispatcher>.Instance),
            new SubscriberDispatcher(scopes, NullLogger<SubscriberDispatcher>.Instance),
            logger ?? NullLogger<NymBrokerImpl>.Instance,
            compressor: compressor,
            timeProvider: timeProvider);
    }

    /// <summary>Adds a route as <c>NymBrokerBuilder.AddRoute</c> does: built by <see cref="RouteBuilder{T}"/>, then registered.</summary>
    public static RouteContext AddRoute<T>(this NymBrokerImpl broker, Action<IRouteBuilder<T>> configure) where T : class
        => broker.AddRoute(new RouteBuilder<T>(), configure);

    /// <summary>Adds a route for any message type, as <c>NymBrokerBuilder.AddRoute(configure)</c> does.</summary>
    public static RouteContext AddRoute(this NymBrokerImpl broker, Action<IRouteBuilder<IAnyMessage>> configure)
        => broker.AddRoute(new RouteBuilder<IAnyMessage>(), configure);

    /// <summary>Adds a route with a custom <see cref="RouteContext"/>, as <c>NymBrokerBuilder.AddRoute(factory, configure)</c> does.</summary>
    public static RouteContext AddRoute(this NymBrokerImpl broker, Func<RouteContext> factory, Action<IRouteBuilder<IAnyMessage>> configure)
        => broker.AddRoute(new RouteBuilder<IAnyMessage>(factory), configure);

    private static RouteContext AddRoute<T>(this NymBrokerImpl broker, RouteBuilder<T> builder, Action<IRouteBuilder<T>> configure) where T : class
    {
        configure(builder);
        var route = builder.Build();
        broker.AddRoute(route);
        return route;
    }
}
