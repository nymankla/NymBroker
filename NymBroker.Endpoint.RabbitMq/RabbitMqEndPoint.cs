using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Shared;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace NymBroker.Endpoint.RabbitMq;

public sealed class RabbitMqEndPoint : IEndPointEventDriven, IAsyncDisposable
{
    private readonly RabbitMqSettings _settings;
    private readonly string _name;

    // The connections: the builder's shared ones (one publishing, one consuming per broker), or the endpoint's own (#138).
    private readonly RabbitMqConnections _connections;
    private readonly bool _ownsConnections;
    private readonly RabbitMqPublisher _publisher;
    private readonly RabbitMqConsumer _consumer;
    private readonly ListenerHandlers _handlers;

    public EndpointMode Mode { get; }

    /// <summary>Creates the endpoint with a connection of its own (named <c>NymBroker {name}</c>) for publishing and consuming.</summary>
    public RabbitMqEndPoint(string name, RabbitMqSettings settings, ILogger<RabbitMqEndPoint> logger, EndpointMode mode = EndpointMode.ReadWrite)
        : this(name, settings, logger, mode, new RabbitMqConnections(logger, _ => $"NymBroker {name}", separateRoles: false), ownsConnections: true)
    {
    }

    /// <summary>
    /// Creates the endpoint on <paramref name="connections"/>; <c>AddRabbitMqEndPoint</c> passes the container's shared
    /// instance, which owns and disposes the connections.
    /// </summary>
    internal RabbitMqEndPoint(string name, RabbitMqSettings settings, ILogger<RabbitMqEndPoint> logger, EndpointMode mode,
        RabbitMqConnections connections) : this(name, settings, logger, mode, connections, ownsConnections: false)
    {
    }

    private RabbitMqEndPoint(string name, RabbitMqSettings settings, ILogger<RabbitMqEndPoint> logger, EndpointMode mode,
        RabbitMqConnections connections, bool ownsConnections)
    {
        _connections = connections;
        _ownsConnections = ownsConnections;
        settings.Validate(name, mode);

        _name = name;
        Mode = mode;
        _settings = settings;
        _publisher = new RabbitMqPublisher(name, settings, connections, logger);
        _handlers = new ListenerHandlers(name, logger);
        _consumer = new RabbitMqConsumer(name, settings, connections, logger);
    }

    /// <summary>Dead-letters via <c>BasicNack(requeue: false)</c>, i.e. the queue's dead-letter exchange.</summary>
    public bool UsesNativeDeadLetter => _settings.UseNativeDeadLetter;

    public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
        => _consumer.StartAsync(_handlers.Mark(handler), ct);

    /// <summary>
    /// Stops deliveries, waits for the message being handled, acks the pending batch, then closes the consume channel and
    /// waits for the listener loop — so no handler runs after this returns and no handled message is redelivered.
    /// Prefetched messages that were not handled are requeued by RabbitMQ when the channel closes. Called by one of this endpoint's
    /// handlers it returns after 3 seconds at the latest, and the stop goes on in the background.
    /// </summary>
    public Task StopListeningAsync() => _handlers.StopAsync(_consumer.StopAsync);

    public Task PostAsync(byte[] message, CancellationToken ct = default) => _publisher.PostAsync(message, ct);

    /// <summary>
    /// Publishes all messages, in order, then waits for all their confirmations, so a batch costs far less than one
    /// <see cref="PostAsync"/> each. Not atomic: if it throws, some messages may have been published.
    /// </summary>
    public Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default) => _publisher.PostBatchAsync(messages, ct);

    /// <summary>Healthy while the connection is open; reads the connection state only, without a round trip.</summary>
    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult(CheckConnection());

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => CheckConnection();

    /// <summary>Healthy when the endpoint has opened a connection and every connection it uses is open.</summary>
    private IHealthCheckResult CheckConnection()
    {
        IConnection?[] used = [_publisher.Connection, _consumer.Connection];
        return used.Any(static c => c is not null) && used.All(static c => c is null || c.IsOpen)
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy($"RabbitMQ [{_name}] not connected");
    }

    public async ValueTask DisposeAsync()
    {
        // Disposed in reverse order, also when stopping the consumer fails.
        await using var connections = _ownsConnections ? _connections : null;
        await using var publisher = _publisher;
        await _consumer.DisposeAsync();
    }

    internal IChannel? ConsumeChannel => _consumer.Channel;

    /// <summary>The connections this endpoint uses: the builder's shared instance, or its own (tests).</summary>
    internal RabbitMqConnections Connections => _connections;

    /// <summary>The connection the publish channel was opened on (tests).</summary>
    internal IConnection? PublishConnection => _publisher.Connection;

    internal IChannel? PublishChannel => _publisher.Channel;
}
