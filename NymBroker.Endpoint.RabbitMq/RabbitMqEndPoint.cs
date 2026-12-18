using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Resilience;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NymBroker.Endpoint.RabbitMq;

public sealed class RabbitMqEndPoint : IEndPointEventDriven, IAsyncDisposable
{
    private static readonly BasicProperties PersistentMessage = new() { Persistent = true };
    private static readonly BasicProperties TransientMessage = new();

    private readonly RabbitMqSettings _settings;
    private readonly ILogger<RabbitMqEndPoint> _logger;
    private readonly RetryPolicy _reconnectPolicy;
    private readonly string _name;

    // The connections: the builder's shared ones (one publishing, one consuming per broker), or the endpoint's own (#138).
    private readonly RabbitMqConnections _connections;
    private readonly bool _ownsConnections;
    private readonly SemaphoreSlim _publishChannelLock = new(1, 1);
    // Held while a delivery is handled and settled, so StopListeningAsync can wait for it and flush the ack batch.
    private readonly SemaphoreSlim _deliveryLock = new(1, 1);

    // The connections this endpoint's channels were last opened on.
    private IConnection? _publishConnection;
    private IConnection? _consumeConnection;
    private IChannel? _publishChannel;

    // Listener state.
    private CancellationTokenSource? _listeningCts;
    private Task? _loop;
    private volatile bool _stopping;
    private RabbitMqSubscription? _subscription;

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
        ValidateSettings(name, settings, mode);

        _name = name;
        Mode = mode;
        _settings = settings;
        _logger = logger;

        _reconnectPolicy = new RetryPolicy(new RetryOptions
        {
            MaxRetryAttempts = int.MaxValue,
            Delay = TimeSpan.FromSeconds(settings.ReconnectDelaySeconds),
            OnRetry = args =>
            {
                _logger.LogWarning("RabbitMQ [{Name}] reconnecting (attempt {Attempt}): {Error}",
                    _name, args.AttemptNumber + 1, args.Exception.Message);
                return ValueTask.CompletedTask;
            }
        });
    }

    public async Task PostAsync(byte[] message, CancellationToken ct = default)
    {
        var channel = await EnsurePublishChannelAsync(ct);
        await PublishAsync(channel, message, ct);
    }

    /// <summary>
    /// Publishes all messages, in order, then waits for all their confirmations, so a batch costs far less than one
    /// <see cref="PostAsync"/> each. Not atomic: if it throws, some messages may have been published.
    /// </summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        var channel = await EnsurePublishChannelAsync(ct);
        var published = new Task[messages.Count];
        for (var i = 0; i < messages.Count; i++)
            published[i] = PublishAsync(channel, messages[i], ct).AsTask();
        await Task.WhenAll(published);
    }

    private ValueTask PublishAsync(IChannel channel, byte[] message, CancellationToken ct)
        => channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: _settings.WriteQueueName,
            mandatory: false,
            basicProperties: _settings.DurablePublish ? PersistentMessage : TransientMessage,
            body: message,
            cancellationToken: ct);

    /// <summary>Dead-letters via <c>BasicNack(requeue: false)</c>, i.e. the queue's dead-letter exchange.</summary>
    public bool UsesNativeDeadLetter => _settings.UseNativeDeadLetter;

    public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        if (string.IsNullOrEmpty(_settings.ReadQueueName))
            throw new InvalidOperationException($"RabbitMQ endpoint '{_name}' has no ReadQueueName configured.");
        if (_loop is not null)
            throw new InvalidOperationException($"RabbitMQ endpoint '{_name}' is already listening.");

        // Our own token: the one passed in is the broker's startup token, which stopping does not cancel.
        _listeningCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = _listeningCts.Token;
        _stopping = false;
        _loop = Task.Run(() => RunListenerAsync(handler, token), CancellationToken.None);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Stops deliveries, waits for the message being handled, acks the pending batch, then closes the consume channel and
    /// waits for the listener loop — so no handler runs after this returns and no handled message is redelivered.
    /// Prefetched messages that were not handled are requeued by RabbitMQ when the channel closes.
    /// </summary>
    public async Task StopListeningAsync()
    {
        if (_loop is null) return;
        _stopping = true;

        var subscription = _subscription;
        await CancelConsumerAsync(subscription);
        _listeningCts?.Cancel();   // the running handler sees the stop; the reconnect loop ends
        await FlushAcksOnStopAsync(subscription);

        await _loop;
        _loop = null;
        _listeningCts?.Dispose();
        _listeningCts = null;

        await CloseConsumeChannelAsync();
    }

    private async Task CancelConsumerAsync(RabbitMqSubscription? subscription)
    {
        if (subscription is not { Channel: { IsOpen: true } channel, ConsumerTag: { } consumerTag }) return;
        try { await channel.BasicCancelAsync(consumerTag); }
        catch (Exception ex) { _logger.LogWarning(ex, "RabbitMQ [{Name}] could not cancel the consumer cleanly", _name); }
    }

    /// <summary>Waits for the message being handled, then acks the pending batch.</summary>
    private async Task FlushAcksOnStopAsync(RabbitMqSubscription? subscription)
    {
        await _deliveryLock.WaitAsync();
        try
        {
            if (subscription is not null) await subscription.FlushAcksAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "RabbitMQ [{Name}] could not ack {Count} handled message(s) on stop; they will be redelivered", _name, subscription?.PendingAcks);
        }
        finally
        {
            _deliveryLock.Release();
        }
    }

    private async Task CloseConsumeChannelAsync()
    {
        if (_subscription is not { Channel: var channel }) return;
        try { await channel.CloseAsync(); }
        catch (Exception ex) { _logger.LogWarning(ex, "RabbitMQ [{Name}] could not close the consume channel cleanly", _name); }
        await channel.DisposeAsync();
        _subscription = null;
    }

    private async Task RunListenerAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken token)
    {
        try
        {
            await _reconnectPolicy.ExecuteAsync(t => new ValueTask(ConsumeUntilLostAsync(handler, token, t)), token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception ex) when (token.IsCancellationRequested)
        {
            // The client may report a call interrupted by the stop as another exception type (e.g. a closed channel).
            _logger.LogDebug(ex, "RabbitMQ [{Name}] listener loop ended while stopping", _name);
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "RabbitMQ [{Name}] listener loop terminated unexpectedly", _name);
        }
    }

    /// <summary>
    /// One subscription: opens the consume channel and consumes until the server closes the channel or cancels the
    /// consumer, then throws so the reconnect policy logs it and subscribes again after its delay.
    /// </summary>
    /// <param name="token">The listener's stop token, passed to handlers.</param>
    /// <param name="attemptToken">The reconnect policy's token for this attempt.</param>
    private async Task ConsumeUntilLostAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken token,
        CancellationToken attemptToken)
    {
        var subscription = await OpenSubscriptionAsync(attemptToken);
        var channel = subscription.Channel;

        var lost = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task OnChannelShutdown(object sender, ShutdownEventArgs args)
        {
            // A lost connection closes the channel too, but the client library recovers both, with the consumer.
            // Subscribing here as well would leave two consumers.
            if (!_stopping && _consumeConnection?.IsOpen == true)
                lost.TrySetResult($"the server closed the channel: {args.ReplyText}");
            return Task.CompletedTask;
        }

        channel.ChannelShutdownAsync += OnChannelShutdown;
        try
        {
            await SubscribeAsync(subscription, handler, lost, token, attemptToken);

            // The policy logs this as a warning and subscribes again after its delay.
            throw new InvalidOperationException(await lost.Task.WaitAsync(attemptToken));
        }
        finally
        {
            channel.ChannelShutdownAsync -= OnChannelShutdown;
        }
    }

    /// <summary>A subscription on a new channel, ready to consume from the declared queue.</summary>
    private async Task<RabbitMqSubscription> OpenSubscriptionAsync(CancellationToken attemptToken)
    {
        var subscription = await ReplaceSubscriptionAsync(attemptToken);
        var channel = subscription.Channel;
        await channel.QueueDeclareAsync(_settings.ReadQueueName, durable: true,
            exclusive: false, autoDelete: false, cancellationToken: attemptToken);
        await channel.BasicQosAsync(0, (ushort)_settings.PrefetchCount, global: false, attemptToken);
        return subscription;
    }

    /// <summary>Starts the consumer; <paramref name="lost"/> is set when the server cancels it or the channel is already closed.</summary>
    private async Task SubscribeAsync(RabbitMqSubscription subscription, Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        TaskCompletionSource<string> lost, CancellationToken token, CancellationToken attemptToken)
    {
        var channel = subscription.Channel;
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, ea) => OnDeliveryAsync(subscription, ea, handler, token);
        consumer.UnregisteredAsync += (_, _) =>
        {
            if (!_stopping) lost.TrySetResult("the server cancelled the consumer");
            return Task.CompletedTask;
        };

        subscription.ConsumerTag = await channel.BasicConsumeAsync(_settings.ReadQueueName, autoAck: false, consumer: consumer, cancellationToken: attemptToken);
        if (!channel.IsOpen && !_stopping && _consumeConnection?.IsOpen == true)
            lost.TrySetResult("the server closed the channel");   // closed before the handler was attached
    }

    private async Task OnDeliveryAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        CancellationToken token)
    {
        await _deliveryLock.WaitAsync(CancellationToken.None);
        try
        {
            await HandleDeliveryAsync(subscription, ea, handler, token);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "RabbitMQ [{Name}] could not settle message {DeliveryTag}; it will be redelivered", _name, ea.DeliveryTag);
        }
        finally
        {
            _deliveryLock.Release();
        }
    }

    // Must be called while holding _deliveryLock.
    private async Task HandleDeliveryAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        CancellationToken token)
    {
        // Already dispatched before the consumer was cancelled or the channel closed: leave it unacked, RabbitMQ
        // requeues it on close (handling it now would run it twice).
        if (_stopping || !subscription.Channel.IsOpen) return;

        ProcessResult result;
        try
        {
            result = await EndpointHandler.InvokeAsync(handler, ea.Body.ToArray(), _logger, _name, token, ea.DeliveryTag);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return;   // the handler stopped because we are stopping: unsettled, requeued when the channel closes
        }

        // Settled with CancellationToken.None: a handled message must be acked even while stopping, or it is redelivered.
        await SettleAsync(subscription, ea, result);
    }

    // Must be called while holding _deliveryLock. A switch expression on purpose: the compiler reports a case it misses,
    // which it does not for a switch statement (#164).
    private Task SettleAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, ProcessResult result) => result switch
    {
        ProcessResult.Completed => subscription.AckAsync(ea.DeliveryTag, AckBatchSize),
        ProcessResult.Retry => RequeueAsync(subscription, ea, result),
        ProcessResult.DeadLetter => DeadLetterAsync(subscription, ea, result)
    };

    // At PrefetchCount at the latest: the server sends nothing more until something is acked, so a larger batch never fills.
    private int AckBatchSize => _settings.PrefetchCount > 0 ? Math.Min(_settings.BatchAckSize, _settings.PrefetchCount) : _settings.BatchAckSize;

    /// <summary>
    /// Requeues the message, unless it already failed after a redelivery: that one is treated as poison and rejected
    /// without requeue, so it dead-letters (if a DLX is configured) instead of looping forever.
    /// </summary>
    private async Task RequeueAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, ProcessResult result)
    {
        await subscription.FlushAcksAsync();   // the successful messages before this one

        var requeue = !(_settings.RejectRedeliveredFailures && ea.Redelivered);
        if (requeue)
            _logger.LogWarning("Message {DeliveryTag} from {Queue} will be redelivered: {Failure}", ea.DeliveryTag, _settings.ReadQueueName, result.FailureText);
        else
            _logger.LogWarning("Message {DeliveryTag} from {Queue} failed again after redelivery; rejecting without requeue (poison message): {Failure}",
                ea.DeliveryTag, _settings.ReadQueueName, result.FailureText);
        await subscription.Channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: requeue, cancellationToken: CancellationToken.None);
    }

    /// <summary>Rejects without requeue: RabbitMQ routes the message to the queue's dead-letter exchange, if one is configured.</summary>
    private async Task DeadLetterAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, ProcessResult result)
    {
        await subscription.FlushAcksAsync();   // the successful messages before this one

        _logger.LogWarning("Message {DeliveryTag} from {Queue} rejected without requeue (dead-lettered if the queue has a DLX): {Failure}",
            ea.DeliveryTag, _settings.ReadQueueName, result.FailureText);
        await subscription.Channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: CancellationToken.None);
    }

    /// <summary>Healthy while the connection is open; reads the connection state only, without a round trip.</summary>
    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult(CheckConnection());

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => CheckConnection();

    /// <summary>Healthy when the endpoint has opened a connection and every connection it uses is open.</summary>
    private IHealthCheckResult CheckConnection()
    {
        IConnection?[] used = [_publishConnection, _consumeConnection];
        return used.Any(static c => c is not null) && used.All(static c => c is null || c.IsOpen)
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy($"RabbitMQ [{_name}] not connected");
    }

    public async ValueTask DisposeAsync()
    {
        await StopListeningAsync();
        if (_publishChannel != null) await _publishChannel.DisposeAsync();
        if (_ownsConnections) await _connections.DisposeAsync();
        _publishChannelLock.Dispose();
        _deliveryLock.Dispose();
    }

    /// <summary>
    /// Disposes the publish channel the server or a lost connection has closed, before it is replaced (#216): dropping
    /// the reference left it undisposed. Must be called while holding <see cref="_publishChannelLock"/>.
    /// </summary>
    private async Task DisposeClosedPublishChannelAsync()
    {
        if (_publishChannel is not { } closed) return;
        _publishChannel = null;
        try
        {
            await closed.DisposeAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "RabbitMQ [{Name}] could not dispose the closed publish channel", _name);
        }
    }

    private async Task<IChannel> EnsurePublishChannelAsync(CancellationToken ct)
    {
        if (_publishChannel?.IsOpen == true) return _publishChannel;

        await _publishChannelLock.WaitAsync(ct);
        try
        {
            if (_publishChannel?.IsOpen == true) return _publishChannel;

            await DisposeClosedPublishChannelAsync();
            var conn = _publishConnection = await _connections.GetAsync(_settings, RabbitMqConnectionRole.Publish, ct);
            _publishChannel = await conn.CreateChannelAsync(
                new CreateChannelOptions(publisherConfirmationsEnabled: _settings.DurablePublish, publisherConfirmationTrackingEnabled: _settings.DurablePublish),
                ct);
            await _publishChannel.QueueDeclareAsync(_settings.WriteQueueName, durable: true,
                exclusive: false, autoDelete: false, cancellationToken: ct);
            return _publishChannel;
        }
        finally
        {
            _publishChannelLock.Release();
        }
    }

    /// <summary>
    /// A new subscription, on a new channel. Waits for a delivery still being handled first, so its settle sees the old channel and
    /// the handler never runs twice at once. The old channel is never reused: closing it requeues what was delivered on it
    /// but not settled, which would otherwise stay unacked for as long as the channel lived.
    /// </summary>
    private async Task<RabbitMqSubscription> ReplaceSubscriptionAsync(CancellationToken ct)
    {
        var old = await DetachSubscriptionAsync(ct);

        // Outside the lock: closing waits for deliveries already queued on the channel, and they wait for the lock.
        if (old is not null)
            await CloseOldChannelAsync(old.Channel);
        return _subscription = new RabbitMqSubscription(await CreateConsumeChannelAsync(ct));
    }

    /// <summary>Takes the subscription away under the delivery lock, after acking what was handled on it.</summary>
    private async Task<RabbitMqSubscription?> DetachSubscriptionAsync(CancellationToken ct)
    {
        await _deliveryLock.WaitAsync(ct);
        try
        {
            var old = _subscription;
            _subscription = null;
            if (old?.Channel.IsOpen == true)
            {
                try { await old.FlushAcksAsync(); }
                catch (Exception ex) { _logger.LogWarning(ex, "RabbitMQ [{Name}] could not ack {Count} handled message(s); they will be redelivered", _name, old.PendingAcks); }
            }
            return old;
        }
        finally
        {
            _deliveryLock.Release();
        }
    }

    /// <summary>
    /// CloseAsync also removes the channel from the client's recovery records; otherwise the next connection recovery
    /// would bring it back with its old consumer, next to the new one.
    /// </summary>
    private async Task CloseOldChannelAsync(IChannel old)
    {
        try { await old.CloseAsync(CancellationToken.None); }
        catch (Exception ex) { _logger.LogDebug(ex, "RabbitMQ [{Name}] closing the old consume channel failed", _name); }
        await old.DisposeAsync();
    }

    private async Task<IChannel> CreateConsumeChannelAsync(CancellationToken ct)
    {
        var conn = _consumeConnection = await _connections.GetAsync(_settings, RabbitMqConnectionRole.Consume, ct);
        var channel = await conn.CreateChannelAsync(cancellationToken: ct);
        // Backstop: RabbitMQ.Client reports exceptions escaping a consumer callback here, not to the caller.
        channel.CallbackExceptionAsync += (_, args) =>
        {
            _logger.LogError(args.Exception, "RabbitMQ [{Name}] consumer callback failed", _name);
            return Task.CompletedTask;
        };
        return channel;
    }

    internal IChannel? ConsumeChannel => _subscription?.Channel;

    /// <summary>The connections this endpoint uses: the builder's shared instance, or its own (tests).</summary>
    internal RabbitMqConnections Connections => _connections;

    /// <summary>The connection the publish channel was opened on (tests).</summary>
    internal IConnection? PublishConnection => _publishConnection;

    internal IChannel? PublishChannel => _publishChannel;

    /// <summary>
    /// Throws for settings the endpoint can't work with. An empty queue name would make RabbitMQ declare a new
    /// server-named queue: posts would be confirmed and routed nowhere, and the listener would consume from an empty
    /// queue, both without an error (#215).
    /// </summary>
    private static void ValidateSettings(string name, RabbitMqSettings settings, EndpointMode mode)
    {
        if (settings.PrefetchCount is < 0 or > ushort.MaxValue)
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': PrefetchCount must be between 0 and {ushort.MaxValue}.");
        // 0 gave the unlimited reconnect policy no delay: a tight loop while the broker is down (#218).
        if (settings.ReconnectDelaySeconds < 1)
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': ReconnectDelaySeconds must be at least 1.");
        if (mode != EndpointMode.ReadOnly && string.IsNullOrWhiteSpace(settings.WriteQueueName))
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': WriteQueueName is required when the endpoint can write (mode {mode}); use EndpointMode.ReadOnly for an endpoint that only consumes.");
        if (mode != EndpointMode.WriteOnly && string.IsNullOrWhiteSpace(settings.ReadQueueName))
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': ReadQueueName is required when the endpoint can read (mode {mode}); use EndpointMode.WriteOnly for an endpoint that only publishes.");
    }

    internal static ConnectionFactory CreateConnectionFactory(RabbitMqSettings settings, string? connectionName = null) => new()
    {
        ClientProvidedName = connectionName,
        HostName = settings.HostName,
        Port = settings.Port,
        UserName = settings.User,
        Password = settings.Password,
        VirtualHost = settings.VirtualHost,
        // AcceptablePolicyErrors stays None: an untrusted, expired or mismatched server certificate fails the connection.
        Ssl = new SslOption
        {
            Enabled = settings.UseTls,
            ServerName = settings.TlsServerName ?? settings.HostName,
            CertPath = settings.ClientCertificatePath ?? string.Empty,
            CertPassphrase = settings.ClientCertificatePassword ?? string.Empty
        }
    };
}
