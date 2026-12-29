using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Resilience;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NymBroker.Endpoint.RabbitMq;

public sealed class RabbitMqEndPoint : IEndPointEventDriven, IAsyncDisposable
{
    private readonly RabbitMqSettings _settings;
    private readonly ILogger<RabbitMqEndPoint> _logger;
    private readonly RetryPolicy _reconnectPolicy;
    private readonly string _name;

    // The connections: the builder's shared ones (one publishing, one consuming per broker), or the endpoint's own (#138).
    private readonly RabbitMqConnections _connections;
    private readonly bool _ownsConnections;
    private readonly RabbitMqPublisher _publisher;
    // Held while a delivery is handled and settled, so StopListeningAsync can wait for it and flush the ack batch.
    private readonly SemaphoreSlim _deliveryLock = new(1, 1);

    /// <summary>The connection the consume channel was last opened on.</summary>
    private IConnection? _consumeConnection;

    private volatile Listener? _listener;   // null while not listening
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
        _publisher = new RabbitMqPublisher(name, settings, connections, logger);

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

    /// <summary>Dead-letters via <c>BasicNack(requeue: false)</c>, i.e. the queue's dead-letter exchange.</summary>
    public bool UsesNativeDeadLetter => _settings.UseNativeDeadLetter;

    public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        if (string.IsNullOrEmpty(_settings.ReadQueueName))
            throw new InvalidOperationException($"RabbitMQ endpoint '{_name}' has no ReadQueueName configured.");
        if (_listener is not null)
            throw new InvalidOperationException($"RabbitMQ endpoint '{_name}' is already listening.");

        // Our own token: the one passed in is the broker's startup token, which stopping does not cancel.
        var listener = new Listener(handler, CancellationTokenSource.CreateLinkedTokenSource(ct));
        listener.Loop = Task.Run(() => RunListenerAsync(listener), CancellationToken.None);
        _listener = listener;   // last: a stop on another thread finds its loop too
        return Task.CompletedTask;
    }

    /// <summary>
    /// Stops deliveries, waits for the message being handled, acks the pending batch, then closes the consume channel and
    /// waits for the listener loop — so no handler runs after this returns and no handled message is redelivered.
    /// Prefetched messages that were not handled are requeued by RabbitMQ when the channel closes.
    /// </summary>
    public async Task StopListeningAsync()
    {
        if (_listener is not { } listener) return;
        listener.Stopping = true;

        var subscription = _subscription;
        await CancelConsumerAsync(subscription);
        listener.Cancel();   // the running handler sees the stop; the reconnect loop ends
        await FlushAcksOnStopAsync(subscription);

        await listener.Loop;
        _listener = null;
        listener.Dispose();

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
            subscription?.Dispose();   // no idle flush any more: this one is final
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

    private async Task RunListenerAsync(Listener listener)
    {
        var token = listener.Token;
        try
        {
            await _reconnectPolicy.ExecuteAsync(t => new ValueTask(ConsumeUntilLostAsync(listener, t)), token);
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
    /// <param name="attemptToken">The reconnect policy's token for this attempt.</param>
    private async Task ConsumeUntilLostAsync(Listener listener, CancellationToken attemptToken)
    {
        var subscription = await OpenSubscriptionAsync(attemptToken);
        var channel = subscription.Channel;

        var lost = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task OnChannelShutdown(object sender, ShutdownEventArgs args)
        {
            // A lost connection closes the channel too, but the client library recovers both, with the consumer.
            // Subscribing here as well would leave two consumers.
            if (!listener.Stopping && _consumeConnection?.IsOpen == true)
                lost.TrySetResult($"the server closed the channel: {args.ReplyText}");
            return Task.CompletedTask;
        }

        channel.ChannelShutdownAsync += OnChannelShutdown;
        try
        {
            await SubscribeAsync(subscription, listener, lost, attemptToken);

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
    private async Task SubscribeAsync(RabbitMqSubscription subscription, Listener listener, TaskCompletionSource<string> lost,
        CancellationToken attemptToken)
    {
        var channel = subscription.Channel;
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, ea) => OnDeliveryAsync(subscription, ea, listener);
        consumer.UnregisteredAsync += (_, _) =>
        {
            if (!listener.Stopping) lost.TrySetResult("the server cancelled the consumer");
            return Task.CompletedTask;
        };

        subscription.ConsumerTag = await channel.BasicConsumeAsync(_settings.ReadQueueName, autoAck: false, consumer: consumer, cancellationToken: attemptToken);
        if (!channel.IsOpen && !listener.Stopping && _consumeConnection?.IsOpen == true)
            lost.TrySetResult("the server closed the channel");   // closed before the handler was attached
    }

    private async Task OnDeliveryAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, Listener listener)
    {
        await _deliveryLock.WaitAsync(CancellationToken.None);
        try
        {
            await HandleDeliveryAsync(subscription, ea, listener);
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
    private async Task HandleDeliveryAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, Listener listener)
    {
        // Already dispatched before the consumer was cancelled or the channel closed: leave it unacked, RabbitMQ
        // requeues it on close (handling it now would run it twice).
        if (listener.Stopping || !subscription.Channel.IsOpen) return;

        ProcessResult result;
        try
        {
            result = await EndpointHandler.InvokeAsync(listener.Handler, ea.Body.ToArray(), _logger, _name, listener.Token, ea.DeliveryTag);
        }
        catch (OperationCanceledException) when (listener.Token.IsCancellationRequested)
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
        ProcessResult.Completed => AckAsync(subscription, ea),
        ProcessResult.Retry => RequeueAsync(subscription, ea, result),
        ProcessResult.DeadLetter => DeadLetterAsync(subscription, ea, result)
    };

    /// <summary>How long a partial ack batch waits for more messages before it is sent anyway (#214).</summary>
    internal static readonly TimeSpan IdleAckFlush = TimeSpan.FromSeconds(1);

    // Must be called while holding _deliveryLock.
    private async Task AckAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea)
    {
        await subscription.AckAsync(ea.DeliveryTag, AckBatchSize);
        if (subscription.PendingAcks > 0)
            subscription.FlushWhenIdle(IdleAckFlush, () => FlushIdleAcksAsync(subscription));
    }

    /// <summary>
    /// Sends a partial ack batch once traffic has paused: otherwise the last messages before a pause stayed unacked
    /// until the batch filled, and were handled again if the channel dropped meanwhile (#214).
    /// </summary>
    private async Task FlushIdleAcksAsync(RabbitMqSubscription subscription)
    {
        try
        {
            await _deliveryLock.WaitAsync();
            try
            {
                // A replaced or stopped subscription has already been flushed, and its channel closed.
                if (_listener is { Stopping: false } && ReferenceEquals(_subscription, subscription) && subscription.Channel.IsOpen)
                    await subscription.FlushAcksAsync();
            }
            finally
            {
                _deliveryLock.Release();
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "RabbitMQ [{Name}] could not ack {Count} handled message(s) after a pause; they are acked with the next batch or redelivered",
                _name, subscription.PendingAcks);
        }
    }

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
        IConnection?[] used = [_publisher.Connection, _consumeConnection];
        return used.Any(static c => c is not null) && used.All(static c => c is null || c.IsOpen)
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy($"RabbitMQ [{_name}] not connected");
    }

    public async ValueTask DisposeAsync()
    {
        await StopListeningAsync();
        await _publisher.DisposeAsync();
        if (_ownsConnections) await _connections.DisposeAsync();
        _deliveryLock.Dispose();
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
            old?.Dispose();   // its idle flush: the flush below is its last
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
    internal IConnection? PublishConnection => _publisher.Connection;

    internal IChannel? PublishChannel => _publisher.Channel;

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

    /// <summary>
    /// One run of the listener, from <see cref="StartListeningAsync"/> to <see cref="StopListeningAsync"/>. The delivery and
    /// channel callbacks keep the run they belong to, so one that comes late never sees the state of the next.
    /// </summary>
    private sealed class Listener(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationTokenSource cancellation) : IDisposable
    {
        private volatile bool _stopping;

        public Func<byte[], CancellationToken, Task<ProcessResult>> Handler { get; } = handler;

        /// <summary>Cancelled when the listener stops; passed to the handler. Kept here, because it is read after the dispose too.</summary>
        public CancellationToken Token { get; } = cancellation.Token;

        public Task Loop { get; set; } = Task.CompletedTask;

        /// <summary>The stop has begun: a closed channel is no longer a loss, and no further delivery is handled.</summary>
        public bool Stopping { get => _stopping; set => _stopping = value; }

        public void Cancel() => cancellation.Cancel();

        public void Dispose() => cancellation.Dispose();
    }
}
