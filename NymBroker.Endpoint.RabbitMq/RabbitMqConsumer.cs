using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Resilience;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NymBroker.Endpoint.RabbitMq;

/// <summary>
/// Consumes the endpoint's read queue: keeps a subscription open while listening, hands each delivery to the handler and
/// settles it by its result.
/// </summary>
internal sealed class RabbitMqConsumer(string name, RabbitMqSettings settings, RabbitMqConnections connections, ILogger logger) : IAsyncDisposable
{
    private readonly RetryPolicy _reconnectPolicy = new(new RetryOptions
    {
        MaxRetryAttempts = int.MaxValue,
        Delay = TimeSpan.FromSeconds(settings.ReconnectDelaySeconds),
        OnRetry = args =>
        {
            logger.LogWarning("RabbitMQ [{Name}] reconnecting (attempt {Attempt}): {Error}",
                name, args.AttemptNumber + 1, args.Exception.Message);
            return ValueTask.CompletedTask;
        }
    });

    // The locks are never disposed: a stop or a callback that overlaps the endpoint's dispose may still have to release one.

    // Held while a delivery is handled and settled, so StopAsync can wait for it and flush the ack batch.
    private readonly SemaphoreSlim _deliveryLock = new(1, 1);

    // One stop at a time: another one waits for it, then finds its listener stopped.
    private readonly SemaphoreSlim _stopLock = new(1, 1);

    // Makes a start one step for the dispose: it either throws, or the dispose finds its listener.
    private readonly Lock _startLock = new();
    private bool _disposed;

    private IConnection? _connection;
    private volatile Listener? _listener;   // null while not listening
    private RabbitMqSubscription? _subscription;

    /// <summary>The connection the channel was last opened on; null before the first subscription.</summary>
    public IConnection? Connection => _connection;

    /// <summary>For the tests.</summary>
    public IChannel? Channel => _subscription?.Channel;

    /// <summary>Refuses to start again, and stops.</summary>
    public async ValueTask DisposeAsync()
    {
        lock (_startLock) _disposed = true;
        try
        {
            await StopAsync();
        }
        catch (Exception ex)
        {
            // Logged as well: a failure in the cleanup that follows would replace it.
            logger.LogError(ex, "Stopping RabbitMQ endpoint '{Name}' failed while it was being disposed", name);
            throw;
        }
    }

    public Task StartAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        if (string.IsNullOrEmpty(settings.ReadQueueName))
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}' has no ReadQueueName configured.");
        lock (_startLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, typeof(RabbitMqEndPoint));
            if (_listener is not null)
                throw new InvalidOperationException($"RabbitMQ endpoint '{name}' is already listening.");

            // Our own token: the one passed in is the broker's startup token, which stopping does not cancel.
            var listener = new Listener(handler, CancellationTokenSource.CreateLinkedTokenSource(ct));
            listener.Loop = Task.Run(() => RunListenerAsync(listener), CancellationToken.None);
            _listener = listener;   // last: a stop on another thread finds its loop too
        }
        return Task.CompletedTask;
    }

    /// <summary>See <see cref="RabbitMqEndPoint.StopListeningAsync"/>, which this implements.</summary>
    public async Task StopAsync()
    {
        if (_listener is not { } listener) return;

        await _stopLock.WaitAsync();
        try
        {
            // Another stop may have finished first, and the endpoint may even have started again since.
            if (ReferenceEquals(_listener, listener))
                await StopListenerAsync(listener);
        }
        finally
        {
            _stopLock.Release();
        }
    }

    // Must be called while holding _stopLock.
    private async Task StopListenerAsync(Listener listener)
    {
        listener.Stopping = true;

        var subscription = _subscription;
        await CancelConsumerAsync(subscription);
        try
        {
            listener.Cancel();   // the running handler sees the stop; the reconnect loop ends. Throws when a callback of the handler does
        }
        finally
        {
            await EndListenerAsync(listener, subscription);
        }
    }

    /// <summary>Waits for the running handler and the loop, acks what was handled and closes the channel.</summary>
    private async Task EndListenerAsync(Listener listener, RabbitMqSubscription? subscription)
    {
        await FlushAcksOnStopAsync(subscription);

        await listener.Loop;
        try
        {
            await CloseConsumeChannelAsync();
        }
        finally
        {
            _listener = null;   // last: a start before the channel is closed would have its new subscription closed
            listener.Dispose();
        }
    }

    private async Task CancelConsumerAsync(RabbitMqSubscription? subscription)
    {
        if (subscription is not { Channel: { IsOpen: true } channel, ConsumerTag: { } consumerTag }) return;
        try { await channel.BasicCancelAsync(consumerTag); }
        catch (Exception ex) { logger.LogWarning(ex, "RabbitMQ [{Name}] could not cancel the consumer cleanly", name); }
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
            logger.LogWarning(ex, "RabbitMQ [{Name}] could not ack {Count} handled message(s) on stop; they will be redelivered", name, subscription?.PendingAcks);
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
        catch (Exception ex) { logger.LogWarning(ex, "RabbitMQ [{Name}] could not close the consume channel cleanly", name); }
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
            logger.LogDebug(ex, "RabbitMQ [{Name}] listener loop ended while stopping", name);
        }
        catch (Exception ex)
        {
            logger.LogCritical(ex, "RabbitMQ [{Name}] listener loop terminated unexpectedly", name);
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
            if (!listener.Stopping && _connection?.IsOpen == true)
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
        await channel.QueueDeclareAsync(settings.ReadQueueName, durable: true,
            exclusive: false, autoDelete: false, cancellationToken: attemptToken);
        await channel.BasicQosAsync(0, (ushort)settings.PrefetchCount, global: false, attemptToken);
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

        subscription.ConsumerTag = await channel.BasicConsumeAsync(settings.ReadQueueName, autoAck: false, consumer: consumer, cancellationToken: attemptToken);
        if (!channel.IsOpen && !listener.Stopping && _connection?.IsOpen == true)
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
            logger.LogError(ex, "RabbitMQ [{Name}] could not settle message {DeliveryTag}; it will be redelivered", name, ea.DeliveryTag);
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
            result = await EndpointHandler.InvokeAsync(listener.Handler, ea.Body.ToArray(), logger, name, listener.Token, ea.DeliveryTag);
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
            logger.LogWarning(ex, "RabbitMQ [{Name}] could not ack {Count} handled message(s) after a pause; they are acked with the next batch or redelivered",
                name, subscription.PendingAcks);
        }
    }

    // At PrefetchCount at the latest: the server sends nothing more until something is acked, so a larger batch never fills.
    private int AckBatchSize => settings.PrefetchCount > 0 ? Math.Min(settings.BatchAckSize, settings.PrefetchCount) : settings.BatchAckSize;

    /// <summary>
    /// Requeues the message, unless it already failed after a redelivery: that one is treated as poison and rejected
    /// without requeue, so it dead-letters (if a DLX is configured) instead of looping forever.
    /// </summary>
    private async Task RequeueAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, ProcessResult result)
    {
        await subscription.FlushAcksAsync();   // the successful messages before this one

        var requeue = !(settings.RejectRedeliveredFailures && ea.Redelivered);
        if (requeue)
            logger.LogWarning("Message {DeliveryTag} from {Queue} will be redelivered: {Failure}", ea.DeliveryTag, settings.ReadQueueName, result.FailureText);
        else
            logger.LogWarning("Message {DeliveryTag} from {Queue} failed again after redelivery; rejecting without requeue (poison message): {Failure}",
                ea.DeliveryTag, settings.ReadQueueName, result.FailureText);
        await subscription.Channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: requeue, cancellationToken: CancellationToken.None);
    }

    /// <summary>Rejects without requeue: RabbitMQ routes the message to the queue's dead-letter exchange, if one is configured.</summary>
    private async Task DeadLetterAsync(RabbitMqSubscription subscription, BasicDeliverEventArgs ea, ProcessResult result)
    {
        await subscription.FlushAcksAsync();   // the successful messages before this one

        logger.LogWarning("Message {DeliveryTag} from {Queue} rejected without requeue (dead-lettered if the queue has a DLX): {Failure}",
            ea.DeliveryTag, settings.ReadQueueName, result.FailureText);
        await subscription.Channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: CancellationToken.None);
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
                catch (Exception ex) { logger.LogWarning(ex, "RabbitMQ [{Name}] could not ack {Count} handled message(s); they will be redelivered", name, old.PendingAcks); }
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
        catch (Exception ex) { logger.LogDebug(ex, "RabbitMQ [{Name}] closing the old consume channel failed", name); }
        await old.DisposeAsync();
    }

    private async Task<IChannel> CreateConsumeChannelAsync(CancellationToken ct)
    {
        var conn = _connection = await connections.GetAsync(settings, RabbitMqConnectionRole.Consume, ct);
        var channel = await conn.CreateChannelAsync(cancellationToken: ct);
        // Backstop: RabbitMQ.Client reports exceptions escaping a consumer callback here, not to the caller.
        channel.CallbackExceptionAsync += (_, args) =>
        {
            logger.LogError(args.Exception, "RabbitMQ [{Name}] consumer callback failed", name);
            return Task.CompletedTask;
        };
        return channel;
    }

    /// <summary>
    /// One run of the listener, from <see cref="StartAsync"/> to <see cref="StopAsync"/>. The delivery and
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
