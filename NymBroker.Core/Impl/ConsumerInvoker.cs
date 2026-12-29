using Microsoft.Extensions.Logging;
using NymBroker.Core.Consume;
using NymBroker.Core.Message;
using NymBroker.Core.Resilience;

namespace NymBroker.Core.Impl;

/// <summary>Raised by the broker when a consumer passes its <see cref="ConsumerOptions.Timeout"/>; settled with reason <c>ConsumerTimedOut</c>.</summary>
internal sealed class ConsumerTimeoutException(string message, Exception innerException) : TimeoutException(message, innerException);

/// <summary>Calls a message type's consumer, through the circuit breaker, limits and timeout it was registered with.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed partial class ConsumerInvoker(ConsumerDispatcher consumers, ILogger logger)
{
    /// <summary>
    /// How long a stop waits for a running consumer that has a timeout, after cancelling its token: long enough to finish
    /// or clean up, so the message is settled instead of redelivered. Settable for the tests.
    /// </summary>
    public TimeSpan StopGrace { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>The consumer of each message type that has one.</summary>
    public IEnumerable<RegisteredConsumer> Registrations => consumers.Registrations;

    /// <summary>The consumer registered for exactly <paramref name="messageType"/>, or null.</summary>
    public RegisteredConsumer? Find(Type messageType) => consumers.Find(messageType);

    /// <summary>Registers the consumer of a message type (configuration time).</summary>
    /// <param name="call">Calls the consumer; null = a call built by reflection.</param>
    public void Register(Type messageType, string serviceKey, ConsumerSettings settings, ConsumerCall? call)
        => consumers.Register(new RegisteredConsumer(messageType, serviceKey, call, settings.RetryOnFailure, ResilienceOf(serviceKey, settings)));

    /// <summary>The consumer's timeout, breaker and limits. Created once per consumer and broker, so its message types share their state.</summary>
    private ConsumerResilience ResilienceOf(string serviceKey, ConsumerSettings settings)
    {
        if (!settings.HasResilience) return ConsumerResilience.None;
        var sameConsumer = consumers.Registrations.FirstOrDefault(c => c.ServiceKey == serviceKey && c.Resilience != ConsumerResilience.None);
        return sameConsumer?.Resilience ?? CreateResilience(serviceKey, settings);
    }

    private ConsumerResilience CreateResilience(string consumer, ConsumerSettings settings)
    {
        CircuitBreaker? breaker = null;
        if (settings.CircuitBreaker is { } options)
            breaker = new CircuitBreaker(options, consumer) { StateChanged = state => LogCircuitStateChanged(consumer, state, options.BreakDuration) };
        return new ConsumerResilience(settings.Timeout, breaker,
            ThrottleGate.For("consumer", consumer, settings.RateLimit, settings.ConcurrencyLimit));
    }

    /// <summary>
    /// Calls the consumer through its circuit breaker, then its limits, then within its timeout, as far as it has them.
    /// While the circuit is open or a limit is reached the message waits here (backpressure) rather than failing: a Retry
    /// would be redelivered at once and use up its delivery count. Only the stop token's cancellation ends a wait; the
    /// timeout counts only the call itself.
    /// </summary>
    public async Task InvokeAsync(RegisteredConsumer consumer, object message, IMessageContext context, CancellationToken ct)
    {
        if (ReferenceEquals(consumer.Resilience, ConsumerResilience.None))
            await consumers.DispatchAsync(consumer, message, context, ct);
        else if (consumer.Resilience.Breaker is { } breaker)
            await DispatchThroughBreakerAsync(breaker, consumer, message, context, ct);
        else
            await DispatchThrottledAsync(consumer, message, context, ct);
    }

    private async Task DispatchThroughBreakerAsync(CircuitBreaker breaker, RegisteredConsumer consumer, object message, IMessageContext context, CancellationToken ct)
    {
        var (permit, waited) = await breaker.WaitForPermitAsync(ct);
        if (waited) LogReleasedByCircuit(consumer.ServiceKey, consumer.MessageType.Name);
        try
        {
            await DispatchThrottledAsync(consumer, message, context, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            breaker.RecordIgnored(permit);   // a shutdown says nothing about the downstream
            throw;
        }
        catch (Exception ex)
        {
            breaker.RecordException(permit, ex);
            throw;
        }
        breaker.RecordSuccess(permit);
    }

    /// <summary>
    /// Waits for a concurrency slot and a rate permit, then calls the consumer. The slot is freed when the broker is done
    /// with the call, so a timed-out call that keeps running in the background no longer counts.
    /// </summary>
    private async Task DispatchThrottledAsync(RegisteredConsumer consumer, object message, IMessageContext context, CancellationToken ct)
    {
        if (consumer.Resilience.Throttle is not { } throttle)
        {
            await DispatchWithinTimeoutAsync(consumer, message, context, ct);
            return;
        }
        using var lease = await throttle.EnterAsync(1, ct);
        await DispatchWithinTimeoutAsync(consumer, message, context, ct);
    }

    /// <summary>
    /// The consumer's token is cancelled at the timeout and at a stop. The broker stops waiting at once at the timeout and
    /// after <see cref="StopGrace"/> at a stop, so a consumer that ignores its token cannot hold the listener; its
    /// task is observed and what it does later is logged.
    /// </summary>
    private async Task DispatchWithinTimeoutAsync(RegisteredConsumer consumer, object message, IMessageContext context, CancellationToken ct)
    {
        if (consumer.Resilience.Timeout is not { } timeout)
        {
            await consumers.DispatchAsync(consumer, message, context, ct);
            return;
        }

        using var timeoutCts = new CancellationTokenSource(timeout);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timeoutCts.Token);
        using var stopWaiting = CancellationTokenSource.CreateLinkedTokenSource(timeoutCts.Token);
        using var graceOnStop = ct.Register(() => stopWaiting.CancelAfter(StopGrace));
        var call = consumers.DispatchAsync(consumer, message, context, linked.Token);
        try
        {
            await call.WaitAsync(stopWaiting.Token);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Otherwise the consumer itself ended cancelled within the grace.
            if (stopWaiting.IsCancellationRequested) ObserveAbandonedCall(call, consumer.ServiceKey, consumer.MessageType, "shutdown");
            throw;
        }
        catch (OperationCanceledException ex) when (timeoutCts.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            ObserveAbandonedCall(call, consumer.ServiceKey, consumer.MessageType, "timeout");
            ResilienceDiagnostics.ConsumerTimeouts.Add(1, new KeyValuePair<string, object?>("consumer", consumer.ServiceKey));
            throw new ConsumerTimeoutException($"Consumer '{consumer.ServiceKey}' did not finish within its timeout of {timeout}.", ex);
        }
    }

    private void ObserveAbandonedCall(Task call, string consumer, Type messageType, string reason)
        => _ = call.ContinueWith(t => LogAbandonedCallEnded(t, consumer, messageType, reason),
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

    private void LogAbandonedCallEnded(Task call, string consumer, Type messageType, string reason)
    {
        if (call.IsFaulted)
            logger.LogWarning(call.Exception.GetBaseException(),
                "Consumer '{Consumer}' failed after {Reason} stopped the broker waiting for message type {MessageType}", consumer, reason, messageType.Name);
        else
            logger.LogDebug("Consumer '{Consumer}' ended {Outcome} after {Reason} stopped the broker waiting for message type {MessageType}",
                consumer, call.IsCanceled ? "cancelled" : "successfully", reason, messageType.Name);
    }

    private void LogCircuitStateChanged(string consumer, CircuitState state, TimeSpan breakDuration)
    {
        switch (state)
        {
            case CircuitState.Open:
                logger.LogWarning("Circuit of consumer '{Consumer}' opened: its messages are held for {BreakDuration} before one is tried again", consumer, breakDuration);
                break;
            case CircuitState.HalfOpen:
                logger.LogInformation("Circuit of consumer '{Consumer}' is half-open: trying one message", consumer);
                break;
            default:
                logger.LogInformation("Circuit of consumer '{Consumer}' closed: its messages flow again", consumer);
                break;
        }
    }

    [LoggerMessage(LogLevel.Debug, "Message type {MessageType} for consumer '{Consumer}' was held by its open circuit and is now let through")]
    private partial void LogReleasedByCircuit(string consumer, string messageType);
}
