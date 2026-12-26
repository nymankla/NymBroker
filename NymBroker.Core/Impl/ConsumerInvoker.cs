using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Consume;
using NymBroker.Core.Message;
using NymBroker.Core.Resilience;

namespace NymBroker.Core.Impl;

/// <summary>A consumer's timeout and circuit breaker (#134) and its rate and concurrency limit (#136), shared by every message type it consumes.</summary>
internal sealed record ConsumerResilience(string Consumer, TimeSpan? Timeout, CircuitBreaker? Breaker, ThrottleGate? Throttle = null);

/// <summary>Raised by the broker when a consumer passes its <see cref="ConsumerOptions.Timeout"/>; settled with reason <c>ConsumerTimedOut</c>.</summary>
internal sealed class ConsumerTimeoutException(string message, Exception innerException) : TimeoutException(message, innerException);

/// <summary>Calls a message type's consumer, through the circuit breaker, limits and timeout it was registered with.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed partial class ConsumerInvoker(ConsumerDispatcher consumers, ILogger logger)
{
    // Message types whose consumer was registered with RetryOnFailure = false.
    private ImmutableHashSet<Type> _noRetryMessageTypes = ImmutableHashSet<Type>.Empty;

    // Message types whose consumer has a timeout, a circuit breaker or a limit. Read for every consumed message.
    private ImmutableDictionary<Type, ConsumerResilience> _consumerResilience = ImmutableDictionary<Type, ConsumerResilience>.Empty;

    /// <summary>
    /// How long a stop waits for a running consumer that has a timeout, after cancelling its token: long enough to finish
    /// or clean up, so the message is settled instead of redelivered. Settable for the tests.
    /// </summary>
    public TimeSpan StopGrace { get; set; } = TimeSpan.FromSeconds(5);

    public IEnumerable<(Type MessageType, string ServiceKey)> Registrations => consumers.Registrations;

    public bool HasConsumer(Type messageType) => consumers.HasConsumer(messageType);

    /// <summary>A message its consumer failed on may be redelivered (<see cref="ConsumerOptions.RetryOnFailure"/>).</summary>
    public bool RetriesOnFailure(Type messageType) => !_noRetryMessageTypes.Contains(messageType);

    /// <summary>The consumer's timeout, breaker and limits for a message type, if it has any.</summary>
    public ConsumerResilience? ResilienceFor(Type messageType) => _consumerResilience.GetValueOrDefault(messageType);

    /// <summary>Registers the consumer of a message type (configuration time).</summary>
    /// <param name="dispatcher">Calls the consumer; null = a call built by reflection.</param>
    public void Register(Type messageType, string serviceKey, ConsumerSettings settings, Func<IMessageConsumer, object, IMessageContext, CancellationToken, Task>? dispatcher)
    {
        if (dispatcher is null)
            consumers.RegisterConsumer(messageType, serviceKey);
        else
            consumers.RegisterConsumerWithDispatcher(messageType, serviceKey, dispatcher);
        if (!settings.RetryOnFailure)
            ImmutableInterlocked.Update(ref _noRetryMessageTypes, types => types.Add(messageType));
        RegisterResilience(messageType, serviceKey, settings);
    }

    /// <summary>Gives the consumer of a message type its timeout, breaker and limits, if it has any.</summary>
    private void RegisterResilience(Type messageType, string serviceKey, ConsumerSettings settings)
    {
        if (!settings.HasResilience) return;

        // One breaker per consumer, created per broker, so the message types of one consumer share its state.
        var resilience = _consumerResilience.Values.FirstOrDefault(r => r.Consumer == serviceKey) ?? CreateResilience(serviceKey, settings);
        ImmutableInterlocked.Update(ref _consumerResilience, static (registry, add) => registry.SetItem(add.Type, add.Resilience), (Type: messageType, Resilience: resilience));
    }

    private ConsumerResilience CreateResilience(string consumer, ConsumerSettings settings)
    {
        CircuitBreaker? breaker = null;
        if (settings.CircuitBreaker is { } options)
            breaker = new CircuitBreaker(options, consumer) { StateChanged = state => LogCircuitStateChanged(consumer, state, options.BreakDuration) };
        return new ConsumerResilience(consumer, settings.Timeout, breaker,
            ThrottleGate.For("consumer", consumer, settings.RateLimit, settings.ConcurrencyLimit));
    }

    /// <summary>
    /// Calls the consumer through its circuit breaker, then its limits, then within its timeout, as far as it has them.
    /// While the circuit is open or a limit is reached the message waits here (backpressure) rather than failing: a Retry
    /// would be redelivered at once and use up its delivery count. Only the stop token's cancellation ends a wait; the
    /// timeout counts only the call itself.
    /// </summary>
    public async Task InvokeAsync(Type messageType, object message, IMessageContext context, CancellationToken ct)
    {
        if (!_consumerResilience.TryGetValue(messageType, out var resilience))
        {
            await consumers.DispatchAsync(messageType, message, context, ct);
            return;
        }
        if (resilience.Breaker is not null)
            await DispatchThroughBreakerAsync(resilience, messageType, message, context, ct);
        else
            await DispatchThrottledAsync(resilience, messageType, message, context, ct);
    }

    private async Task DispatchThroughBreakerAsync(ConsumerResilience resilience, Type messageType, object message, IMessageContext context, CancellationToken ct)
    {
        var breaker = resilience.Breaker!;
        var (permit, waited) = await breaker.WaitForPermitAsync(ct);
        if (waited) LogReleasedByCircuit(resilience.Consumer, messageType.Name);
        try
        {
            await DispatchThrottledAsync(resilience, messageType, message, context, ct);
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
    private async Task DispatchThrottledAsync(ConsumerResilience resilience, Type messageType, object message, IMessageContext context, CancellationToken ct)
    {
        if (resilience.Throttle is not { } throttle)
        {
            await DispatchWithinTimeoutAsync(resilience, messageType, message, context, ct);
            return;
        }
        using var lease = await throttle.EnterAsync(1, ct);
        await DispatchWithinTimeoutAsync(resilience, messageType, message, context, ct);
    }

    /// <summary>
    /// The consumer's token is cancelled at the timeout and at a stop. The broker stops waiting at once at the timeout and
    /// after <see cref="StopGrace"/> at a stop, so a consumer that ignores its token cannot hold the listener; its
    /// task is observed and what it does later is logged.
    /// </summary>
    private async Task DispatchWithinTimeoutAsync(ConsumerResilience resilience, Type messageType, object message, IMessageContext context, CancellationToken ct)
    {
        if (resilience.Timeout is not { } timeout)
        {
            await consumers.DispatchAsync(messageType, message, context, ct);
            return;
        }

        using var timeoutCts = new CancellationTokenSource(timeout);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timeoutCts.Token);
        using var stopWaiting = CancellationTokenSource.CreateLinkedTokenSource(timeoutCts.Token);
        using var graceOnStop = ct.Register(() => stopWaiting.CancelAfter(StopGrace));
        var call = consumers.DispatchAsync(messageType, message, context, linked.Token);
        try
        {
            await call.WaitAsync(stopWaiting.Token);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Otherwise the consumer itself ended cancelled within the grace.
            if (stopWaiting.IsCancellationRequested) ObserveAbandonedCall(call, resilience.Consumer, messageType, "shutdown");
            throw;
        }
        catch (OperationCanceledException ex) when (timeoutCts.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            ObserveAbandonedCall(call, resilience.Consumer, messageType, "timeout");
            ResilienceDiagnostics.ConsumerTimeouts.Add(1, new KeyValuePair<string, object?>("consumer", resilience.Consumer));
            throw new ConsumerTimeoutException($"Consumer '{resilience.Consumer}' did not finish within its timeout of {timeout}.", ex);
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
