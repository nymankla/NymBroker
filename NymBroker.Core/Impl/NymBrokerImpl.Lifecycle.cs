using System.Runtime.ExceptionServices;
using System.Text;
using NymBroker.Core.Endpoint;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Impl;

/// <summary>Start and stop, and the messages that arrive while the broker starts.</summary>
internal sealed partial class NymBrokerImpl
{
    private readonly LifecycleRequests _lifecycle;
    // The only thing a received message looks at. Open (completed) except while a start runs: then messages wait for
    // it. A failed start faults the gate (they get Retry) and opens it again once everything is rolled back.
    private volatile Task _startGate = Task.CompletedTask;
    private bool _started;   // for the lifecycle methods, the health check and Describe

    /// <inheritdoc cref="LifecycleRequests.HandlerStopWait"/>
    internal TimeSpan HandlerStopWait { get => _lifecycle.HandlerStopWait; set => _lifecycle.HandlerStopWait = value; }

    /// <inheritdoc cref="LifecycleRequests.HandlerStartGrace"/>
    internal TimeSpan HandlerStartGrace { get => _lifecycle.HandlerStartGrace; set => _lifecycle.HandlerStartGrace = value; }

    public Task<ProcessResult> ProcessAsync(string raw, string? sourceEndpoint = null, CancellationToken ct = default)
        => ProcessAsync(Encoding.UTF8.GetBytes(raw), sourceEndpoint, ct);

    public Task<ProcessResult> ProcessAsync(byte[] raw, string? sourceEndpoint = null, CancellationToken ct = default)
        => _startGate is { IsCompletedSuccessfully: false } gate
            ? ProcessOnceStartedAsync(gate, raw, sourceEndpoint, ct)
            : _parts.Processor.ProcessAsync(raw, sourceEndpoint, ct);

    private async Task<ProcessResult> ProcessOnceStartedAsync(Task gate, byte[] raw, string? sourceEndpoint, CancellationToken ct)
        => await WaitForStartAsync(gate, sourceEndpoint, ct) ?? await _parts.Processor.ProcessAsync(raw, sourceEndpoint, ct);

    /// <summary>For the listeners: a stop during this call knows that it comes from a handler.</summary>
    private async Task<ProcessResult> ProcessReceivedAsync(byte[] raw, string sourceEndpoint, CancellationToken ct)
    {
        using var handling = _lifecycle.Handlers.EnterMessage(sourceEndpoint);
        return await ProcessAsync(raw, sourceEndpoint, ct);
    }

    /// <summary>
    /// Holds a message received while the broker is starting. Returns null once it has started, or Retry if the start
    /// failed: the listener that delivered the message is being stopped, and the transport redelivers it.
    /// </summary>
    private async Task<ProcessResult?> WaitForStartAsync(Task gate, string? sourceEndpoint, CancellationToken ct)
    {
        try
        {
            await gate.WaitAsync(ct);
            return null;
        }
        catch (BrokerStartFailedException ex)
        {
            _logger.LogWarning("A message from {Source} arrived while the broker failed to start; returning Retry to the endpoint", sourceEndpoint);
            return new ProcessResult.Retry(ex);
        }
    }

    /// <summary>Faults the start gate; never leaves the broker.</summary>
    private sealed class BrokerStartFailedException(Exception inner)
        : Exception("The broker failed to start, so the message was not processed.", inner);

    public Task StartAsync(CancellationToken ct = default) => _lifecycle.StartAsync(ct);

    private async Task StartInTurnAsync(CancellationToken ct)
    {
        if (_started)
            return;

        LogRegisteredEndpoints();
        new ConfigurationValidator(_parts, _logger).Validate();

        await StartOrRollBackAsync(CloseStartGate(), ct);
    }

    /// <summary>
    /// From here on, received messages wait for this start to finish. A new gate for every start: the one of an earlier
    /// start is completed, so it would hold nothing (#188). Complete the returned source to let them through.
    /// </summary>
    private TaskCompletionSource CloseStartGate()
    {
        var starting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _startGate = starting.Task;
        _parts.Sender.Held.Start();
        return starting;
    }

    /// <summary>Starts the scheduled actions and the listeners; rolls everything back and rethrows when one fails.</summary>
    private async Task StartOrRollBackAsync(TaskCompletionSource gate, CancellationToken ct)
    {
        var listening = new List<(string Name, IEndPointEventDriven Endpoint)>();
        try
        {
            _parts.WireTaps.Start();   // before the listeners, so the first message's copy is queued
            await StartReceivingAsync(listening, ct);

            _started = true;
            gate.TrySetResult();
            _logger.LogInformation("Broker started");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Broker failed to start — rolling back scheduled actions and {Count} started listener(s)", listening.Count);
            await RollBackStartAsync(gate, listening, ex);
            throw;
        }
    }

    /// <summary>
    /// Starts the scheduled actions and the listeners with a token that follows <paramref name="ct"/> only until they have
    /// started: they link the token they get into their own, so the caller's token (often a start timeout) would
    /// otherwise stop them later, while the broker still counted as started (#257). Throws if it was cancelled meanwhile.
    /// </summary>
    private async Task StartReceivingAsync(List<(string Name, IEndPointEventDriven Endpoint)> listening, CancellationToken ct)
    {
        var starting = CancellationTokenSource.CreateLinkedTokenSource(ct);
        try
        {
            _parts.Schedules.Start(starting.Token);
            await _parts.Listeners.StartAsync(ProcessReceivedAsync, listening, starting.Token);
        }
        finally
        {
            starting.Dispose();   // ends the link, after waiting for a cancellation that is just being passed on
        }

        if (starting.IsCancellationRequested)
            throw new OperationCanceledException("The start was cancelled.", ct);
    }

    /// <summary>
    /// Undoes a failed start, so nothing keeps running behind a broker that reports "not started" and a later
    /// <see cref="StartAsync"/> can try again. Never throws: the start's own exception is the one to report.
    /// </summary>
    private async Task RollBackStartAsync(TaskCompletionSource gate, List<(string Name, IEndPointEventDriven Endpoint)> listening, Exception startFailure)
    {
        // Cancels the actions, but doesn't wait yet: one may be waiting for the gate below.
        var schedulesStopped = _parts.Schedules.StopAsync();

        // Release the messages already received (they get Retry), so whoever waits for one can stop.
        gate.TrySetException(new BrokerStartFailedException(startFailure));
        _ = gate.Task.Exception;   // observed: nobody may be waiting

        // Before the wait for the actions: until it is stopped, a listener gets Retry at once for every message, and a
        // slow action would let it use up their delivery counts.
        await _parts.Listeners.RollBackAsync(listening);
        await schedulesStopped;
        await _parts.WireTaps.StopAsync();

        // Last: until the listeners have stopped, what they still deliver must meet the faulted gate (#231).
        _startGate = Task.CompletedTask;
    }

    private void LogRegisteredEndpoints()
    {
        if (!_logger.IsEnabled(LogLevel.Information)) return;
        foreach (var (name, endpoint) in _parts.Endpoints)
            _logger.LogInformation("Endpoint '{Name}' registered ({Mode})", name, endpoint.Mode.ToString());
    }

    /// <remarks>
    /// Always stops, even when <paramref name="ct"/> is already cancelled: the host passes a cancelled token once its
    /// shutdown timeout has passed, and throwing then would leave every listener running. It therefore waits without the
    /// token for a concurrent <see cref="StartAsync"/>, which only takes until the broker has started (the host cancels the
    /// start token on shutdown), and stopping itself takes no token.
    /// A listener that fails to stop does not keep the others running: each failure is logged, every listener is still
    /// stopped and the broker counts as stopped, then the failure is rethrown (several as an <see cref="AggregateException"/>).
    /// A stop from inside a message handler or a scheduled action can't wait for the end, because the end waits for that code.
    /// </remarks>
    public Task StopAsync(CancellationToken ct = default) => _lifecycle.StopAsync();

    private async Task StopInTurnAsync()
    {
        // Also for a broker that never started: posting works before the start.
        await _parts.Sender.Held.StopAsync();

        if (!_started)
            return;

        await _parts.Schedules.StopAsync();
        var failures = await _parts.Listeners.StopAsync();
        await _parts.WireTaps.StopAsync();   // after the listeners: no new copies arrive

        _started = false;
        if (failures is null)
            _logger.LogInformation("Broker stopped");
        else
            _logger.LogError("Broker stopped; {Count} endpoint(s) failed to stop listening", failures.Count);
        ThrowIfStopFailed(failures);
    }

    /// <summary>One failure is rethrown as it was; several as an <see cref="AggregateException"/>.</summary>
    private static void ThrowIfStopFailed(List<Exception>? failures)
    {
        if (failures is [var single])
            ExceptionDispatchInfo.Throw(single);
        if (failures is not null)
            throw new AggregateException("One or more endpoints failed to stop listening.", failures);
    }
}
