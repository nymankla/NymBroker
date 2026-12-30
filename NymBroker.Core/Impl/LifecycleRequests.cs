using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;

namespace NymBroker.Core.Impl;

/// <summary>
/// Lets the broker's starts and stops take turns, in the order they are asked for. A handler can't wait for a turn, because a
/// stop waits for the running handlers: its stop is waited for only briefly, and its start runs in the background. A handler
/// is here the handler of a message or a scheduled action.
/// </summary>
/// <param name="start">Starts the broker, if it isn't started. Called in turn.</param>
/// <param name="stop">Stops the broker, if it is started. Called in turn.</param>
internal sealed class LifecycleRequests(Func<CancellationToken, Task> start, Func<Task> stop, ILogger logger)
{
    private readonly SemaphoreSlim _turn = new(1, 1);   // first come, first served
    private readonly Lock _requests = new();            // makes a request and its place in the queue one step

    // Asked to stop by the host, for example, and not to start since. A handler must not start the broker then: it would run
    // on in an application that has shut down.
    private bool _stoppedFromOutside;
    private CancellationTokenSource _handlerStarts = new();   // replaced by a stop from outside: a start with an older one is skipped

    /// <summary>The received messages being handled and the scheduled actions being run. A request made during one comes from a handler.</summary>
    public HandlerScope Handlers { get; } = new();

    /// <summary>
    /// How long a stop that a handler asked for is waited for. Shorter than <see cref="ConsumerInvoker.StopGrace"/>, so
    /// a consumer with a timeout can still finish. Settable for the tests.
    /// </summary>
    public TimeSpan HandlerStopWait { get; set; } = TimeSpan.FromSeconds(3);

    /// <summary>How long a stop from outside lets a running start that a handler asked for finish, before it cancels it.</summary>
    public TimeSpan HandlerStartGrace { get; set; } = TimeSpan.FromSeconds(5);

    public Task StartAsync(CancellationToken ct)
    {
        if (Handlers.Latest is { } handling) return StartFromHandlerAsync(handling, ct);

        Task turn;
        CancellationTokenSource handlerStarts;
        lock (_requests)
        {
            handlerStarts = _handlerStarts;
            turn = _turn.WaitAsync(ct);
        }
        return InTurnAsync(turn, () => StartFromOutsideAsync(handlerStarts, ct));
    }

    /// <summary>Handlers may start the broker again from here on, unless this start fails or a later stop has been asked for.</summary>
    private async Task StartFromOutsideAsync(CancellationTokenSource handlerStarts, CancellationToken ct)
    {
        var wasStopped = LetHandlersStart(handlerStarts, allowed: true);
        try
        {
            await start(ct);
        }
        catch
        {
            if (wasStopped) LetHandlersStart(handlerStarts, allowed: false);
            throw;
        }
    }

    /// <summary>Returns whether they could not before. Changes nothing after a later stop from outside.</summary>
    private bool LetHandlersStart(CancellationTokenSource handlerStarts, bool allowed)
    {
        lock (_requests)
        {
            var wasStopped = _stoppedFromOutside;
            if (handlerStarts == _handlerStarts) _stoppedFromOutside = !allowed;
            return wasStopped;
        }
    }

    /// <summary>Waits for its turn without a token: a stop is never given up.</summary>
    public Task StopAsync() => Handlers.Latest switch
    {
        null => StopFromOutsideAsync(),
        { Ended: true } => StopWhenItIsItsTurnAsync(),   // work the handler left behind: no stop waits for it
        var handling => StopFromHandlerAsync(handling.Caller)
    };

    private Task StopFromOutsideAsync()
    {
        CancellationTokenSource handlerStarts;
        Task turn;
        lock (_requests)
        {
            _stoppedFromOutside = true;
            (handlerStarts, _handlerStarts) = (_handlerStarts, new CancellationTokenSource());
            turn = _turn.WaitAsync(CancellationToken.None);
        }
        LogIfItFails(CancelIfItHoldsUpAsync(turn, handlerStarts), "cancellation of the start");
        return InTurnAsync(turn, stop);
    }

    /// <summary>
    /// A start that hangs must not hold up the stop for ever. One that is only running may finish: rolled back, it would lose
    /// the messages that a Memory endpoint had queued.
    /// </summary>
    private async Task CancelIfItHoldsUpAsync(Task turn, CancellationTokenSource handlerStarts)
    {
        if (await LoopStopTimeouts.EndsWithinAsync(turn, HandlerStartGrace)) return;

        logger.LogInformation("The stop has waited {Grace} for its turn. If a start that a message handler or scheduled action asked for is still running, it is cancelled now", HandlerStartGrace);
        await handlerStarts.CancelAsync();
    }

    /// <summary>Outside the handler: an endpoint whose stop is called by one of its own handlers does not wait for it, and the broker would count as stopped too early.</summary>
    private Task StopWhenItIsItsTurnAsync()
    {
        Task turn;
        lock (_requests)
            turn = _turn.WaitAsync(CancellationToken.None);
        return RunOutsideTheMessage(() => InTurnAsync(turn, stop));
    }

    /// <summary>
    /// Returns when the stop has finished, or after <see cref="HandlerStopWait"/> at the latest, so the handler can return and
    /// the stop can finish. It waits at all for a handler that only starts the stop, and whose caller then waits for the task.
    /// </summary>
    private async Task StopFromHandlerAsync(string caller)
    {
        var stopping = StopWhenItIsItsTurnAsync();
        if (await LoopStopTimeouts.EndsWithinAsync(stopping, HandlerStopWait)) return;

        logger.LogWarning("StopAsync was called by {Caller} and returns before the broker has stopped: if the caller awaits it, the broker can't stop until the caller has returned. The stop goes on in the background. To stop the application from there, call IHostApplicationLifetime.StopApplication()", caller);
        LogIfItFails(stopping, "stop");
    }

    /// <summary>
    /// A handler must not wait for the start, and its token is not used, because the stop before this start usually cancels it.
    /// Work that the handler left behind can do both.
    /// </summary>
    private Task StartFromHandlerAsync(HandlerScope.Handling handling, CancellationToken ct)
    {
        var waiting = handling.Ended ? handling : null;
        if (waiting is null) ct = CancellationToken.None;
        Task turn;
        CancellationTokenSource starts;
        lock (_requests)
        {
            if (_stoppedFromOutside) return Task.FromException(StoppedFromOutside(handling));
            starts = _handlerStarts;
            turn = _turn.WaitAsync(ct);
        }

        var starting = RunOutsideTheMessage(() => StartWhenItIsItsTurnAsync(turn, starts, waiting, ct));
        if (waiting is not null) return starting;

        if (!turn.IsCompleted)
            logger.LogInformation("StartAsync was called by {Caller}. The broker starts in the background once the caller has returned and the stop before it has finished", handling.Caller);
        LogIfItFails(starting, "start");
        return Task.CompletedTask;
    }

    /// <summary>For a start as well: the new listeners must not belong to the trace of the message whose handler asked for them.</summary>
    private static Task RunOutsideTheMessage(Func<Task> work)
    {
        using (ExecutionContext.SuppressFlow())
            return Task.Run(work, CancellationToken.None);
    }

    private static InvalidOperationException StoppedFromOutside(HandlerScope.Handling handling)
        => new($"The broker was asked to stop from outside a message handler or scheduled action, so {handling.Caller} can't start it.");

    private Task StartWhenItIsItsTurnAsync(Task turn, CancellationTokenSource starts, HandlerScope.Handling? waiting, CancellationToken ct)
        => InTurnAsync(turn, () => StartUnlessStoppedAsync(starts, waiting, ct));

    /// <param name="waiting">Set when the caller waits for the start, and so has to be told that it is skipped.</param>
    private async Task StartUnlessStoppedAsync(CancellationTokenSource starts, HandlerScope.Handling? waiting, CancellationToken ct)
    {
        if (starts == Volatile.Read(ref _handlerStarts))
        {
            using var either = CancellationTokenSource.CreateLinkedTokenSource(starts.Token, ct);
            await start(either.Token);
        }
        else if (waiting is not null)
            throw StoppedFromOutside(waiting);
        else
            logger.LogInformation("The broker does not start as a message handler or scheduled action had asked, because it was then asked to stop");
    }

    private async Task InTurnAsync(Task turn, Func<Task> action)
    {
        await turn;
        try { await action(); }
        finally { _turn.Release(); }
    }

    private void LogIfItFails(Task background, string request)
        => _ = background.ContinueWith(failed => logger.LogError(failed.Exception!.GetBaseException(), "The {Request} that a message handler or scheduled action had asked for failed", request),
            CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
}
