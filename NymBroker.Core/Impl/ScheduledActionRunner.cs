using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Description;
using NymBroker.Core.Scheduling;

namespace NymBroker.Core.Impl;

/// <summary>The broker's scheduled actions: registers them, runs them from start to stop, and describes them.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class ScheduledActionRunner(ILogger logger)
{
    /// <summary>Longest single wait of a schedule loop; <see cref="Task.Delay(TimeSpan, CancellationToken)"/> rejects delays over ~49 days.</summary>
    internal static readonly TimeSpan MaxScheduleDelay = TimeSpan.FromDays(1);

    // Both guarded by _lock, which is never held across an await.
    private readonly Lock _lock = new();
    private ImmutableList<ScheduledAction> _actions = [];
    private ImmutableList<ScheduledActionHandle>? _active;   // null = not running

    /// <summary>One registered action: what <see cref="Describe"/> reports, and how to start it.</summary>
    /// <param name="Timing">Gives the next run; null for an action that <see cref="Describe"/> can't give one for.</param>
    /// <param name="Start">Starts the action's loop and returns its handle.</param>
    private sealed record ScheduledAction(string? Name, string Schedule, ScheduleTiming? Timing, MissedRunPolicy? MissedRuns,
        Func<CancellationToken, ScheduledActionHandle> Start);

    /// <summary>Where named scheduled actions claim their occurrences. Set by the builder before the start.</summary>
    public IScheduleStore Store { get; set; } = new InMemoryScheduleStore();

    /// <summary>An action that runs every <paramref name="interval"/>, the first time one interval after the start.</summary>
    public void Add(TimeSpan interval, Func<CancellationToken, Task> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        Register(new ScheduledAction(null, $"every {interval}", null, null,
            ct => StartIntervalScheduledAction(interval, interval, action, ct)));
    }

    /// <summary>An action that runs at each occurrence of a cron expression.</summary>
    public void Add(string expression, Func<CancellationToken, Task> action)
    {
        ArgumentException.ThrowIfNullOrEmpty(expression);
        ArgumentNullException.ThrowIfNull(action);

        var timing = new CronTiming(CronSchedule.Parse(expression));
        logger.LogInformation("Scheduled cron action set up, first occurrence at {NextOccurrence}", timing.Next(DateTimeOffset.Now));
        Register(new ScheduledAction(null, timing.ToString(), timing, null,
            ct => StartTimedScheduledAction(timing, (_, token) => InvokeScheduledActionAsync(action, token), ct)));
    }

    /// <summary>
    /// A named action: each occurrence is claimed in the schedule store before it runs, so brokers sharing the store run
    /// it once, and with <see cref="MissedRunPolicy.RunOnce"/> an occurrence missed while the broker was down runs on start.
    /// </summary>
    public void AddNamed(string name, ScheduleTiming timing, ScheduledActionOptions options, Func<CancellationToken, Task> action)
    {
        ScheduledActionName.Validate(name);
        ArgumentNullException.ThrowIfNull(timing);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(action);
        var (missedRuns, maxCatchUp) = (options.MissedRuns, options.MaxCatchUp);

        logger.LogInformation("Scheduled action {Name} ({Schedule}) set up, first occurrence at {NextOccurrence}, missed runs: {MissedRuns}",
            name, timing, timing.Next(DateTimeOffset.Now), missedRuns);
        Register(new ScheduledAction(name, DescribeTiming(timing), timing, missedRuns,
            ct => StartTimedScheduledAction(timing, (occurrence, token) => RunClaimedOccurrenceAsync(name, occurrence, action, token), ct,
            missedRuns == MissedRunPolicy.RunOnce ? token => RunMissedOccurrenceAsync(name, timing, maxCatchUp, action, token) : null)));
    }

    /// <summary>
    /// Registers a scheduled action so every <see cref="Start"/> starts it. If the scheduled actions are
    /// already running (the broker has started), the action is also started right away and tracked so
    /// <see cref="StopAsync"/> stops it (#50).
    /// </summary>
    /// <remarks>
    /// Guarded by <see cref="_lock"/> rather than the broker's async lifecycle lock: starting an action is
    /// synchronous (it only queues a background loop), so the lock is never held across an await. That keeps
    /// <c>AddScheduledAction</c> non-blocking and safe to call from a consumer or another scheduled action
    /// while <c>StopAsync</c> is waiting for them.
    /// </remarks>
    private void Register(ScheduledAction action)
    {
        lock (_lock)
        {
            _actions = _actions.Add(action);

            if (_active is not null)
            {
                _active = _active.Add(action.Start(CancellationToken.None));
                logger.LogDebug("Broker already started — scheduled action started immediately");
            }
        }
    }

    /// <summary>Starts every registered scheduled action. Does nothing when they run already.</summary>
    public void Start(CancellationToken ct)
    {
        lock (_lock)
        {
            if (_active is not null)
                return;

            // Mark running first: if a start throws, the handles already started are still tracked
            // and StopAsync (the caller's rollback) disposes them.
            _active = [];
            foreach (var action in _actions)
                _active = _active.Add(action.Start(ct));
        }
    }

    /// <summary>Stops every running scheduled action. Never throws because of an action (#51).</summary>
    public async Task StopAsync()
    {
        ImmutableList<ScheduledActionHandle> handles;
        lock (_lock)
        {
            handles = _active ?? [];
            _active = null;
        }

        // Cancels all of them before it waits for any.
        await Task.WhenAll(handles.Select(handle => handle.DisposeAsync().AsTask()));
    }

    /// <summary>The registered actions as they are now, with their next run after <paramref name="now"/>.</summary>
    public List<ScheduledActionDescription> Describe(DateTimeOffset now)
    {
        // Read under the lock, computed outside it: the list is immutable.
        ImmutableList<ScheduledAction> actions;
        lock (_lock) actions = _actions;
        return [.. actions.Select(action => new ScheduledActionDescription
        {
            Name = action.Name,
            Schedule = action.Schedule,
            MissedRuns = action.MissedRuns,
            NextRun = action.Timing?.Next(now)
        })];
    }

    /// <summary>A named action's schedule: a cron expression as written, a grid interval as <c>every …</c>.</summary>
    private static string DescribeTiming(ScheduleTiming timing) => timing is GridTiming ? $"every {timing}" : timing.ToString() ?? string.Empty;

    private ScheduledActionHandle StartIntervalScheduledAction(TimeSpan initialDelay, TimeSpan interval, Func<CancellationToken, Task> action, CancellationToken ct)
    {
        var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = linkedCts.Token;
        var task = Task.Run(() => RunScheduledLoopAsync(() => RunEveryIntervalAsync(initialDelay, interval, action, token), token), token);
        return new ScheduledActionHandle(linkedCts, task, logger);
    }

    private async Task RunEveryIntervalAsync(TimeSpan initialDelay, TimeSpan interval, Func<CancellationToken, Task> action, CancellationToken token)
    {
        await Task.Delay(initialDelay, token);
        using var timer = new PeriodicTimer(interval);
        do
        {
            await InvokeScheduledActionAsync(action, token);
        }
        while (await timer.WaitForNextTickAsync(token));
    }

    /// <summary>
    /// Runs <paramref name="runOccurrence"/> at each occurrence of <paramref name="timing"/>, after
    /// <paramref name="beforeFirst"/> (the catch-up of a missed run) if given.
    /// </summary>
    private ScheduledActionHandle StartTimedScheduledAction(
        ScheduleTiming timing,
        Func<DateTimeOffset, CancellationToken, Task> runOccurrence,
        CancellationToken ct,
        Func<CancellationToken, Task>? beforeFirst = null)
    {
        var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = linkedCts.Token;
        var task = Task.Run(() => RunScheduledLoopAsync(() => RunTimedAsync(timing, runOccurrence, beforeFirst, token), token), token);
        return new ScheduledActionHandle(linkedCts, task, logger);
    }

    private static async Task RunTimedAsync(ScheduleTiming timing, Func<DateTimeOffset, CancellationToken, Task> runOccurrence,
        Func<CancellationToken, Task>? beforeFirst, CancellationToken token)
    {
        if (beforeFirst is not null)
            await beforeFirst(token);
        await RunOccurrencesAsync(timing, runOccurrence, token);
    }

    /// <summary>Waits for each occurrence of <paramref name="timing"/> and runs it, until stopped or there is no next one.</summary>
    private static async Task RunOccurrencesAsync(ScheduleTiming timing, Func<DateTimeOffset, CancellationToken, Task> runOccurrence,
        CancellationToken token)
    {
        DateTimeOffset? lastOccurrence = null;
        while (!token.IsCancellationRequested)
        {
            // Compute from the last occurrence when the timer woke up early, so one occurrence never runs twice.
            var now = DateTimeOffset.Now;
            var from = lastOccurrence > now ? lastOccurrence.Value : now;
            if (timing.Next(from) is not { } nextOccurrence)
                break;

            await DelayUntilAsync(nextOccurrence, token);

            lastOccurrence = nextOccurrence;
            await runOccurrence(nextOccurrence, token);
        }
    }

    /// <summary>Waits until <paramref name="due"/>, in steps of at most <see cref="MaxScheduleDelay"/> so a far occurrence (e.g. <c>@yearly</c>) works.</summary>
    internal static async Task DelayUntilAsync(DateTimeOffset due, CancellationToken token)
    {
        TimeSpan delay;
        while ((delay = due - DateTimeOffset.Now) > TimeSpan.Zero)
            await Task.Delay(delay < MaxScheduleDelay ? delay : MaxScheduleDelay, token);
    }

    /// <summary>
    /// Start of a <see cref="MissedRunPolicy.RunOnce"/> action: if an occurrence was missed since the last recorded run,
    /// claim and run the latest one. A store failure is logged and the catch-up skipped; the schedule still starts.
    /// </summary>
    private async Task RunMissedOccurrenceAsync(string name, ScheduleTiming timing, TimeSpan? maxCatchUp, Func<CancellationToken, Task> action, CancellationToken token)
    {
        DateTimeOffset? lastRun;
        try
        {
            lastRun = await Store.GetLastRunAsync(name, token);
        }
        catch (Exception ex) when (!token.IsCancellationRequested)   // while stopping, RunScheduledLoopAsync ends the loop
        {
            logger.LogError(ex, "Could not read the last run of scheduled action {Name}; a missed run is not caught up", name);
            return;
        }

        if (lastRun is null)
        {
            logger.LogDebug("Scheduled action {Name} has no recorded run; nothing to catch up", name);
            return;
        }

        var missed = timing.FindMissed(lastRun.Value, DateTimeOffset.Now, maxCatchUp);
        if (missed is null)
            return;

        logger.LogInformation("Scheduled action {Name} missed its run at {Occurrence} (last run {LastRun}); running it now",
            name, missed.Value, lastRun.Value);
        await RunClaimedOccurrenceAsync(name, missed.Value, action, token);
    }

    /// <summary>
    /// Claims <paramref name="occurrence"/> in the schedule store and runs the action if this instance got it. The claim
    /// counts as the run, whatever the action's outcome. A store failure is logged and the occurrence skipped.
    /// </summary>
    private async Task RunClaimedOccurrenceAsync(string name, DateTimeOffset occurrence, Func<CancellationToken, Task> action, CancellationToken token)
    {
        bool claimed;
        try
        {
            claimed = await Store.TryClaimAsync(name, occurrence.ToUniversalTime(), token);
        }
        catch (Exception ex) when (!token.IsCancellationRequested)   // while stopping, RunScheduledLoopAsync ends the loop
        {
            logger.LogError(ex, "Could not claim the run at {Occurrence} of scheduled action {Name}; it is skipped", occurrence, name);
            return;
        }

        if (!claimed)
        {
            logger.LogDebug("The run at {Occurrence} of scheduled action {Name} was already claimed, e.g. by another instance", occurrence, name);
            return;
        }

        await InvokeScheduledActionAsync(action, token, name);
    }

    /// <summary>
    /// Runs one occurrence; a failure is logged and the schedule continues (#51). Only cancellation of the
    /// schedule itself (broker stopping) propagates — an <see cref="OperationCanceledException"/> raised by the
    /// action for its own reasons (e.g. an HTTP timeout) is a failed run like any other.
    /// </summary>
    private async Task InvokeScheduledActionAsync(Func<CancellationToken, Task> action, CancellationToken token, string? name = null)
    {
        try
        {
            await action(token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
        {
            if (name is null)
                logger.LogError(ex, "Scheduled action failed; it will run again at the next occurrence");
            else
                logger.LogError(ex, "Scheduled action {Name} failed; it will run again at the next occurrence", name);
        }
    }

    /// <summary>Fire-and-forget boundary of a schedule loop: cancellation is a clean stop, anything else is logged.</summary>
    private async Task RunScheduledLoopAsync(Func<Task> loop, CancellationToken token)
    {
        try
        {
            await loop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Clean shutdown.
        }
        catch (Exception ex) when (token.IsCancellationRequested)
        {
            // A schedule store's database provider may report command cancellation as another exception type.
            // (A failing action never gets here: InvokeScheduledActionAsync logs it.)
            logger.LogDebug(ex, "Scheduled action loop ended while a schedule store call was being cancelled");
        }
        catch (Exception ex)
        {
            logger.LogCritical(ex, "Scheduled action loop terminated unexpectedly; the action will not run again until the broker is restarted");
        }
    }
}
