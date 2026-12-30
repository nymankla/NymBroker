using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Endpoint.Queue;

/// <summary>
/// The listener loop of a lease-based queue table (SQLite, PostgreSQL, SQL Server, or your own pull transport).
/// Derive from it (typically as a private nested class of the endpoint) and supply the data access; the loop
/// handles everything else:
/// <list type="bullet">
/// <item>claims batches back to back while messages are waiting, and calls <see cref="WaitWhenIdleAsync"/> after an empty
/// poll or an error;</item>
/// <item>writes the outcomes of batch N in the same call that claims batch N+1 (<see cref="FinalizeAndClaimAsync"/>),
/// so an implementation can use one round trip and one commit per batch;</item>
/// <item>handles the messages of a batch one at a time, or up to <see cref="ILeasedQueueSettings.MaxConcurrentCalls"/>
/// at once; the next batch is claimed when the whole batch is done;</item>
/// <item>starts no more messages of a batch once half of its lease has passed: the rest go back to Pending unhandled
/// (<see cref="QueueMessageOutcome.GivenBack"/>), before another poller can claim what this one is working on;</item>
/// <item>turns each <see cref="ProcessResult"/> into an outcome: Completed; DeadLetter → Failed at once; Retry (or a
/// handler exception) → Pending, or Failed once <see cref="ILeasedQueueSettings.MaxRetryCount"/> is reached;</item>
/// <item>on stop, writes the outcomes of messages already handled (<see cref="FinalizeAsync"/>, 10 s timeout); messages
/// claimed but not handled stay InProgress and are redelivered after their lease expires;</item>
/// <item>deletes old finished rows on <see cref="ILeasedQueueSettings.CleanupInterval"/>, beside the loop rather than in it,
/// so a slow delete doesn't hold up messages (<see cref="DeleteFinishedAsync"/>).</item>
/// </list>
/// Failures are logged, never swallowed: poll errors at Error (the loop continues), a dead loop at Critical,
/// a failed shutdown write and a batch that outlasted its lease at Warning.
/// </summary>
public abstract class LeasedQueueListener
{
    private static readonly TimeSpan ShutdownFinalizeTimeout = TimeSpan.FromSeconds(10);
    // Not on every claim: moving due messages must cost a busy queue nothing measurable.
    private static readonly TimeSpan PromotionInterval = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan PromotionRetryDelay = TimeSpan.FromSeconds(5);
    // What PeriodicTimer accepts.
    private static readonly TimeSpan MinCleanupInterval = TimeSpan.FromMilliseconds(1);
    private static readonly TimeSpan MaxCleanupInterval = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    // Read once: the batch loop must not change shape while it runs.
    private readonly int _maxConcurrentCalls;
    private readonly TimeSpan _lease;
    private Listening? _listening;   // null = not listening
    private readonly Lock _startLock = new();

    /// <summary>What runs between <see cref="Start"/> and the end of <see cref="StopAsync"/>.</summary>
    /// <param name="Cleanup">Completed from the start when the listener deletes no old rows.</param>
    private sealed record Listening(CancellationTokenSource Stop, Task Loop, Task Cleanup)
    {
        private bool _stopRequested;

        /// <summary>
        /// True for the first stop only. That one cancels <see cref="Stop"/> and disposes it, so an overlapping stop can't
        /// dispose it before it is cancelled.
        /// </summary>
        public bool TryRequestStop() => !Interlocked.Exchange(ref _stopRequested, true);
    }

    /// <param name="endpointName">The endpoint's name, used in log messages.</param>
    /// <param name="settings">Batch size, poll interval, lease and retry limit.</param>
    /// <param name="logger">The endpoint's logger, so log categories stay the endpoint's.</param>
    /// <exception cref="ArgumentException">The retention, cleanup or concurrency settings are invalid.</exception>
    protected LeasedQueueListener(string endpointName, ILeasedQueueSettings settings, ILogger logger)
    {
        ValidateSettings(settings);
        EndpointName = endpointName;
        Settings = settings;
        Logger = logger;
        _maxConcurrentCalls = settings.MaxConcurrentCalls;
        _lease = TimeSpan.FromSeconds(GetLeaseTimeoutSeconds(settings));
    }

    protected string EndpointName { get; }
    protected ILeasedQueueSettings Settings { get; }
    protected ILogger Logger { get; }

    /// <summary>The delay after an empty poll: <see cref="ILeasedQueueSettings.PollInterval"/>, at least 1 ms.</summary>
    protected TimeSpan IdleDelay => Settings.PollInterval > TimeSpan.Zero ? Settings.PollInterval : TimeSpan.FromMilliseconds(1);

    /// <summary>The lease in whole seconds (rounded up, at least 1), as the claim statements take it.</summary>
    public static int GetLeaseTimeoutSeconds(ILeasedQueueSettings settings)
        => (int)Math.Max(1, Math.Ceiling(settings.LeaseTimeout.TotalSeconds));

    /// <summary>Starts the loop on the thread pool and returns. Throws if it is already running.</summary>
    public void Start(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(handler);
        lock (_startLock)
        {
            if (_listening is not null)
                throw new InvalidOperationException($"Endpoint '{EndpointName}' is already listening.");
            _listening = StartLoops(handler, ct);
        }
    }

    private Listening StartLoops(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        if (_maxConcurrentCalls > Settings.BatchSize)
            Logger.LogWarning("Endpoint '{Name}' has MaxConcurrentCalls {MaxConcurrentCalls} but BatchSize {BatchSize}: at most {BatchSize} messages are handled at once. Raise BatchSize to use them all",
                EndpointName, _maxConcurrentCalls, Settings.BatchSize, Settings.BatchSize);

        var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = stop.Token;
        var keepsEverything = Settings.CompletedRetention == TimeSpan.Zero && Settings.FailedRetention == TimeSpan.Zero;
        var deletesOldRows = Settings.CleanupInterval > TimeSpan.Zero && !keepsEverything;
        return new Listening(stop,
            Loop: Task.Run(() => RunAsync(handler, token), CancellationToken.None),
            Cleanup: deletesOldRows ? Task.Run(() => RunCleanupAsync(token), CancellationToken.None) : Task.CompletedTask);
    }

    /// <summary>Stops polling and waits for the loop to finish, so no handler runs after this returns.</summary>
    public async Task StopAsync()
    {
        if (_listening is not { } listening) return;
        if (!listening.TryRequestStop())
        {
            await EndAsync(listening);
            return;
        }

        using var stop = listening.Stop;
        try
        {
            stop.Cancel();   // throws when a callback that a handler registered does
        }
        finally
        {
            await EndAsync(listening);
        }
    }

    private async Task EndAsync(Listening listening)
    {
        try
        {
            await Task.WhenAll(listening.Loop, listening.Cleanup);
        }
        finally
        {
            // Another stop may have finished first, and the listener may even have started again since.
            Interlocked.CompareExchange(ref _listening, null, listening);
        }
    }

    /// <summary>
    /// Writes <paramref name="outcomes"/> (may be empty) and claims the next batch, ideally in one transaction. If it
    /// throws, the loop logs a poll error and passes the same outcomes again on the next call.
    /// </summary>
    protected abstract Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct);

    /// <summary>Writes <paramref name="outcomes"/> (never empty) without claiming; used when the loop stops.</summary>
    protected abstract Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct);

    /// <summary>
    /// Waits after a poll that claimed nothing (or failed). Default: <see cref="IdleDelay"/>. Override to wake up
    /// earlier, e.g. on a database notification; must throw <see cref="OperationCanceledException"/> when
    /// <paramref name="ct"/> is cancelled, and should handle its own failures.
    /// </summary>
    protected virtual Task WaitWhenIdleAsync(CancellationToken ct) => Task.Delay(IdleDelay, ct);

    /// <summary>
    /// Moves up to <see cref="ILeasedQueueSettings.BatchSize"/> deferred messages that are due to the queue, in its own
    /// transaction, and returns how many. Called before a claim, about four times a second, or at once while it returns a
    /// full batch. A failure is logged and retried a few seconds later; the queue keeps working meanwhile. Default: nothing
    /// to move.
    /// </summary>
    protected virtual Task<int> PromoteDueAsync(CancellationToken ct) => Task.FromResult(0);

    /// <summary>
    /// Deletes up to <see cref="ILeasedQueueSettings.CleanupBatchSize"/> rows with this <paramref name="status"/>
    /// (<see cref="QueueMessageStatus.Completed"/> or <see cref="QueueMessageStatus.Failed"/>) that finished more than
    /// <paramref name="olderThanSeconds"/> ago, and returns how many. Called on <see cref="ILeasedQueueSettings.CleanupInterval"/>,
    /// and again at once while it returns a full batch. It runs at the same time as the listener loop and may run on several
    /// instances against one table. A failure is logged and retried at the next interval. Default: nothing to delete.
    /// </summary>
    protected virtual Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct) => Task.FromResult(0);

    /// <summary>Called once when the loop ends, before the shutdown finalize; release resources the loop used here.</summary>
    protected virtual ValueTask OnLoopExitAsync() => ValueTask.CompletedTask;

    private async Task RunAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken token)
    {
        // Outcomes of handled messages not written yet; written together with the next claim.
        var outcomes = new List<QueueMessageOutcome>();
        _nextPromotion = 0;
        try
        {
            while (!token.IsCancellationRequested)
            {
                var claimed = await PollOnceAsync(handler, outcomes, token);
                if (claimed is null) break;

                // Drain without waiting while there is work; wait only when idle (or after an error).
                if (claimed == 0)
                    await WaitWhenIdleAsync(token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception ex) when (token.IsCancellationRequested)
        {
            LogFailureWhileStopping(ex);
        }
        catch (Exception ex)
        {
            Logger.LogCritical(ex, "Listener loop for endpoint '{Name}' terminated unexpectedly", EndpointName);
        }

        await ExitLoopAsync(outcomes);
    }

    /// <summary>When the next promotion of due deferred messages is due (<see cref="Environment.TickCount64"/>); only the loop uses it.</summary>
    private long _nextPromotion;

    /// <summary>When the current batch's claim was sent (<see cref="Stopwatch.GetTimestamp"/>), so its lease ends no earlier than this plus the lease; set by the loop between batches.</summary>
    private long _claimSent;

    /// <summary>
    /// One pass: promote due deferred messages, write the previous outcomes and claim a batch in one call, then handle
    /// the batch. Returns how many were claimed (0 after a logged error), or null when stopping.
    /// </summary>
    private async Task<int?> PollOnceAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        List<QueueMessageOutcome> outcomes, CancellationToken token)
    {
        try
        {
            if (Environment.TickCount64 >= _nextPromotion)
                _nextPromotion = await PromoteAndGetNextTimeAsync(token);

            return await ClaimAndHandleAsync(handler, outcomes, token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return null;   // stopping mid-batch: unhandled messages are left to lease expiry
        }
        catch (Exception ex) when (token.IsCancellationRequested)
        {
            LogFailureWhileStopping(ex);
            return null;
        }
        catch (Exception ex)
        {
            // Rolled back, so 'outcomes' is written on the next attempt. If the leases expire first, the
            // attempt-count guard in the finalize statement turns that late write into a no-op.
            Logger.LogError(ex, "Poll error on endpoint '{Name}'", EndpointName);
            return 0;
        }
    }

    private async Task<int> ClaimAndHandleAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        List<QueueMessageOutcome> outcomes, CancellationToken token)
    {
        _claimSent = Stopwatch.GetTimestamp();
        var batch = await FinalizeAndClaimAsync(outcomes, token);
        outcomes.Clear();   // committed together with the claim
        await HandleBatchAsync(handler, batch, outcomes, token);
        LogSlowBatch(batch.Count, outcomes);
        return batch.Count;
    }

    private Task HandleBatchAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        IReadOnlyList<QueueMessage> batch, List<QueueMessageOutcome> outcomes, CancellationToken token)
        => _maxConcurrentCalls > 1 && batch.Count > 1
            ? HandleConcurrentlyAsync(handler, batch, outcomes, token)
            : HandleInOrderAsync(handler, batch, outcomes, token);

    /// <summary>One message after the other. A stop ends the batch, also when the running handler ignores it: the rest is left to lease expiry.</summary>
    private async Task HandleInOrderAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        IReadOnlyList<QueueMessage> batch, List<QueueMessageOutcome> outcomes, CancellationToken token)
    {
        for (var i = 0; i < batch.Count; i++)
        {
            if (await TryHandleAsync(handler, batch, i, token) is not { } outcome) return;
            outcomes.Add(outcome);
        }
    }

    /// <summary>
    /// Up to <see cref="ILeasedQueueSettings.MaxConcurrentCalls"/> messages at once; returns when all are done. After a
    /// stop, no further message starts, and a message whose handler the stop ended has no outcome (left to lease expiry).
    /// </summary>
    private async Task HandleConcurrentlyAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        IReadOnlyList<QueueMessage> batch, List<QueueMessageOutcome> outcomes, CancellationToken token)
    {
        var handled = new QueueMessageOutcome?[batch.Count];
        // Not the stop token: the outcomes of messages already handled must still be collected.
        await Parallel.ForAsync(0, batch.Count, new ParallelOptions { MaxDegreeOfParallelism = _maxConcurrentCalls },
            async (i, _) => handled[i] = await TryHandleAsync(handler, batch, i, token));

        foreach (var outcome in handled)
            if (outcome is { } written)
                outcomes.Add(written);
    }

    /// <summary>
    /// The message's outcome, or null if the listener is stopping and the message was not handled. When half the lease has
    /// passed the message is given back instead (#271): the other half is for the messages already started. The first
    /// message of a batch always starts, or a slow claim could keep the queue from ever moving.
    /// </summary>
    private async Task<QueueMessageOutcome?> TryHandleAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler,
        IReadOnlyList<QueueMessage> batch, int index, CancellationToken token)
    {
        if (token.IsCancellationRequested) return null;

        var message = batch[index];
        if (index > 0 && Stopwatch.GetElapsedTime(_claimSent) >= _lease / 2)
            return new QueueMessageOutcome.GivenBack(message);
        try
        {
            return ToOutcome(message, await EndpointHandler.InvokeAsync(handler, message.Payload, Logger, EndpointName, token));
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return null;
        }
    }

    /// <summary>
    /// A batch that outlasted its lease is a Warning: another instance may have claimed the same messages, and the
    /// outcomes of those are not written. Giving messages back in time harms nothing, so that is Debug.
    /// </summary>
    private void LogSlowBatch(int claimed, List<QueueMessageOutcome> outcomes)
    {
        var elapsed = Stopwatch.GetElapsedTime(_claimSent);
        if (claimed == 0 || elapsed < _lease / 2) return;

        var givenBack = outcomes.Count(static o => o is QueueMessageOutcome.GivenBack);
        if (elapsed >= _lease)
            Logger.LogWarning("A batch of {Count} message(s) on endpoint '{Name}' took {Elapsed}, longer than its lease of {Lease}: another instance may have handled the same messages again. Raise LeaseTimeout to at least twice the time one message takes",
                claimed - givenBack, EndpointName, elapsed, _lease);
        else if (givenBack > 0)
            Logger.LogDebug("Endpoint '{Name}' gave {GivenBack} of {Count} claimed message(s) back unhandled, because half of the lease of {Lease} had passed",
                EndpointName, givenBack, claimed, _lease);
    }

    /// <summary>Releases what the loop used, then writes the outcomes of messages already handled.</summary>
    private async Task ExitLoopAsync(List<QueueMessageOutcome> outcomes)
    {
        try
        {
            await OnLoopExitAsync();
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex, "Cleanup after the listener loop of endpoint '{Name}' failed", EndpointName);
        }

        await FinalizeOnShutdownAsync(outcomes);
    }

    private async Task<long> PromoteAndGetNextTimeAsync(CancellationToken token)
    {
        try
        {
            var moved = await PromoteDueAsync(token);
            return moved >= Settings.BatchSize ? 0 : Environment.TickCount64 + (long)PromotionInterval.TotalMilliseconds;
        }
        catch (Exception ex) when (!token.IsCancellationRequested)
        {
            Logger.LogError(ex, "Could not move due deferred messages to the queue on endpoint '{Name}'; ordinary messages are not affected", EndpointName);
            return Environment.TickCount64 + (long)PromotionRetryDelay.TotalMilliseconds;
        }
    }

    private async Task RunCleanupAsync(CancellationToken token)
    {
        using var timer = new PeriodicTimer(Settings.CleanupInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(token))
            {
                await DeleteAllFinishedAsync(QueueMessageStatus.Completed, Settings.CompletedRetention, token);
                if (token.IsCancellationRequested) break;
                await DeleteAllFinishedAsync(QueueMessageStatus.Failed, Settings.FailedRetention, token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Stopping.
        }
        catch (Exception ex) when (token.IsCancellationRequested)
        {
            LogFailureWhileStopping(ex);
        }
    }

    /// <summary>
    /// Debug, because it is most often the stop itself: a database provider may report a cancelled command as another
    /// exception type (#111). It can also be a real failure, so it must leave a trace (#274).
    /// </summary>
    private void LogFailureWhileStopping(Exception ex)
        => Logger.LogDebug(ex, "Endpoint '{Name}' got an exception while its listener was stopping; usually this is the database driver reporting the cancelled command", EndpointName);

    private async Task DeleteAllFinishedAsync(QueueMessageStatus status, TimeSpan retention, CancellationToken token)
    {
        if (retention == TimeSpan.Zero) return;

        var olderThanSeconds = (int)Math.Ceiling(retention.TotalSeconds);
        try
        {
            var total = 0;
            int deleted;
            do
            {
                deleted = await DeleteFinishedAsync(status, olderThanSeconds, token);
                total += deleted;
            }
            while (deleted >= Settings.CleanupBatchSize);

            Logger.LogDebug("Deleted {Count} old {Status} row(s) on endpoint '{Name}'", total, status, EndpointName);
        }
        catch (Exception ex) when (!token.IsCancellationRequested)
        {
            Logger.LogError(ex, "Deleting old {Status} rows on endpoint '{Name}' failed; retrying at the next interval. Messages are not affected", status, EndpointName);
        }
    }

    private static void ValidateSettings(ILeasedQueueSettings settings)
    {
        // 0 claims nothing, so the queue stalls without an error; below 0 every poll fails (#204).
        if (settings.BatchSize < 1)
            throw new ArgumentException("BatchSize must be at least 1.", nameof(settings));
        if (settings.MaxConcurrentCalls < 1)
            throw new ArgumentException("MaxConcurrentCalls must be at least 1.", nameof(settings));

        ValidateRetention(settings.CompletedRetention, nameof(settings.CompletedRetention));
        ValidateRetention(settings.FailedRetention, nameof(settings.FailedRetention));

        if (settings.CleanupInterval != TimeSpan.Zero
            && (settings.CleanupInterval < MinCleanupInterval || settings.CleanupInterval > MaxCleanupInterval))
            throw new ArgumentException($"CleanupInterval must be zero (no cleanup) or between {MinCleanupInterval} and {MaxCleanupInterval}.", nameof(settings));
        if (settings.CleanupBatchSize < 1)
            throw new ArgumentException("CleanupBatchSize must be at least 1.", nameof(settings));
    }

    private static void ValidateRetention(TimeSpan retention, string name)
    {
        if (retention < TimeSpan.Zero || retention.TotalSeconds > int.MaxValue)
            throw new ArgumentException($"{name} must be zero (keep forever) or positive, and at most {int.MaxValue} seconds.", name);
    }

    private QueueMessageOutcome ToOutcome(QueueMessage message, ProcessResult result) => result switch
    {
        ProcessResult.Completed => new QueueMessageOutcome.Completed(message),
        ProcessResult.DeadLetter dead => DeadLettered(WithPayload(message, dead.WholeMessage), result),
        ProcessResult.Retry retry when message.AttemptCount >= Settings.MaxRetryCount => RetriesExhausted(WithPayload(message, retry.WholeMessage), result),
        ProcessResult.Retry => new QueueMessageOutcome.RetryLater(message, result.FailureText ?? "Retry requested without a description")
    };

    /// <summary>The message to keep as failed: a split message's last part becomes the whole message (#254).</summary>
    private static QueueMessage WithPayload(QueueMessage message, byte[]? whole) => whole is null ? message : message with { Payload = whole };

    private QueueMessageOutcome.Failed DeadLettered(QueueMessage message, ProcessResult result)
    {
        Logger.LogWarning("Message {MessageId} on endpoint '{Name}' dead-lettered (marked Failed): {Failure}",
            message.MessageId, EndpointName, result.FailureText);
        return new QueueMessageOutcome.Failed(message, result.FailureText);
    }

    private QueueMessageOutcome.Failed RetriesExhausted(QueueMessage message, ProcessResult result)
    {
        Logger.LogWarning("Message {MessageId} on endpoint '{Name}' marked Failed after {Attempts} attempts (terminal state); last error: {Error}",
            message.MessageId, EndpointName, message.AttemptCount, result.FailureText);
        return new QueueMessageOutcome.Failed(message, result.FailureText);
    }

    /// <summary>The messages were handled, so record their outcomes even though the loop is stopping (fresh token).</summary>
    private async Task FinalizeOnShutdownAsync(List<QueueMessageOutcome> outcomes)
    {
        if (outcomes.Count == 0) return;

        try
        {
            using var cts = new CancellationTokenSource(ShutdownFinalizeTimeout);
            await FinalizeAsync(outcomes, cts.Token);
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex, "Could not record results of {Count} message(s) on endpoint '{Name}' during shutdown; they will be redelivered after their lease expires",
                outcomes.Count, EndpointName);
        }
    }
}
