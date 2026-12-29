using Microsoft.Extensions.Logging;
using NymBroker.Core.Impl;
using NymBroker.Core.Scheduling;

namespace NymBroker.Tests;

/// <summary><see cref="ScheduledActionRunner"/> on its own, without a broker (#259).</summary>
public sealed class ScheduledActionRunnerTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(20);
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly CapturingLogger<ScheduledActionRunner> _logger = new();
    private readonly ScheduledActionRunner _runner;

    public ScheduledActionRunnerTests() => _runner = new ScheduledActionRunner(_logger);

    [Fact]
    public async Task Action_RunsOnlyBetweenStartAndStop()
    {
        using var runs = new SemaphoreSlim(0);
        _runner.Add(Interval, _ => { runs.Release(); return Task.CompletedTask; });
        Assert.False(await runs.WaitAsync(Interval * 5, Ct));

        _runner.Start(CancellationToken.None);
        Assert.True(await runs.WaitAsync(Timeout, Ct));
        await _runner.StopAsync();
        while (await runs.WaitAsync(0, Ct)) { }

        Assert.False(await runs.WaitAsync(Interval * 5, Ct));
    }

    [Fact]
    public async Task Stop_CancelsEveryAction_BeforeItWaitsForOne()
    {
        var secondCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var started = new SemaphoreSlim(0);
        _runner.Add(Interval, async _ => { started.Release(); await secondCancelled.Task; });
        _runner.Add(Interval, async token =>
        {
            started.Release();
            try { await Task.Delay(System.Threading.Timeout.Infinite, token); }
            finally { secondCancelled.TrySetResult(); }
        });
        _runner.Start(CancellationToken.None);
        for (var i = 0; i < 2; i++) Assert.True(await started.WaitAsync(Timeout, Ct));

        await _runner.StopAsync().WaitAsync(Timeout, Ct);
    }

    [Fact]
    public async Task Stop_ACancellationCallbackThatThrows_IsLogged_AndTheStopStillWaitsForTheAction()
    {
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = false;
        _runner.Add(Interval, async token =>
        {
            await using var callback = token.Register(() => throw new InvalidOperationException("callback failed"));
            running.TrySetResult();
            try { await Task.Delay(System.Threading.Timeout.Infinite, token); }
            finally { await Task.Delay(50, CancellationToken.None); finished = true; }
        });
        _runner.Start(CancellationToken.None);
        await running.Task.WaitAsync(Timeout, Ct);

        await _runner.StopAsync().WaitAsync(Timeout, Ct);

        Assert.True(finished);
        Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Error);
    }

    // #322: the wait had no limit, so the listeners were never stopped either.
    [Fact]
    public async Task Stop_AnActionThatIgnoresItsToken_IsAbandoned_AndRunsNoMore()
    {
        using var runs = new SemaphoreSlim(0);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _runner.StopTimeout = TimeSpan.FromMilliseconds(50);
        _runner.AddNamed("stubborn", new GridTiming(Interval), new ScheduledActionOptions(), _ => { runs.Release(); return release.Task; });
        _runner.Start(CancellationToken.None);
        Assert.True(await runs.WaitAsync(Timeout, Ct));

        await _runner.StopAsync().WaitAsync(Timeout, Ct);

        Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Warning && e.Message.Contains("'stubborn' was still working", StringComparison.Ordinal));
        release.SetException(new InvalidOperationException("boom"));
        await DeferredContract.WaitUntilAsync(() => _logger.Entries.Any(e => e.Message.Contains("'stubborn' has finished", StringComparison.Ordinal)), Timeout);
        Assert.False(await runs.WaitAsync(Interval * 5, Ct));
        var failure = Assert.Single(_logger.Entries, e => e.Level >= LogLevel.Error);
        Assert.EndsWith("its schedule has been stopped", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ActionAddedWhileRunning_StartsAtOnce()
    {
        using var runs = new SemaphoreSlim(0);
        _runner.Start(CancellationToken.None);

        _runner.Add(Interval, _ => { runs.Release(); return Task.CompletedTask; });

        Assert.True(await runs.WaitAsync(Timeout, Ct));
        await _runner.StopAsync();
    }

    [Fact]
    public async Task FailingAction_IsLogged_AndRunsAgain()
    {
        using var runs = new SemaphoreSlim(0);
        _runner.Add(Interval, _ => { runs.Release(); throw new InvalidOperationException("boom"); });
        _runner.Start(CancellationToken.None);

        Assert.True(await runs.WaitAsync(Timeout, Ct));
        Assert.True(await runs.WaitAsync(Timeout, Ct));
        await _runner.StopAsync();

        Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Error && e.Exception is InvalidOperationException);
    }

    [Fact]
    public void Describe_ListsTheActions_WithTheirNextRun()
    {
        var now = new DateTimeOffset(2026, 3, 1, 12, 0, 0, TimeSpan.Zero);
        _runner.Add(TimeSpan.FromMinutes(1), _ => Task.CompletedTask);
        _runner.AddNamed("report", new GridTiming(TimeSpan.FromHours(1)),
            new ScheduledActionOptions { MissedRuns = MissedRunPolicy.RunOnce }, _ => Task.CompletedTask);

        var actions = _runner.Describe(now);

        Assert.Equal([null, "report"], actions.Select(a => a.Name));
        Assert.Null(actions[0].NextRun);   // counted from the start, so not known here
        Assert.Equal(MissedRunPolicy.RunOnce, actions[1].MissedRuns);
        Assert.InRange(actions[1].NextRun!.Value, now, now.AddHours(1));
    }
}
