using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Impl;
using NymBroker.Core.Scheduling;

namespace NymBroker.Tests;

/// <summary>
/// <c>StopAsync</c> and <c>StartAsync</c> called by a scheduled action. A stop waits for the running actions, so an action that
/// awaited it held it up until the broker gave up waiting for the action, after 30 seconds.
/// </summary>
public sealed class StopFromScheduledActionTests : IAsyncDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);   // less than the 30 s that a stop waits for an action

    private readonly CapturingLogger<NymBrokerImpl> _logger = new();
    private readonly ServiceProvider _services = new ServiceCollection().BuildServiceProvider();
    private readonly NymBrokerImpl _broker;

    public StopFromScheduledActionTests()
    {
        _broker = TestBroker.Create(_services, _logger);
        _broker.HandlerStopWait = TimeSpan.FromMilliseconds(100);
    }

    public enum Kind { Interval, Named }   // a cron action runs once a minute at most, too slow for a test

    private void Add(Kind kind, Func<CancellationToken, Task> action)
    {
        _ = kind switch
        {
            Kind.Interval => _broker.AddScheduledAction(TimeSpan.FromMilliseconds(20), action),
            _ => _broker.AddNamedScheduledAction("stopper", new GridTiming(TimeSpan.FromMilliseconds(20)), new ScheduledActionOptions(), action)
        };
    }

    private int Logged(string start) => _logger.Entries.Count(e => e.Message.StartsWith(start, StringComparison.Ordinal));

    [Theory]
    [InlineData(Kind.Interval, "every 00:00:00.0200000")]
    [InlineData(Kind.Named, "stopper")]
    public async Task AwaitedStop_ReturnsAndTheBrokerStops(Kind kind, string name)
    {
        var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Add(kind, async ct =>
        {
            await _broker.StopAsync(ct);
            returned.SetResult();
        });
        await _broker.StartAsync(Ct);

        await returned.Task.WaitAsync(Timeout, Ct);
        await _broker.StopAsync(Ct).WaitAsync(Timeout, Ct);   // from outside: waits until the first stop has finished

        Assert.False(_broker.Describe().Started);
        Assert.Equal(1, Logged("Broker stopped"));
        var warning = Assert.Single(_logger.Entries, e => e.Level >= LogLevel.Warning);
        Assert.StartsWith($"StopAsync was called by the scheduled action '{name}' and returns", warning.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AwaitedRestart_TheBrokerAndTheActionRunAgain()
    {
        var runs = 0;
        var ranAgain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Add(Kind.Interval, async ct =>
        {
            if (Interlocked.Increment(ref runs) > 1)
            {
                ranAgain.TrySetResult();
                return;
            }
            await _broker.StopAsync(ct);
            await _broker.StartAsync(ct);   // with the action's own token, which the stop has cancelled
        });
        await _broker.StartAsync(Ct);

        await ranAgain.Task.WaitAsync(Timeout, Ct);
        await _broker.StopAsync(Ct).WaitAsync(Timeout, Ct);

        Assert.Equal(2, Logged("Broker started"));
        Assert.Equal(0, Logged("Scheduled action"));   // neither abandoned nor failed
    }

    [Fact]
    public async Task StartWhileSomebodyElseStopsTheBroker_ThrowsAndTheBrokerStaysStopped()
    {
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thrown = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        Add(Kind.Interval, async _ =>
        {
            running.SetResult();
            await stopping.Task;
            thrown.SetResult(await Record.ExceptionAsync(() => _broker.StartAsync(CancellationToken.None).WaitAsync(Timeout, CancellationToken.None)));
        });
        await _broker.StartAsync(Ct);
        await running.Task.WaitAsync(Timeout, Ct);

        var stop = _broker.StopAsync(Ct);
        stopping.SetResult();
        await stop.WaitAsync(Timeout, Ct);

        var exception = Assert.IsType<InvalidOperationException>(await thrown.Task.WaitAsync(Timeout, Ct));
        Assert.Contains("the scheduled action 'every", exception.Message, StringComparison.Ordinal);
        Assert.False(_broker.Describe().Started);
    }

    public async ValueTask DisposeAsync()
    {
        await _broker.StopAsync(CancellationToken.None);
        await _services.DisposeAsync();
    }
}
