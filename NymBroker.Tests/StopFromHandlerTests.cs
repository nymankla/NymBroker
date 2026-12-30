using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NymBroker.Core.Consume;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Endpoint.Sqlite;

namespace NymBroker.Tests;

/// <summary>
/// <c>StopAsync</c> called while a message is handled. <see cref="StopFromHandlerContract"/> runs here for Memory and File, and
/// in the tests of each other endpoint.
/// </summary>
public sealed class StopFromHandlerTests : IAsyncDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    private readonly SqliteTestDb.TempFile _db = new();
    private readonly CapturingLogger<NymBrokerImpl> _logger = new();
    private readonly HandlingConsumer _consumer = new();
    private readonly ServiceProvider _services;
    private readonly SqliteEndPoint _endpoint;
    private readonly NymBrokerImpl _broker;

    public StopFromHandlerTests()
    {
        _services = new ServiceCollection().AddKeyedSingleton<IMessageConsumer>("consumer", _consumer).BuildServiceProvider();
        _broker = TestBroker.Create(_services, _logger);
        _endpoint = new SqliteEndPoint("queue",
            new SqliteSettings { ConnectionString = _db.ConnectionString, PollInterval = TimeSpan.FromMilliseconds(10) }, NullLogger<SqliteEndPoint>.Instance);
        _broker.AddEndpoint("queue", _endpoint);
        _broker.RegisterConsumer(typeof(Command), "consumer");
    }

    public sealed class Command
    {
        public string Text { get; set; } = "";
    }

    private sealed class HandlingConsumer : IConsume<Command>
    {
        public Func<string, Task> Handle { get; set; } = _ => Task.CompletedTask;

        public Task ConsumeAsync(Command message, IMessageContext context, CancellationToken ct = default) => Handle(message.Text);
    }

    private int StopWarnings => _logger.Entries.Count(e => e.Level == LogLevel.Warning && e.Message.StartsWith("StopAsync was called by the handler", StringComparison.Ordinal));

    [Fact]
    public async Task StopAwaitedByAConsumer_OnMemory_Returns()
    {
        var endpoint = new MemoryQueueEndPoint("queue");
        await StopFromHandlerContract.AwaitedStop_ReturnsAndTheBrokerStops(endpoint);
    }

    [Fact]
    public async Task StopAwaitedByAConsumer_OnFile_ReturnsAndTheFileIsHandled()
    {
        var folder = Directory.CreateTempSubdirectory("nymbroker-stop-").FullName;
        try
        {
            var endpoint = new FileEndPoint("queue",
                new FileSettings { ReadPath = folder, PostPath = folder, IsAbsolutePath = true, PollInterval = TimeSpan.FromMilliseconds(10) }, NullLogger<FileEndPoint>.Instance);
            await StopFromHandlerContract.AwaitedStop_ReturnsAndTheBrokerStops(endpoint);

            Assert.Equal(".processed", Path.GetExtension(Assert.Single(Directory.GetFiles(folder))));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public Task StopAwaitedByItsOwnHandler_OnMemory_ReturnsAndTheEndpointStops()
        => StopFromHandlerContract.AwaitedStopOfItsOwnEndpoint_ReturnsAndTheEndpointStops(new MemoryQueueEndPoint("queue"));

    [Fact]
    public async Task StopAwaitedByItsOwnHandler_OnFile_ReturnsAndTheEndpointStops()
    {
        var folder = Directory.CreateTempSubdirectory("nymbroker-stop-").FullName;
        try
        {
            await StopFromHandlerContract.AwaitedStopOfItsOwnEndpoint_ReturnsAndTheEndpointStops(new FileEndPoint("queue",
                new FileSettings { ReadPath = folder, PostPath = folder, IsAbsolutePath = true, PollInterval = TimeSpan.FromMilliseconds(10) }, NullLogger<FileEndPoint>.Instance));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task StopOfItsOwnEndpointNotAwaited_NoFurtherMessageIsHandled()
    {
        var handled = 0;
        Task? stop = null;
        for (var i = 0; i < 3; i++) await _endpoint.PostAsync("{}"u8.ToArray(), Ct);
        await _endpoint.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            Volatile.Write(ref stop, _endpoint.StopListeningAsync());
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, Ct);

        await TestWait.UntilAsync(() => Task.FromResult(Volatile.Read(ref stop) is { IsCompleted: true }), Timeout);
        await _endpoint.StopListeningAsync().WaitAsync(Timeout, Ct);

        Assert.Equal(1, Volatile.Read(ref handled));
        Assert.Equal(1, (await _endpoint.GetCountsAsync(Ct)).Completed);
    }

    [Fact]
    public Task RestartAwaitedByAConsumer_OnMemory_BrokerRunsAgain()
        => StopFromHandlerContract.AwaitedRestart_TheBrokerRunsAgain(new MemoryQueueEndPoint("queue"));

    /// <summary>An endpoint waits only 3 seconds for a stop that its own handler asked for, but the broker's stop is not that.</summary>
    [Fact]
    public async Task StopAwaitedByAConsumerThatWorksOn_BrokerIsNotStoppedBeforeItHasReturned()
    {
        _broker.HandlerStopWait = TimeSpan.FromMilliseconds(50);
        var stoppedEarly = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _consumer.Handle = async _ =>
        {
            await _broker.StopAsync(Ct);
            await Task.Delay(TimeSpan.FromSeconds(3.5), CancellationToken.None);
            stoppedEarly.SetResult(_logger.Entries.Any(e => e.Message == "Broker stopped"));
        };
        await PostAndStartAsync("stop");

        Assert.False(await stoppedEarly.Task.WaitAsync(Timeout, Ct));
        await _broker.StopAsync(Ct).WaitAsync(Timeout, Ct);
        Assert.Equal(1, (await _endpoint.GetCountsAsync(Ct)).Completed);
    }

    [Fact]
    public async Task TwoRestartsAtOnce_BrokerRunsAgain()
    {
        _broker.HandlerStopWait = TimeSpan.FromMilliseconds(50);
        var memory = new MemoryQueueEndPoint("memory");   // hands over what is queued while it stops, so both handlers ask for a restart
        _broker.AddEndpoint("memory", memory);
        var restarts = 0;
        _consumer.Handle = async text =>
        {
            if (text != "restart") return;
            await _broker.StopAsync(Ct);
            await _broker.StartAsync(Ct);
            Interlocked.Increment(ref restarts);
        };
        await _broker.PostAsync("memory", new Command { Text = "restart" }, Ct);
        await _broker.PostAsync("memory", new Command { Text = "restart" }, Ct);
        await _broker.StartAsync(Ct);

        await TestWait.UntilAsync(() => Task.FromResult(_logger.Entries.Count(e => e.Message == "Broker started") == 3), Timeout);

        Assert.Equal(2, Volatile.Read(ref restarts));
        Assert.True(_broker.Describe().Started);
        await _broker.StopAsync(Ct);
    }

    [Fact]
    public async Task StartByAHandler_OnARunningBroker_DoesNothing()
    {
        var thrown = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        _consumer.Handle = async _ => thrown.SetResult(await Record.ExceptionAsync(() => _broker.StartAsync(Ct)));
        await PostAndStartAsync("start");

        Assert.Null(await thrown.Task.WaitAsync(Timeout, Ct));
        await _broker.StopAsync(Ct).WaitAsync(Timeout, Ct);
        Assert.Equal(1, _logger.Entries.Count(e => e.Message == "Broker started"));
    }

    [Fact]
    public async Task StopWhileAHandlersRestartHangs_CancelsTheStart()
    {
        _broker.HandlerStopWait = TimeSpan.FromMilliseconds(50);
        _broker.HandlerStartGrace = TimeSpan.FromMilliseconds(50);
        var unreachable = new HangingOnItsSecondStart();
        _broker.AddEndpoint("unreachable", unreachable);
        _consumer.Handle = async _ =>
        {
            await _broker.StopAsync(Ct);
            await _broker.StartAsync(Ct).WaitAsync(Timeout, CancellationToken.None);
        };
        await PostAndStartAsync("restart");
        await unreachable.Hanging.Task.WaitAsync(Timeout, Ct);

        await _broker.StopAsync(Ct).WaitAsync(Timeout, Ct);

        Assert.False(_broker.Describe().Started);
    }

    [Fact]
    public async Task StartByAHandler_WhileSomebodyElseStopsTheBroker_Throws()
    {
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thrown = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        _consumer.Handle = async text =>
        {
            running.SetResult();
            await stopping.Task;
            _ = _broker.StopAsync(Ct);   // its own stop doesn't change that the host wants the broker stopped
            thrown.SetResult(await Record.ExceptionAsync(() => _broker.StartAsync(Ct).WaitAsync(Timeout, CancellationToken.None)));
        };
        await PostAndStartAsync("restart");
        await running.Task.WaitAsync(Timeout, Ct);

        var stop = _broker.StopAsync(Ct);
        stopping.SetResult();
        await stop.WaitAsync(Timeout, Ct);

        Assert.IsType<InvalidOperationException>(await thrown.Task.WaitAsync(Timeout, Ct));
        Assert.False(_broker.Describe().Started);
    }

    [Fact]
    public async Task RestartByWorkAHandlerLeftBehind_CanBeAwaited_ButNotAfterAStopFromOutside()
    {
        ExecutionContext? leftBehind = null;
        _consumer.Handle = _ =>
        {
            leftBehind = ExecutionContext.Capture();
            return Task.CompletedTask;
        };
        await PostAndStartAsync("first");
        await TestWait.UntilAsync(async () => (await _endpoint.GetCountsAsync(Ct)).Completed == 1, Timeout);

        await LeftBehind(() => _broker.StopAsync(Ct));
        Assert.False(_broker.Describe().Started);
        await LeftBehind(() => _broker.StartAsync(Ct));
        Assert.True(_broker.Describe().Started);

        await _broker.StopAsync(Ct).WaitAsync(Timeout, Ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => LeftBehind(() => _broker.StartAsync(Ct)));
        Assert.False(_broker.Describe().Started);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _broker.StartAsync(new CancellationToken(canceled: true)));
        await Assert.ThrowsAsync<InvalidOperationException>(() => LeftBehind(() => _broker.StartAsync(Ct)));   // that start never ran

        await _broker.StartAsync(Ct);   // from outside: allowed again
        await LeftBehind(() => _broker.StopAsync(Ct));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => LeftBehind(() => _broker.StartAsync(new CancellationToken(canceled: true))));
        await LeftBehind(() => _broker.StartAsync(Ct));
        Assert.True(_broker.Describe().Started);
        await _broker.StopAsync(Ct).WaitAsync(Timeout, Ct);

        async Task LeftBehind(Func<Task> request)
        {
            Task? requested = null;
            ExecutionContext.Run(leftBehind!, _ => requested = request(), null);
            await requested!.WaitAsync(Timeout, Ct);
        }
    }

    [Fact]
    public async Task StopAfterAHandlersRestart_KeepsTheBrokerStopped()
    {
        _broker.HandlerStopWait = TimeSpan.FromMilliseconds(50);
        var restarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _consumer.Handle = async _ =>
        {
            await _broker.StopAsync(Ct);
            await _broker.StartAsync(Ct).WaitAsync(Timeout, CancellationToken.None);
            restarted.SetResult();
            await release.Task;
        };
        await PostAndStartAsync("restart");
        await restarted.Task.WaitAsync(Timeout, Ct);

        var stop = _broker.StopAsync(Ct);   // as the host does when the application shuts down
        release.SetResult();
        await stop.WaitAsync(Timeout, Ct);

        await TestWait.UntilAsync(() => Task.FromResult(_logger.Entries.Any(e => e.Message.StartsWith("The broker does not start as a message handler or scheduled action had asked", StringComparison.Ordinal))), Timeout);
        Assert.False(_broker.Describe().Started);
    }

    [Fact]
    public async Task StopStartedButNotAwaited_FinishesAfterTheHandler_WithoutAWarning()
    {
        var stopping = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = false;
        _consumer.Handle = async _ =>
        {
            stopping.SetResult(_broker.StopAsync(Ct));
            await Task.Delay(300, Ct);
            handled = true;
        };
        await PostAndStartAsync("stop");

        await (await stopping.Task.WaitAsync(Timeout, Ct)).WaitAsync(Timeout, Ct);

        Assert.True(handled);
        Assert.Equal(1, (await _endpoint.GetCountsAsync(Ct)).Completed);
        Assert.Equal(0, StopWarnings);
    }

    [Fact]
    public async Task StopFromWorkLeftBehindByAFinishedHandler_WaitsForTheRunningOnes()
    {
        _broker.HandlerStopWait = TimeSpan.FromMilliseconds(50);
        ExecutionContext? leftBehind = null;
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _consumer.Handle = async text =>
        {
            if (text == "first")
            {
                leftBehind = ExecutionContext.Capture();
                return;
            }
            running.SetResult();
            await release.Task;
        };
        await PostAndStartAsync("first", "second");
        await running.Task.WaitAsync(Timeout, Ct);

        Task? stop = null;
        ExecutionContext.Run(leftBehind!, _ => stop = _broker.StopAsync(Ct), null);
        await Task.Delay(400, Ct);
        var stoppedEarly = stop!.IsCompleted;
        release.SetResult();   // before the asserts: the endpoint's dispose waits for this handler
        await stop.WaitAsync(Timeout, Ct);

        Assert.False(stoppedEarly, "The first handler has returned, so the stop can wait for the second.");
        Assert.Equal(0, StopWarnings);
    }

    [Fact]
    public async Task StopAwaitedByAHandler_WhenAnEndpointFailsToStop_LogsTheFailure()
    {
        _broker.HandlerStopWait = TimeSpan.FromMilliseconds(50);
        _broker.AddEndpoint("broken", new FailingToStop());
        _consumer.Handle = _ => _broker.StopAsync(Ct).WaitAsync(Timeout, CancellationToken.None);   // bounded: a hang fails only this test
        await PostAndStartAsync("stop");

        await TestWait.UntilAsync(() => Task.FromResult(_logger.Entries.Any(e => e.Message == "The stop that a message handler or scheduled action had asked for failed")), Timeout);

        Assert.Equal(1, StopWarnings);
        Assert.Equal("broken", _logger.Entries.Single(e => e.Message == "The stop that a message handler or scheduled action had asked for failed").Exception!.Message);
    }

    private async Task PostAndStartAsync(params string[] texts)
    {
        foreach (var text in texts)
            await _broker.PostAsync("queue", new Command { Text = text }, Ct);
        await _broker.StartAsync(Ct);
    }

    private sealed class FailingToStop : IEndPointEventDriven
    {
        public EndpointMode Mode => EndpointMode.ReadOnly;
        public Task PostAsync(byte[] message, CancellationToken ct = default) => Task.CompletedTask;
        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult(HealthCheckResult.Healthy());
        [Obsolete("Call HealthCheckAsync.")]
        public IHealthCheckResult HealthCheck() => HealthCheckResult.Healthy();
        public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct) => Task.CompletedTask;
        public Task StopListeningAsync() => throw new InvalidOperationException("broken");
    }

    private sealed class HangingOnItsSecondStart : IEndPointEventDriven
    {
        private int _starts;

        public TaskCompletionSource Hanging { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public EndpointMode Mode => EndpointMode.ReadOnly;
        public Task PostAsync(byte[] message, CancellationToken ct = default) => Task.CompletedTask;
        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult(HealthCheckResult.Healthy());
        [Obsolete("Call HealthCheckAsync.")]
        public IHealthCheckResult HealthCheck() => HealthCheckResult.Healthy();
        public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
        {
            if (Interlocked.Increment(ref _starts) == 1) return Task.CompletedTask;
            Hanging.TrySetResult();
            return Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, ct);
        }
        public Task StopListeningAsync() => Task.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        await _endpoint.DisposeAsync();
        await _services.DisposeAsync();
        _db.Dispose();
    }
}
