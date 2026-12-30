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

        await TestWait.UntilAsync(() => Task.FromResult(_logger.Entries.Any(e => e.Message == "The stop that a message handler had asked for failed")), Timeout);

        Assert.Equal(1, StopWarnings);
        Assert.Equal("broken", _logger.Entries.Single(e => e.Message == "The stop that a message handler had asked for failed").Exception!.Message);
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

    public async ValueTask DisposeAsync()
    {
        await _endpoint.DisposeAsync();
        await _services.DisposeAsync();
        _db.Dispose();
    }
}
