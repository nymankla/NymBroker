using System.Data.Common;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;
using NymBroker.Core.Scheduling;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Impl;
using NymBroker.Core.Outbox;

namespace NymBroker.Tests;

/// <summary>
/// A failed <c>StartAsync</c> leaves nothing running and nothing waiting, and a background loop that is stopped while
/// a store call is being cancelled does not report a crash.
/// </summary>
public sealed class BrokerStartRollbackTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private sealed class Ping { public int Value { get; set; } }

    /// <summary>Shared by the endpoints of one broker: the endpoint started as number <see cref="FailAt"/> throws.</summary>
    private sealed class StartPlan
    {
        public int FailAt { get; set; } = 2;
        public int Started;

        /// <summary>The failing start waits for this first.</summary>
        public Task FailWhen { get; init; } = Task.CompletedTask;

        public async Task FailAsync()
        {
            await FailWhen.WaitAsync(Timeout, Ct);
            throw new IOException("transport unavailable");
        }
    }

    private sealed class PlannedEndPoint(StartPlan plan) : IEndPointEventDriven
    {
        private Func<byte[], CancellationToken, Task<ProcessResult>>? _handler;

        public EndpointMode Mode => EndpointMode.ReadWrite;
        public bool Listening { get; private set; }
        public int StopCalls { get; private set; }
        public TaskCompletionSource Stopped { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The result of a message delivered as soon as the endpoint listens, while the broker is still starting.</summary>
        public Task<ProcessResult>? EarlyDelivery { get; private set; }

        /// <summary>The early delivery was not processed before the start went on.</summary>
        public bool EarlyDeliveryWaited { get; private set; }

        public Task PostAsync(byte[] message, CancellationToken ct = default) => Task.CompletedTask;
        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());

        public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
        {
            if (Interlocked.Increment(ref plan.Started) == plan.FailAt)
                return plan.FailAsync();

            Listening = true;
            _handler = handler;
            EarlyDelivery = handler("{}"u8.ToArray(), CancellationToken.None);
            EarlyDeliveryWaited = !EarlyDelivery.IsCompleted;
            return Task.CompletedTask;
        }

        /// <summary>The result of a message that arrives while the listener is being stopped.</summary>
        public ProcessResult? DeliveryWhileStopping { get; private set; }

        public async Task StopListeningAsync()
        {
            StopCalls++;
            if (_handler is not null)
                DeliveryWhileStopping = await _handler("{}"u8.ToArray(), CancellationToken.None);
            Listening = false;
            Stopped.TrySetResult();
        }

        /// <summary>Forgets the delivery of an earlier start, so only a later start's delivery is left.</summary>
        public void ForgetDelivery() => EarlyDelivery = null;
    }

    [Fact]
    public async Task StartAsync_AfterANormalStop_HoldsMessagesAgain_UntilTheStartFails()
    {
        // #188: the gate of the first, successful start stayed completed, so the second start let messages through.
        var plan = new StartPlan { FailAt = -1 };
        var endpoints = new[] { new PlannedEndPoint(plan), new PlannedEndPoint(plan) };
        var broker = CreateBroker();
        broker.AddEndpoint("A", endpoints[0]);
        broker.AddEndpoint("B", endpoints[1]);
        await broker.StartAsync(Ct);
        await broker.StopAsync(CancellationToken.None);
        foreach (var endpoint in endpoints) endpoint.ForgetDelivery();

        plan.Started = 0;
        plan.FailAt = 2;
        await Assert.ThrowsAsync<IOException>(() => broker.StartAsync(Ct));

        var started = Assert.Single(endpoints, e => e.EarlyDelivery is not null);
        Assert.IsType<ProcessResult.Retry>((await started.EarlyDelivery!.WaitAsync(Timeout, Ct)).Value);
    }

    private static NymBrokerImpl CreateBroker()
        => TestBroker.Create(new ServiceCollection().BuildServiceProvider());

    [Fact]
    public async Task StartAsync_AListenerFailsToStart_StopsTheListenersAlreadyStarted()
    {
        var plan = new StartPlan();
        var endpoints = new[] { new PlannedEndPoint(plan), new PlannedEndPoint(plan) };
        var broker = CreateBroker();
        broker.AddEndpoint("A", endpoints[0]);
        broker.AddEndpoint("B", endpoints[1]);

        await Assert.ThrowsAsync<IOException>(() => broker.StartAsync(Ct));

        var started = Assert.Single(endpoints, e => e.EarlyDelivery is not null);
        Assert.False(started.Listening);
        Assert.Equal(1, started.StopCalls);

        // The message it delivered during the start is handed back, not left waiting for a start that never comes.
        var result = await started.EarlyDelivery!.WaitAsync(Timeout, Ct);
        Assert.IsType<ProcessResult.Retry>(result.Value);
    }

    [Fact]
    public async Task StartAsync_AListenerFailsToStart_AMessageArrivingDuringTheRollback_IsNotProcessed()
    {
        // #231: the gate was skipped as soon as the rollback began, so the message was processed and acknowledged.
        var plan = new StartPlan { FailAt = 3 };
        var endpoints = new[] { new PlannedEndPoint(plan), new PlannedEndPoint(plan), new PlannedEndPoint(plan) };
        var broker = CreateBroker();
        for (var i = 0; i < endpoints.Length; i++) broker.AddEndpoint($"E{i}", endpoints[i]);

        await Assert.ThrowsAsync<IOException>(() => broker.StartAsync(Ct));

        var stopped = endpoints.Where(e => e.StopCalls > 0).ToList();
        Assert.Equal(2, stopped.Count);
        Assert.All(stopped, e => Assert.IsType<ProcessResult.Retry>(e.DeliveryWhileStopping!.Value.Value));
    }

    [Fact]
    public async Task StopAsync_AMessageArrivingWhileTheListenerStops_IsProcessed()
    {
        var endpoint = new PlannedEndPoint(new StartPlan { FailAt = -1 });
        var broker = CreateBroker();
        broker.AddEndpoint("A", endpoint);
        await broker.StartAsync(Ct);

        await broker.StopAsync(CancellationToken.None);

        Assert.IsType<ProcessResult.Completed>(endpoint.DeliveryWhileStopping!.Value.Value);
    }

    [Fact]
    public async Task AfterAFailedStart_PublishDoesNotWaitForAStart()
    {
        var plan = new StartPlan { FailAt = 1 };
        var broker = CreateBroker();
        broker.AddEndpoint("A", new PlannedEndPoint(plan));
        await Assert.ThrowsAsync<IOException>(() => broker.StartAsync(Ct));

        // Once the rollback is over: processed as on a broker that was never started.
        await broker.PublishAsync(new Ping { Value = 1 }, Ct).WaitAsync(Timeout, Ct);
    }

    [Fact]
    public async Task StartAsync_AfterAFailedStart_StartsAgain()
    {
        var plan = new StartPlan();
        var endpoints = new[] { new PlannedEndPoint(plan), new PlannedEndPoint(plan) };
        var broker = CreateBroker();
        broker.AddEndpoint("A", endpoints[0]);
        broker.AddEndpoint("B", endpoints[1]);
        await Assert.ThrowsAsync<IOException>(() => broker.StartAsync(Ct));

        plan.FailAt = -1;
        await broker.StartAsync(Ct);
        try
        {
            Assert.All(endpoints, e => Assert.True(e.Listening));
            Assert.All(endpoints, e => Assert.True(e.EarlyDeliveryWaited));
            // Delivered during the second start: held until it finished, then processed.
            foreach (var endpoint in endpoints)
                Assert.IsType<ProcessResult.Completed>((await endpoint.EarlyDelivery!.WaitAsync(Timeout, Ct)).Value);
        }
        finally
        {
            await broker.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BeforeTheFirstStart_PublishDoesNotWaitForAStart()
        => await CreateBroker().PublishAsync(new Ping { Value = 1 }, Ct).WaitAsync(Timeout, Ct);

    [Fact]
    public async Task StartAsync_HoldsAMessageThatArrivesDuringTheStart_ThenProcessesIt()
    {
        var endpoint = new PlannedEndPoint(new StartPlan { FailAt = -1 });
        var broker = CreateBroker();
        broker.AddEndpoint("A", endpoint);

        await broker.StartAsync(Ct);

        Assert.True(endpoint.EarlyDeliveryWaited);
        Assert.IsType<ProcessResult.Completed>((await endpoint.EarlyDelivery!.WaitAsync(Timeout, Ct)).Value);
        await broker.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task StartAsync_Fails_WhileAScheduledActionPublishesWithoutItsToken_DoesNotHang()
    {
        // The rollback waited for the action, which waited for the start gate, which the rollback released only afterwards.
        var broker = CreateBroker();
        var publishing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.AddScheduledAction(TimeSpan.FromMilliseconds(1), async _ =>
        {
            var publish = broker.PublishAsync(new Ping { Value = 1 }, CancellationToken.None);
            publishing.TrySetResult();
            await publish;
        });
        broker.AddEndpoint("A", new PlannedEndPoint(new StartPlan { FailAt = 1, FailWhen = publishing.Task }));

        await Assert.ThrowsAsync<IOException>(() => broker.StartAsync(Ct).WaitAsync(Timeout, Ct));
        await broker.StopAsync(CancellationToken.None).WaitAsync(Timeout, Ct);
    }

    [Fact]
    public async Task StartAsync_Fails_WhileAScheduledActionIsSlowToStop_StopsTheListenersMeanwhile()
    {
        // Until it is stopped, a listener gets Retry at once for every message, which uses up their delivery counts.
        var broker = CreateBroker();
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.AddScheduledAction(TimeSpan.FromMilliseconds(1), _ => { running.TrySetResult(); return release.Task; });
        var plan = new StartPlan { FailWhen = running.Task };
        var endpoints = new[] { new PlannedEndPoint(plan), new PlannedEndPoint(plan) };
        broker.AddEndpoint("A", endpoints[0]);
        broker.AddEndpoint("B", endpoints[1]);

        var start = broker.StartAsync(Ct);
        await Task.WhenAny(endpoints.Select(e => e.Stopped.Task)).WaitAsync(Timeout, Ct);
        Assert.False(start.IsCompleted);   // the action still runs, and the broker waits for it

        release.SetResult();
        await Assert.ThrowsAsync<IOException>(() => start.WaitAsync(Timeout, Ct));
    }

    // #322: neither returned while the action ran.
    [Theory]
    [InlineData(-1)]
    [InlineData(2)]
    public async Task AScheduledActionThatNeverEnds_HoldsUpNeitherAStopNorAFailedStart(int failAt)
    {
        var broker = CreateBroker();
        broker.ScheduledActionStopTimeout = TimeSpan.FromMilliseconds(50);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.AddScheduledAction(TimeSpan.FromMilliseconds(1), _ => { running.TrySetResult(); return Task.Delay(System.Threading.Timeout.Infinite, CancellationToken.None); });
        var plan = new StartPlan { FailAt = failAt, FailWhen = running.Task };
        var endpoints = new[] { new PlannedEndPoint(plan), new PlannedEndPoint(plan) };
        broker.AddEndpoint("A", endpoints[0]);
        broker.AddEndpoint("B", endpoints[1]);

        var start = broker.StartAsync(Ct);
        if (failAt > 0)
        {
            await Assert.ThrowsAsync<IOException>(() => start.WaitAsync(Timeout, Ct));
        }
        else
        {
            await start;
            await running.Task.WaitAsync(Timeout, Ct);
            await broker.StopAsync(CancellationToken.None).WaitAsync(Timeout, Ct);
        }

        Assert.All(endpoints, e => Assert.False(e.Listening));
    }

    [Fact]
    public async Task AfterAStop_PublishDoesNotWaitForAStart()
    {
        var broker = CreateBroker();
        await broker.StartAsync(Ct);
        await broker.StopAsync(CancellationToken.None);

        // Processed as on a broker that was never started, not held for a start that may never come.
        await broker.PublishAsync(new Ping { Value = 1 }, Ct).WaitAsync(Timeout, Ct);
    }

    [Fact]
    public async Task StartAsync_ConfigurationIsInvalid_PublishDoesNotWaitForAStart()
    {
        var broker = CreateBroker();
        broker.SetDeadLetterEndpoint("Missing");
        await Assert.ThrowsAsync<InvalidOperationException>(() => broker.StartAsync(Ct));

        // No consumer, route or topic: processed as "nothing to do", as on a broker that was never started.
        await broker.PublishAsync(new Ping { Value = 1 }, Ct).WaitAsync(Timeout, Ct);
    }

    /// <summary>Reports the cancellation of a claim the way some database providers do: as its own exception type.</summary>
    private sealed class CancelledAsProviderErrorStore : IOutboxStore
    {
        public TaskCompletionSource Claiming { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<IReadOnlyList<ClaimedOutboxMessage>> ClaimAsync(Guid claimId, int maxCount, TimeSpan leaseTimeout, CancellationToken ct = default)
        {
            Claiming.TrySetResult();
            try
            {
                await Task.Delay(System.Threading.Timeout.Infinite, ct);
            }
            catch (OperationCanceledException)
            {
                throw new InvalidOperationException("Operation cancelled by user.");
            }
            return [];
        }

        public Task AddAsync(DbTransaction transaction, OutboxMessage message, CancellationToken ct = default) => Task.CompletedTask;
        public Task MarkSentAsync(long id, Guid claimId, CancellationToken ct = default) => Task.CompletedTask;
        public Task RetryLaterAsync(long id, Guid claimId, TimeSpan delay, string error, CancellationToken ct = default) => Task.CompletedTask;
        public Task MarkFailedAsync(long id, Guid claimId, string error, CancellationToken ct = default) => Task.CompletedTask;
        public Task ReleaseAsync(long id, Guid claimId, CancellationToken ct = default) => Task.CompletedTask;
    }

    /// <summary>A schedule store whose claim reports cancellation as its own exception type.</summary>
    private sealed class CancelledAsProviderErrorScheduleStore : IScheduleStore
    {
        public TaskCompletionSource Claiming { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<DateTimeOffset?> GetLastRunAsync(string name, CancellationToken ct = default) => ValueTask.FromResult<DateTimeOffset?>(null);

        public async ValueTask<bool> TryClaimAsync(string name, DateTimeOffset occurrence, CancellationToken ct = default)
        {
            Claiming.TrySetResult();
            try
            {
                await Task.Delay(System.Threading.Timeout.Infinite, ct);
            }
            catch (OperationCanceledException)
            {
                throw new InvalidOperationException("Operation cancelled by user.");
            }
            return true;
        }
    }

    [Fact]
    public async Task NamedScheduledAction_StoppedWhileTheStoreReportsCancellationAsAnotherException_LogsNoFailure()
    {
        var store = new CancelledAsProviderErrorScheduleStore();
        var logger = new CapturingLogger<NymBrokerImpl>();
        var broker = TestBroker.Create(new ServiceCollection().BuildServiceProvider(), logger: logger);
        broker.SetScheduleStore(store);
        broker.AddNamedScheduledAction("cleanup", new GridTiming(TimeSpan.FromMilliseconds(20)), new ScheduledActionOptions(), _ => Task.CompletedTask);

        await broker.StartAsync(Ct);
        await store.Claiming.Task.WaitAsync(Timeout, Ct);
        await broker.StopAsync(CancellationToken.None);

        Assert.DoesNotContain(logger.Entries, e => e.Level >= LogLevel.Error);
    }

    [Fact]
    public async Task FileEndPoint_StartFailsBecauseTheFolderIsGone_CanBeStartedAgain()
    {
        var folder = Path.Combine(Path.GetTempPath(), $"nymbroker-start-{Guid.NewGuid():N}");
        var endpoint = new FileEndPoint("F", new FileSettings { ReadPath = folder, PostPath = folder, IsAbsolutePath = true, PollInterval = TimeSpan.Zero },
            NullLogger<FileEndPoint>.Instance);
        Task<ProcessResult> Handle(byte[] raw, CancellationToken ct) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        try
        {
            Directory.Delete(folder);
            await Assert.ThrowsAnyAsync<Exception>(() => endpoint.StartListeningAsync(Handle, Ct));

            // Not "already listening": the failed start left no reader loop behind.
            Directory.CreateDirectory(folder);
            await endpoint.StartListeningAsync(Handle, Ct);
        }
        finally
        {
            await endpoint.StopListeningAsync();
            if (Directory.Exists(folder)) Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task OutboxDispatcher_StoppedWhileTheStoreReportsCancellationAsAnotherException_LogsNoFailure()
    {
        var store = new CancelledAsProviderErrorStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(store, CreateBroker(), new OutboxOptions(), logger);

        await dispatcher.StartAsync(Ct);
        await store.Claiming.Task.WaitAsync(Timeout, Ct);
        await dispatcher.StopAsync(CancellationToken.None);

        Assert.DoesNotContain(logger.Entries, e => e.Level >= LogLevel.Warning);
    }
}
