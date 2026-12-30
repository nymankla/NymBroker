using System.Collections.Concurrent;
using System.Data.Common;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Consume;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Core.Protection;
using NymBroker.Core.Serialize;

namespace NymBroker.Tests;

/// <summary>
/// The <see cref="IQueueReplayer"/> and <see cref="IQueueFailedRemover"/> contract, run against each SQL queue endpoint. A subclass supplies the endpoint, two
/// statements that act on the table directly (as retention or another process would), skips when the database is not
/// available, and drops its table.
/// </summary>
public abstract class FailedMessageContractTests<TEndPoint> : IAsyncLifetime
    where TEndPoint : IEndPointEventDriven, IQueueInspector, IQueueReplayer, IQueueFailedRemover, IAsyncDisposable
{
    protected static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    private readonly List<TEndPoint> _endpoints = [];

    /// <summary>Skips the test unless the database is available.</summary>
    protected abstract void RequireDatabase();

    /// <summary>A new endpoint on this test's table, polling fast.</summary>
    protected abstract TEndPoint CreateEndPoint(int maxRetryCount, TimeSpan lease, bool autoCreateTable);

    /// <summary>Deletes every Failed row, as the retention cleanup does.</summary>
    protected abstract Task DeleteFailedRowsAsync();

    /// <summary>Sets the failure time of every Failed row, as if each had failed again at <paramref name="failedAt"/>.</summary>
    protected abstract Task SetFailedAtAsync(DateTimeOffset failedAt);

    /// <summary>Drops the table (or deletes the database file).</summary>
    protected abstract ValueTask DropTableAsync();

    protected TEndPoint EndPoint(int maxRetryCount = 5, int leaseSeconds = 300, bool autoCreateTable = true)
    {
        var endpoint = CreateEndPoint(maxRetryCount, TimeSpan.FromSeconds(leaseSeconds), autoCreateTable);
        _endpoints.Add(endpoint);
        return endpoint;
    }

    /// <summary>Not about failed messages: it is here because this contract runs against every SQL queue endpoint.</summary>
    [Fact]
    public async Task HealthCheck_WhenTheListenerEndedWithoutAStop_IsUnhealthy()
    {
        RequireDatabase();
        var ep = EndPoint();
        using var listening = new CancellationTokenSource();
        await ep.StartListeningAsync((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), listening.Token);
        Assert.True((await ep.HealthCheckAsync(Ct)).IsHealthy);

        await listening.CancelAsync();
        var deadline = DateTime.UtcNow + Timeout;
        while ((await ep.HealthCheckAsync(Ct)).IsHealthy && DateTime.UtcNow < deadline) await Task.Delay(20, Ct);
        Assert.False((await ep.HealthCheckAsync(Ct)).IsHealthy);

        await ep.StopListeningAsync();
        Assert.True((await ep.HealthCheckAsync(Ct)).IsHealthy);
    }

    /// <summary>Not about failed messages either. Nothing would stop a listener that is started after the dispose.</summary>
    [Fact]
    public async Task AfterDispose_StopAndDisposeDoNothing_AndStartThrows()
    {
        RequireDatabase();
        await OverlappingStopContract.AfterDispose_StopAndDisposeDoNothing_AndStartThrows(EndPoint());
    }

    /// <summary>Not about failed messages either. A stop that throws has still ended the listener, as asked.</summary>
    [Fact]
    public async Task HealthCheck_WhenRestartedAfterAStopThatFailed_IsHealthy()
    {
        RequireDatabase();
        var ep = EndPoint();
        await OverlappingStopContract.StopThatFails_StillWaitsForTheHandler(ep, static ep => ep.StopListeningAsync());
        Assert.True((await ep.HealthCheckAsync(Ct)).IsHealthy);

        await ep.StartListeningAsync((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), Ct);

        Assert.True((await ep.HealthCheckAsync(Ct)).IsHealthy);
        await ep.StopListeningAsync();
    }

    /// <summary>Not about failed messages either: every database must let instances create the table at the same time.</summary>
    [Fact]
    public async Task InstancesStartingTogether_CreateOneTable()
    {
        RequireDatabase();
        TEndPoint[] instances = [.. Enumerable.Range(0, 8).Select(_ => EndPoint())];

        await Task.WhenAll(instances.Select((ep, i) => Task.Run(() => ep.PostAsync(Encoding.UTF8.GetBytes($"m{i}"), Ct), Ct)));

        Assert.All(await Task.WhenAll(instances.Select(ep => ep.GetCountsAsync(Ct))), c => Assert.Equal(instances.Length, c.Pending));
    }

    [Fact]
    public async Task WithoutAutoCreateTable_PostFailsUntilTheTableExists()
    {
        RequireDatabase();
        var ep = EndPoint(autoCreateTable: false);
        await Assert.ThrowsAnyAsync<DbException>(() => ep.PostAsync("early"u8.ToArray(), Ct));

        await EndPoint().GetCountsAsync(Ct);   // creates the table
        await ep.PostAsync("m"u8.ToArray(), Ct);

        Assert.Equal(1, (await ep.GetCountsAsync(Ct)).Pending);
    }

    /// <summary>Not about failed messages either: every database has a listener to wait for.</summary>
    [Fact]
    public async Task StopAwaitedByAConsumer_ReturnsAndTheMessageIsCompleted()
    {
        RequireDatabase();
        var ep = EndPoint();
        await StopFromHandlerContract.AwaitedStop_ReturnsAndTheBrokerStops(ep);
        Assert.Equal(new QueueCounts(0, 0, 0, 0, Completed: 1), await ep.GetCountsAsync(Ct));
    }

    [Fact]
    public async Task StopAwaitedByItsOwnHandler_ReturnsAndTheEndpointStops()
    {
        RequireDatabase();
        var ep = EndPoint();
        await StopFromHandlerContract.AwaitedStopOfItsOwnEndpoint_ReturnsAndTheEndpointStops(ep);
        Assert.True((await ep.HealthCheckAsync(Ct)).IsHealthy);   // the loop ended as asked
    }

    [Fact]
    public async Task RestartAwaitedByAConsumer_BrokerRunsAgain()
    {
        RequireDatabase();
        await StopFromHandlerContract.AwaitedRestart_TheBrokerRunsAgain(EndPoint());
    }

    /// <summary>
    /// #271: two instances kept claiming the batch the other was working on, and no message was ever completed. Not about
    /// failed messages either: it needs every database's claim and finalize statements.
    /// </summary>
    [Fact]
    public async Task ABatchSlowerThanItsLease_OnTwoInstances_HandlesEveryMessageOnce()
    {
        RequireDatabase();
        TEndPoint[] instances = [EndPoint(leaseSeconds: 4), EndPoint(leaseSeconds: 4)];
        var bodies = Enumerable.Range(0, 10).Select(i => $"m{i}").ToList();
        foreach (var body in bodies) await instances[0].PostAsync(Encoding.UTF8.GetBytes(body), Ct);

        var handled = new ConcurrentQueue<string>();
        foreach (var instance in instances)
            await instance.StartListeningAsync(async (raw, ct) =>
            {
                handled.Enqueue(Encoding.UTF8.GetString(raw));
                await Task.Delay(600, ct);   // all ten take 6 s
                return ProcessResult.Completed.Instance;
            }, Ct);

        await TestWait.UntilAsync(async () => (await instances[0].GetCountsAsync(Ct)).Completed == bodies.Count, Timeout);
        Assert.Equal(bodies, handled.Order());
    }

    /// <summary>#271: the claim counts an attempt, which must be taken back for a message that was given back unhandled.</summary>
    [Fact]
    public async Task AMessageGivenBackUnhandled_HasNotUsedAnAttempt()
    {
        RequireDatabase();
        var ep = EndPoint(maxRetryCount: 2, leaseSeconds: 1);
        foreach (var body in new[] { "a", "b", "c" }) await ep.PostAsync(Encoding.UTF8.GetBytes(body), Ct);

        // Each message takes more than half the lease, so "c" is given back twice before its first attempt.
        var handled = new ConcurrentQueue<string>();
        await ep.StartListeningAsync(async (raw, ct) =>
        {
            var body = Encoding.UTF8.GetString(raw);
            handled.Enqueue(body);
            await Task.Delay(600, ct);
            return body == "c" && handled.Count(h => h == "c") == 1
                ? new ProcessResult.Retry(Description: "try later")
                : ProcessResult.Completed.Instance;
        }, Ct);

        await TestWait.UntilAsync(async () => (await ep.GetCountsAsync(Ct)) is { Pending: 0, InProgress: 0 }, Timeout);
        var counts = await ep.GetCountsAsync(Ct);
        Assert.Equal((3, 0), (counts.Completed, counts.Failed));
        Assert.Equal(["a", "b", "c", "c"], handled);
    }

    [Fact]
    public async Task Replay_MovesOnlyTheSelectedRowsBackToPending_AndKeepsTheirEnvelope()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, "a", "b", "c");
        var selected = failed.Where(m => Text(m) != "c").ToList();

        var result = await ep.ReplayFailedAsync(selected, Ct);

        Assert.Equal(selected.Select(m => m.Id), result.Replayed);
        Assert.Empty(result.Skipped);
        var counts = await ep.GetCountsAsync(Ct);
        Assert.Equal((2, 1), (counts.Pending, counts.Failed));
        var pending = (await ep.GetMessagesAsync(QueueInspectionState.Pending, ct: Ct)).Messages;
        Assert.Equal(selected.Select(m => (m.Id, Text(m))), pending.Select(m => (m.Id, Text(m))));
        Assert.All(pending, m =>
        {
            Assert.Equal(0, m.Attempts);
            Assert.StartsWith(DeadLetterReasons.ConsumerFailed, m.LastError);   // kept until the next claim
        });
        Assert.Equal(["c"], (await ep.GetMessagesAsync(QueueInspectionState.Failed, ct: Ct)).Messages.Select(Text));

        var handled = new ConcurrentBag<string>();
        await ep.StartListeningAsync((raw, _) =>
        {
            handled.Add(Encoding.UTF8.GetString(raw));
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, Ct);
        await TestWait.UntilAsync(async () => (await ep.GetCountsAsync(Ct)).Completed == 2, Timeout);
        Assert.Equal(["a", "b"], handled.Order());
        Assert.Equal(1, (await ep.GetCountsAsync(Ct)).Failed);
    }

    private sealed class SplitOrder
    {
        public string Text { get; set; } = "";
    }

    /// <summary>Fails while <paramref name="broken"/>; otherwise hands over what it got.</summary>
    private sealed class SplitOrderConsumer(bool broken) : IConsume<SplitOrder>
    {
        public TaskCompletionSource<string> Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task ConsumeAsync(SplitOrder message, IMessageContext context, CancellationToken ct = default)
        {
            if (broken) throw new InvalidOperationException("broken");
            Received.TrySetResult(message.Text);
            return Task.CompletedTask;
        }
    }

    /// <summary>
    /// Only the last part of a split message is dead-lettered; the others are completed by then. The row must hold the whole
    /// message, or a replay completes the part without calling the consumer (#254). A second broker instance replays it,
    /// so nothing kept in the first one's memory helps.
    /// </summary>
    [Theory]
    [InlineData(false, false)]   // dead-lettered at the first failure
    [InlineData(true, false)]    // retries used up: the endpoint decides, not the broker
    [InlineData(false, true)]
    public async Task ReplayedSplitMessage_IsConsumedByANewBroker(bool retryOnFailure, bool protect)
    {
        RequireDatabase();
        var protector = protect ? new AesGcmPayloadProtector(new AesGcmPayloadProtectorOptions { CurrentKeyId = "k1" }.AddKey("k1", AesGcmPayloadProtectorTests.Key(1))) : null;
        var text = string.Concat(Enumerable.Range(0, 200).Select(i => $"order line {i};"));
        IReadOnlyList<QueueMessageInfo> failed;
        await using (var first = CreateBroker(new SplitOrderConsumer(broken: true), retryOnFailure, protector))
        {
            await first.Broker.PostAsync("queue", new SplitOrder { Text = text }, Ct, splitThresholdBytes: 1000, compress: false);
            Assert.True((await first.EndPoint.GetCountsAsync(Ct)).Pending > 1);
            await first.Broker.StartAsync(Ct);
            failed = await WaitForFailedAsync(first.EndPoint, 1);
        }
        Assert.Equal(!protect, Text(failed[0]).Contains("order line 0;"));   // the whole message, but never as plaintext if it was protected

        var consumer = new SplitOrderConsumer(broken: false);
        await using var second = CreateBroker(consumer, retryOnFailure, protector);
        Assert.Equal([failed[0].Id], (await second.EndPoint.ReplayFailedAsync(failed, Ct)).Replayed);
        await second.Broker.StartAsync(Ct);

        Assert.Equal(text, await consumer.Received.Task.WaitAsync(Timeout, Ct));
        await TestWait.UntilAsync(async () => (await second.EndPoint.GetCountsAsync(Ct)) is { Failed: 0, Pending: 0, InProgress: 0 }, Timeout);
    }

    /// <summary>Throws on the reassembled message, not on its parts.</summary>
    private sealed class FailingFilter : Core.Filter.IMessageFilter
    {
        public IMessageContext? Filter(IMessageContext context)
            => context.MessageType == MessageTypeName.Get(typeof(SplitOrder)) ? throw new InvalidOperationException("filter broken") : context;
    }

    [Fact]
    public async Task SplitMessageThatAFilterThrowsOn_IsKeptWhole()
    {
        RequireDatabase();
        var text = string.Concat(Enumerable.Range(0, 200).Select(i => $"order line {i};"));
        await using var running = CreateBroker(new SplitOrderConsumer(broken: false), retryOnFailure: true, protector: null);
        running.Broker.AddFilter(new FailingFilter());
        await running.Broker.PostAsync("queue", new SplitOrder { Text = text }, Ct, splitThresholdBytes: 1000, compress: false);
        await running.Broker.StartAsync(Ct);

        Assert.Contains(text, Text(Assert.Single(await WaitForFailedAsync(running.EndPoint, 1))));
    }

    private sealed record RunningBroker(NymBrokerImpl Broker, TEndPoint EndPoint, ServiceProvider Services) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Broker.StopAsync(CancellationToken.None);
            await Services.DisposeAsync();
        }
    }

    /// <summary>A broker, not started, whose endpoint <c>queue</c> is a new one on this test's table.</summary>
    private RunningBroker CreateBroker(IConsume<SplitOrder> consumer, bool retryOnFailure, IPayloadProtector? protector)
    {
        var services = new ServiceCollection().AddKeyedSingleton<IMessageConsumer>("consumer", consumer).BuildServiceProvider();
        var broker = TestBroker.Create(services);
        var endpoint = EndPoint(maxRetryCount: 2);
        broker.AddEndpoint("queue", endpoint);
        broker.RegisterConsumer(typeof(SplitOrder), "consumer", ConsumerSettings.Default with { RetryOnFailure = retryOnFailure });
        if (protector is not null) broker.SetPayloadProtection(protector, ["queue"], ["queue"]);
        return new RunningBroker(broker, endpoint, services);
    }

    [Fact]
    public async Task ReplayedMessage_GetsAllItsRetriesAgain()
    {
        RequireDatabase();
        var ep = EndPoint(maxRetryCount: 3);
        await ep.PostAsync("r"u8.ToArray(), Ct);
        var attempts = 0;
        await ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref attempts);
            return Task.FromResult<ProcessResult>(new ProcessResult.Retry(new InvalidOperationException("still broken")));
        }, Ct);
        var failed = await WaitForFailedAsync(ep, 1);
        Assert.Equal(3, failed[0].Attempts);

        Assert.Single((await ep.ReplayFailedAsync(failed, Ct)).Replayed);

        await TestWait.UntilAsync(() => Task.FromResult(Volatile.Read(ref attempts) == 6), Timeout);
        var again = await WaitForFailedAsync(ep, 1);
        Assert.Equal(3, again[0].Attempts);
        Assert.Equal(failed[0].Id, again[0].Id);
    }

    [Fact]
    public async Task StaleSelection_IsSkipped()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, "a", "b");

        Assert.Single((await ep.ReplayFailedAsync([failed[0]], Ct)).Replayed);
        var second = await ep.ReplayFailedAsync(failed, Ct);
        Assert.Equal([failed[1].Id], second.Replayed);
        Assert.Equal([failed[0].Id], second.Skipped);   // already pending

        // Fails again later: the old selection no longer matches its failure time.
        var again = await FailAsync(ep);
        Assert.Equal(2, again.Count);
        await SetFailedAtAsync(failed[0].FailedAt!.Value.AddHours(1));
        var stale = await ep.ReplayFailedAsync(failed, Ct);
        Assert.Empty(stale.Replayed);
        Assert.Equal(failed.Select(m => m.Id), stale.Skipped);
        Assert.Equal(2, (await ep.GetCountsAsync(Ct)).Failed);
    }

    [Fact]
    public async Task MixedSelection_ReportsEachMessage()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, "a", "b");
        await ep.ReplayFailedAsync([failed[0]], Ct);
        var unknown = failed[1] with { Id = Guid.NewGuid().ToString() };

        var result = await ep.ReplayFailedAsync([failed[0], unknown, failed[1]], Ct);

        Assert.Equal([failed[1].Id], result.Replayed);
        Assert.Equal([failed[0].Id, unknown.Id], result.Skipped);
        Assert.Equal(2, (await ep.GetCountsAsync(Ct)).Pending);
    }

    [Fact]
    public async Task ConcurrentReplays_ReplayEachRowOnce()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, [.. Enumerable.Range(0, 20).Select(i => $"m{i}")]);
        var other = EndPoint();

        var results = await Task.WhenAll(
            Task.Run(() => ep.ReplayFailedAsync(failed, Ct), Ct),
            Task.Run(() => other.ReplayFailedAsync(failed, Ct), Ct));

        var replayed = results.SelectMany(r => r.Replayed).ToList();
        Assert.Equal(failed.Select(m => m.Id).Order(), replayed.Order());
        Assert.All(results, r => Assert.Equal(20, r.Replayed.Count + r.Skipped.Count));
        Assert.Equal(20, (await ep.GetCountsAsync(Ct)).Pending);
    }

    [Fact]
    public async Task ReplayRacingRetention_EndsWithEachRowEitherPendingOrDeleted()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, [.. Enumerable.Range(0, 20).Select(i => $"m{i}")]);

        var replay = Task.Run(() => ep.ReplayFailedAsync(failed, Ct), Ct);
        var delete = Task.Run(DeleteFailedRowsAsync, Ct);
        await Task.WhenAll(replay, delete);
        var result = await replay;

        Assert.Equal(20, result.Replayed.Count + result.Skipped.Count);
        var counts = await ep.GetCountsAsync(Ct);
        Assert.Equal((result.Replayed.Count, 0L), (counts.Pending, counts.Failed));
        var pending = (await ep.GetMessagesAsync(QueueInspectionState.Pending, ct: Ct)).Messages.Select(m => m.Id);
        Assert.Equal(result.Replayed.Order(), pending.Order());
    }

    [Fact]
    public async Task InvalidSelections_Throw()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = new QueueMessageInfo(Guid.NewGuid().ToString(), QueueInspectionState.Failed, 1, DateTimeOffset.UtcNow,
            null, DateTimeOffset.UtcNow, "e", ReadOnlyMemory<byte>.Empty);

        await Assert.ThrowsAsync<ArgumentNullException>(() => ep.ReplayFailedAsync(null!, Ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ep.ReplayFailedAsync([], Ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            ep.ReplayFailedAsync([.. Enumerable.Repeat(failed, IQueueInspector.MaxPageSize + 1)], Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => ep.ReplayFailedAsync([failed with { State = QueueInspectionState.Pending }], Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => ep.ReplayFailedAsync([failed with { FailedAt = null }], Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => ep.ReplayFailedAsync([failed with { Id = "not-a-guid" }], Ct));
    }

    // --- Removing ---

    [Fact]
    public async Task Remove_DeletesOnlyTheSelectedFailedRows()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, "a", "b", "c");
        await ep.PostAsync("pending"u8.ToArray(), Ct);
        var selected = failed.Where(m => Text(m) != "b").ToList();

        var result = await ep.RemoveFailedAsync(selected, Ct);

        Assert.Equal(selected.Select(m => m.Id), result.Removed);
        Assert.Empty(result.Skipped);
        Assert.Equal(["b"], (await ep.GetMessagesAsync(QueueInspectionState.Failed, ct: Ct)).Messages.Select(Text));
        var counts = await ep.GetCountsAsync(Ct);
        Assert.Equal((1L, 1L), (counts.Pending, counts.Failed));
    }

    [Fact]
    public async Task Remove_SkipsAReplayedMessage_AndAStaleFailureTime()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, "a", "b", "c");
        await ep.ReplayFailedAsync([failed[0]], Ct);   // a is pending now
        var unknown = failed[1] with { Id = Guid.NewGuid().ToString() };

        var result = await ep.RemoveFailedAsync([failed[0], unknown, failed[1]], Ct);

        Assert.Equal([failed[1].Id], result.Removed);
        Assert.Equal([failed[0].Id, unknown.Id], result.Skipped);
        Assert.Equal([failed[0].Id], (await ep.GetMessagesAsync(QueueInspectionState.Pending, ct: Ct)).Messages.Select(m => m.Id));

        await SetFailedAtAsync(failed[2].FailedAt!.Value.AddHours(1));   // c failed again after it was listed
        var stale = await ep.RemoveFailedAsync([failed[2]], Ct);
        Assert.Empty(stale.Removed);
        Assert.Equal(1, (await ep.GetCountsAsync(Ct)).Failed);
    }

    [Fact]
    public async Task RemoveRacingReplay_ActsOnEachRowOnce()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, [.. Enumerable.Range(0, 20).Select(i => $"m{i}")]);
        var other = EndPoint();

        var remove = Task.Run(() => ep.RemoveFailedAsync(failed, Ct), Ct);
        var replay = Task.Run(() => other.ReplayFailedAsync(failed, Ct), Ct);
        await Task.WhenAll(remove, replay);
        var (removed, replayed) = (await remove, await replay);

        Assert.Equal(failed.Select(m => m.Id).Order(), removed.Removed.Concat(replayed.Replayed).Order());
        Assert.Equal(replayed.Replayed.Order(), removed.Skipped.Order());
        var counts = await ep.GetCountsAsync(Ct);
        Assert.Equal((replayed.Replayed.Count, 0L), (counts.Pending, counts.Failed));
    }

    [Fact]
    public async Task RemoveRacingRetention_LeavesNoFailedRow()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = await FailAsync(ep, [.. Enumerable.Range(0, 20).Select(i => $"m{i}")]);

        var remove = Task.Run(() => ep.RemoveFailedAsync(failed, Ct), Ct);
        await Task.WhenAll(remove, Task.Run(DeleteFailedRowsAsync, Ct));
        var result = await remove;

        Assert.Equal(failed.Select(m => m.Id).Order(), result.Removed.Concat(result.Skipped).Order());
        Assert.Equal(new QueueCounts(0, 0, 0, 0, 0), await ep.GetCountsAsync(Ct));
    }

    [Fact]
    public async Task InvalidRemoveSelections_Throw()
    {
        RequireDatabase();
        var ep = EndPoint();
        var failed = new QueueMessageInfo(Guid.NewGuid().ToString(), QueueInspectionState.Failed, 1, DateTimeOffset.UtcNow,
            null, DateTimeOffset.UtcNow, "e", ReadOnlyMemory<byte>.Empty);

        await Assert.ThrowsAsync<ArgumentNullException>(() => ep.RemoveFailedAsync(null!, Ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ep.RemoveFailedAsync([], Ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            ep.RemoveFailedAsync([.. Enumerable.Repeat(failed, IQueueInspector.MaxPageSize + 1)], Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => ep.RemoveFailedAsync([failed with { State = QueueInspectionState.Deferred }], Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => ep.RemoveFailedAsync([failed with { FailedAt = null }], Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => ep.RemoveFailedAsync([failed with { Id = "not-a-guid" }], Ct));
    }

    /// <summary>
    /// Posts <paramref name="texts"/>, then dead-letters every pending message through a listener on a second endpoint
    /// instance (so <paramref name="ep"/> is free to listen later), and returns all failed messages in failure order.
    /// </summary>
    protected async Task<IReadOnlyList<QueueMessageInfo>> FailAsync(TEndPoint ep, params string[] texts)
    {
        foreach (var text in texts)
            await ep.PostAsync(Encoding.UTF8.GetBytes(text), Ct);
        var counts = await ep.GetCountsAsync(Ct);
        var listener = EndPoint();
        await listener.StartListeningAsync((_, _) =>
            Task.FromResult<ProcessResult>(new ProcessResult.DeadLetter(DeadLetterReasons.ConsumerFailed, "broken")), Ct);
        var failed = await WaitForFailedAsync(ep, (int)(counts.Failed + counts.Pending));
        await listener.StopListeningAsync();
        return failed;
    }

    private static async Task<IReadOnlyList<QueueMessageInfo>> WaitForFailedAsync(TEndPoint ep, int count)
    {
        IReadOnlyList<QueueMessageInfo> failed = [];
        await TestWait.UntilAsync(async () =>
        {
            failed = (await ep.GetMessagesAsync(QueueInspectionState.Failed, ct: Ct)).Messages;
            return failed.Count == count;
        }, Timeout);
        return failed;
    }

    private static string Text(QueueMessageInfo message) => Encoding.UTF8.GetString(message.Payload.Span);

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var endpoint in _endpoints)
            await endpoint.DisposeAsync();
        await DropTableAsync();
    }
}
