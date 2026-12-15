using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Dashboard;
using NymBroker.Dashboard.Api;
using NymBroker.Dashboard.Metrics;

namespace NymBroker.Tests.Dashboard;

/// <summary>The loop that serves every open dashboard: started by the first subscriber, stopped with the last.</summary>
public sealed class SnapshotServiceTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>
    /// A queue whose first count runs until it is cancelled, and then fails with an exception of its own, as some
    /// database providers do. The test decides when the failure arrives.
    /// </summary>
    private sealed class CancelledInItsOwnWay : IEndPoint, IQueueInspector
    {
        private int _calls;
        public TaskCompletionSource FirstCountStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource FailFirstCount { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<QueueCounts> GetCountsAsync(CancellationToken ct = default)
        {
            if (Interlocked.Increment(ref _calls) > 1) return new QueueCounts(1, 0, 0, 0, 0);
            FirstCountStarted.SetResult();
            await FailFirstCount.Task;
            throw new InvalidOperationException("Query cancelled by the client");
        }

        public Task<QueuePage> GetMessagesAsync(QueueInspectionState state, int limit = 100, string? cursor = null,
            DateTimeOffset? failedSince = null, CancellationToken ct = default) => Task.FromResult(new QueuePage([], null));

        public Task PostAsync(byte[] message, CancellationToken ct = default) => Task.CompletedTask;

        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default)
            => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());
    }

    [Fact]
    public async Task AStoppedLoopThatFails_LeavesTheNextLoopAlone()
    {
        var queue = new CancelledInItsOwnWay();
        var broker = TestBroker.Create(new ServiceCollection().AddLogging().BuildServiceProvider());
        broker.AddEndpoint("Orders", queue);
        var options = new NymBrokerDashboardOptions();
        using var metrics = new MetricCollector(options);
        var logger = new CapturingLogger<SnapshotService>();
        var service = new SnapshotService(broker, metrics, options, TimeProvider.System, logger);

        // The page is reloaded while a count is running: the old stream closes, a new one opens, and only then does
        // the old loop see its query fail.
        var closed = service.Subscribe();
        await queue.FirstCountStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        closed.Dispose();
        using var reopened = service.Subscribe();
        queue.FailFirstCount.SetResult();

        // Two snapshots: the new loop is still running and still has its subscriber.
        for (var i = 0; i < 2; i++)
            Assert.Single((await reopened.Reader.ReadAsync(Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), Ct)).Endpoints);
        Assert.DoesNotContain(logger.Entries, e => e.Level >= LogLevel.Warning);
    }
}
