using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;

namespace NymBroker.Tests;

/// <summary>What <see cref="LeasedQueueListener"/> does when a batch takes longer than its lease allows (#271).</summary>
public sealed class LeasedQueueLeaseTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private sealed class Settings : ILeasedQueueSettings
    {
        public int BatchSize => 10;
        public TimeSpan PollInterval => TimeSpan.FromMilliseconds(5);
        public TimeSpan LeaseTimeout { get; init; } = TimeSpan.FromSeconds(1);
        public int MaxRetryCount => 3;
        public bool UseNativeDeadLetter => true;
        public int MaxConcurrentCalls { get; init; } = 1;
    }

    /// <summary>Hands out one batch after <paramref name="claimTime"/>, then nothing; records every outcome written.</summary>
    private sealed class OneBatchListener(ILeasedQueueSettings settings, ILogger logger, int count, TimeSpan claimTime)
        : LeasedQueueListener("Fake", settings, logger)
    {
        private bool _claimed;

        public ConcurrentQueue<QueueMessageOutcome> Written { get; } = new();

        protected override async Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
        {
            await FinalizeAsync(outcomes, ct);
            if (_claimed) return [];
            _claimed = true;
            await Task.Delay(claimTime, ct);
            return [.. Enumerable.Range(0, count).Select(i => new QueueMessage(i, 1, [(byte)i]))];
        }

        protected override Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
        {
            foreach (var outcome in outcomes) Written.Enqueue(outcome);
            return Task.CompletedTask;
        }
    }

    private static async Task<(List<QueueMessageOutcome> Written, List<LogLevel> Logged)> RunAsync(
        Settings settings, int count, Func<Task<ProcessResult>> handler, TimeSpan claimTime = default)
    {
        var logger = new CapturingLogger<OneBatchListener>();
        var listener = new OneBatchListener(settings, logger, count, claimTime);
        listener.Start((_, _) => handler(), Ct);
        await TestWait.UntilAsync(() => Task.FromResult(listener.Written.Count == count), Timeout);
        await listener.StopAsync();
        return ([.. listener.Written.OrderBy(o => o.Message.QueueId)], [.. logger.Entries.Select(e => e.Level)]);
    }

    private static Func<Task<ProcessResult>> CompletesAfter(int milliseconds) => async () =>
    {
        await Task.Delay(milliseconds, Ct);
        return ProcessResult.Completed.Instance;
    };

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task WhenHalfTheLeaseHasPassed_TheMessagesNotStartedAreGivenBack(int maxConcurrentCalls)
    {
        var (written, logged) = await RunAsync(
            new Settings { LeaseTimeout = TimeSpan.FromSeconds(4), MaxConcurrentCalls = maxConcurrentCalls }, count: 6, CompletesAfter(2100));

        Assert.All(written.Take(maxConcurrentCalls), o => Assert.Equal(QueueMessageStatus.Completed, o.Status));
        Assert.All(written.Skip(maxConcurrentCalls), o =>
        {
            Assert.IsType<QueueMessageOutcome.GivenBack>(o.Value);
            Assert.Equal((QueueMessageStatus.Pending, null), (o.Status, o.Error));
        });
        Assert.DoesNotContain(LogLevel.Warning, logged);   // in time, so nothing was handled twice
        Assert.Contains(LogLevel.Debug, logged);
    }

    [Fact]
    public async Task ABatchThatOutlastsItsLease_LogsAWarning()
    {
        var (written, logged) = await RunAsync(new Settings(), count: 1, CompletesAfter(1100));

        Assert.Equal(QueueMessageStatus.Completed, Assert.Single(written).Status);
        Assert.Contains(LogLevel.Warning, logged);
    }

    [Fact]
    public async Task ABatchWithinHalfItsLease_IsHandledWhole_WithoutAWarning()
    {
        var (written, logged) = await RunAsync(new Settings { LeaseTimeout = TimeSpan.FromMinutes(1) }, count: 10, CompletesAfter(1));

        Assert.All(written, o => Assert.Equal(QueueMessageStatus.Completed, o.Status));
        Assert.DoesNotContain(LogLevel.Warning, logged);
    }

    /// <summary>Otherwise a database that needs half the lease for a claim would give every batch back, forever.</summary>
    [Fact]
    public async Task AfterASlowClaim_TheFirstMessageIsStillHandled()
    {
        var (written, _) = await RunAsync(new Settings(), count: 3, CompletesAfter(1), claimTime: TimeSpan.FromMilliseconds(600));

        Assert.Equal([QueueMessageStatus.Completed, QueueMessageStatus.Pending, QueueMessageStatus.Pending], written.Select(o => o.Status));
    }

    /// <summary>No error text means "not handled", which takes the attempt back, so a real failure must always have one.</summary>
    [Fact]
    public async Task ARetryWithoutADescription_StillHasAnErrorText()
    {
        var (written, _) = await RunAsync(new Settings(), count: 1, () => Task.FromResult<ProcessResult>(new ProcessResult.Retry()));

        var outcome = Assert.Single(written);
        Assert.Equal(QueueMessageStatus.Pending, outcome.Status);
        Assert.NotNull(outcome.Error);
    }
}
