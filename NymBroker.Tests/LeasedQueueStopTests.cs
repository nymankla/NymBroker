using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;

namespace NymBroker.Tests;

/// <summary>Exceptions that reach <see cref="LeasedQueueListener"/> after its stop has begun leave a trace, but no Warning or Error (#274).</summary>
public sealed class LeasedQueueStopTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Where the exception comes from; each place has its own catch block.</summary>
    public enum FailingCall { Claim, Wait, Cleanup }

    private sealed class Settings : ILeasedQueueSettings
    {
        public int BatchSize => 1;
        public TimeSpan PollInterval => TimeSpan.FromMilliseconds(5);
        public TimeSpan LeaseTimeout => TimeSpan.FromMinutes(1);
        public int MaxRetryCount => 3;
        public bool UseNativeDeadLetter => true;
        public TimeSpan CompletedRetention => TimeSpan.FromDays(1);
        public TimeSpan CleanupInterval => TimeSpan.FromMilliseconds(5);
    }

    /// <summary>One call runs until the stop and then fails with something else than a cancellation.</summary>
    private sealed class FailsWhileStopping(FailingCall failing, bool asCancellation, ILogger logger) : LeasedQueueListener("Fake", new Settings(), logger)
    {
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => _reached.Task;

        private async Task FailIfAsync(FailingCall call, CancellationToken ct)
        {
            if (call != failing) return;
            _reached.TrySetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException) when (!asCancellation)
            {
                throw new InvalidOperationException("the database is corrupt");
            }
        }

        protected override async Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
        {
            await FailIfAsync(FailingCall.Claim, ct);
            return [];
        }

        protected override async Task WaitWhenIdleAsync(CancellationToken ct)
        {
            await FailIfAsync(FailingCall.Wait, ct);
            await base.WaitWhenIdleAsync(ct);
        }

        protected override async Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
        {
            await FailIfAsync(FailingCall.Cleanup, ct);
            return 0;
        }

        protected override Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct) => Task.CompletedTask;
    }

    private static async Task<CapturingLogger<LeasedQueueStopTests>> StopWhileFailingAsync(FailingCall failing, bool asCancellation)
    {
        var logger = new CapturingLogger<LeasedQueueStopTests>();
        var listener = new FailsWhileStopping(failing, asCancellation, logger);
        listener.Start((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), Ct);
        await listener.Reached.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await listener.StopAsync().WaitAsync(TimeSpan.FromSeconds(10), Ct);
        return logger;
    }

    [Theory]
    [InlineData(FailingCall.Claim)]
    [InlineData(FailingCall.Wait)]
    [InlineData(FailingCall.Cleanup)]
    public async Task AFailureWhileStopping_IsLoggedAtDebug(FailingCall failing)
    {
        var logger = await StopWhileFailingAsync(failing, asCancellation: false);

        var entry = Assert.Single(logger.Entries, e => e.Exception is InvalidOperationException);
        Assert.Equal(LogLevel.Debug, entry.Level);
        Assert.Contains("'Fake'", entry.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(FailingCall.Claim)]
    [InlineData(FailingCall.Wait)]
    [InlineData(FailingCall.Cleanup)]
    public async Task TheStopItself_IsNotLoggedAsAFailure(FailingCall failing)
    {
        var logger = await StopWhileFailingAsync(failing, asCancellation: true);

        Assert.DoesNotContain(logger.Entries, e => e.Exception is not null || e.Level > LogLevel.Debug);
    }

    [Fact]
    public async Task Listener_StartsOnlyOnce_StopsMoreThanOnce_AndStartsAgain()
    {
        var listener = new FailsWhileStopping(FailingCall.Wait, asCancellation: true, new CapturingLogger<LeasedQueueStopTests>());
        await listener.StopAsync();   // not started: nothing to do

        for (var run = 0; run < 2; run++)
        {
            listener.Start((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), Ct);
            Assert.Throws<InvalidOperationException>(() => listener.Start((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), Ct));
            await listener.StopAsync().WaitAsync(TimeSpan.FromSeconds(10), Ct);
            await listener.StopAsync();
        }
    }
}
