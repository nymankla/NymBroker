using NymBroker.Core.Endpoint;

namespace NymBroker.Tests;

/// <summary>
/// What an endpoint must do when it is stopped or disposed more than once, also at the same time. For the endpoints whose
/// start and stop take turns through a lock. Many rounds, because the failures depended on timing, and all at once, because
/// stopping an endpoint whose server is unreachable can take seconds.
/// </summary>
internal static class OverlappingStopContract
{
    private const int Rounds = 50;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>
    /// <paramref name="overlapping"/> begins while the endpoint is being disposed. It used to throw
    /// <see cref="ObjectDisposedException"/>: the dispose also disposed the lock that the waiting call had to release.
    /// </summary>
    public static Task CallWhileDisposing_Succeeds<T>(Func<T> create, Func<T, Task> overlapping) where T : IEndPointEventDriven, IAsyncDisposable
    {
        return Task.WhenAll(Enumerable.Range(0, Rounds).Select(_ => RoundAsync()));

        async Task RoundAsync()
        {
            var ep = create();
            await ep.StartListeningAsync(Complete, Ct);

            var dispose = ep.DisposeAsync().AsTask();
            await Task.WhenAll(dispose, overlapping(ep)).WaitAsync(Timeout, Ct);
        }
    }

    /// <summary>Stopping or disposing again is harmless, but the endpoint can't be started any more.</summary>
    public static async Task AfterDispose_StopAndDisposeDoNothing_AndStartThrows<T>(T ep) where T : IEndPointEventDriven, IAsyncDisposable
    {
        await ep.StartListeningAsync(Complete, Ct);
        await ep.DisposeAsync().AsTask().WaitAsync(Timeout, Ct);

        await ep.DisposeAsync().AsTask().WaitAsync(Timeout, Ct);
        await ep.StopListeningAsync().WaitAsync(Timeout, Ct);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => ep.StartListeningAsync(Complete, Ct));
    }

    /// <summary>
    /// A stop fails when a cancellation callback that the handler registered throws. It must still wait for the handler, and
    /// throw only then: a message handled meanwhile is settled, and a dispose doesn't close the connection under it.
    /// </summary>
    public static async Task StopThatFails_StillWaitsForTheHandler<T>(T ep, Func<T, Task> stop) where T : IEndPointEventDriven
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = false;
        await ep.StartListeningAsync(async (_, ct) =>
        {
            ct.Register(static () => throw new InvalidOperationException("callback failed"));
            started.TrySetResult();
            while (!ct.IsCancellationRequested) await Task.Delay(10, CancellationToken.None);
            await Task.Delay(300, CancellationToken.None);   // finishes its work after the stop has begun
            Volatile.Write(ref finished, true);
            return ProcessResult.Completed.Instance;
        }, Ct);
        await ep.PostAsync("in-flight"u8.ToArray(), Ct);
        await started.Task.WaitAsync(Timeout, Ct);

        var failure = await Record.ExceptionAsync(() => stop(ep).WaitAsync(Timeout, Ct));

        Assert.Contains("callback failed", failure?.ToString());
        Assert.True(Volatile.Read(ref finished), "The stop must wait for the running handler.");
    }

    /// <summary>Of several starts at once, one succeeds and the others throw. Two listeners would share one reference, so one could never be stopped.</summary>
    public static async Task StartsAtOnce_OnlyOneSucceeds(Func<IEndPointEventDriven> create)
    {
        for (var round = 0; round < Rounds; round++)
        {
            var ep = create();
            using var together = new Barrier(4);
            var starts = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Factory.StartNew(() =>
            {
                together.SignalAndWait(Ct);
                return Record.ExceptionAsync(() => ep.StartListeningAsync(Complete, Ct)).AsTask();
            }, Ct, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap()));

            Assert.Single(starts, static failure => failure is null);
            Assert.All(starts.Where(static failure => failure is not null), static failure => Assert.IsType<InvalidOperationException>(failure));
            await ep.StopListeningAsync().WaitAsync(Timeout, Ct);
            if (ep is IAsyncDisposable disposable) await disposable.DisposeAsync();
        }
    }

    /// <summary>
    /// Two stops overlap, and the endpoint is started again as soon as one of them has returned. The other must leave that
    /// listener running, and must not lose track of it: it could never be stopped then.
    /// </summary>
    public static Task RestartAfterOneOfTwoStops_KeepsTheNewListener(Func<IEndPointEventDriven> create)
    {
        return Task.WhenAll(Enumerable.Range(0, Rounds).Select(i => Task.Run(() => RoundAsync(awaitFirst: i % 2 == 0), Ct)));

        async Task RoundAsync(bool awaitFirst)
        {
            var ep = create();
            for (var i = 0; i < 20; i++)
            {
                await ep.StartListeningAsync(Complete, Ct);
                var first = ep.StopListeningAsync();
                var second = ep.StopListeningAsync();

                await (awaitFirst ? first : second).WaitAsync(Timeout, Ct);
                var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await ep.StartListeningAsync((_, _) =>
                {
                    handled.TrySetResult();
                    return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
                }, Ct);
                await Task.WhenAll(first, second).WaitAsync(Timeout, Ct);

                await ep.PostAsync("after the restart"u8.ToArray(), Ct);
                await handled.Task.WaitAsync(Timeout, Ct);
                // The endpoint still knows its listener, so a stop will reach it.
                await Assert.ThrowsAsync<InvalidOperationException>(() => ep.StartListeningAsync(Complete, Ct));
                await ep.StopListeningAsync().WaitAsync(Timeout, Ct);
            }
        }
    }

    private static Task<ProcessResult> Complete(byte[] message, CancellationToken ct)
        => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
}
