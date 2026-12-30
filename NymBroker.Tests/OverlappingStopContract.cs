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

    private static Task<ProcessResult> Complete(byte[] message, CancellationToken ct)
        => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
}
