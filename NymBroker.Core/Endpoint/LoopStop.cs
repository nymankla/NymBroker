using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Endpoint;

/// <summary>
/// How long stopping waits for a background loop: <paramref name="Drain"/> for it to finish on its own, then
/// <paramref name="AfterCancel"/> once its work has been cancelled. Work that ignores the cancellation is abandoned, so it
/// cannot keep the broker from stopping (#230).
/// </summary>
internal sealed record LoopStopTimeouts(TimeSpan Drain, TimeSpan AfterCancel)
{
    /// <summary>
    /// Waits for <paramref name="loop"/> to end, for at most both timeouts. The loop must log its own failures and, once
    /// cancelled, take nothing more after the item it is working on (<see cref="LoopStopExtensions.ReadUntilCancelledAsync"/>):
    /// an abandoned loop may still be running when the caller starts a new one.
    /// </summary>
    /// <param name="what">Names the loop in the log, e.g. <c>Memory endpoint 'Orders'</c>.</param>
    public async Task StopAsync(Task loop, Func<Task> cancelAsync, ILogger logger, string what)
    {
        if (await EndsWithinAsync(loop, Drain)) return;

        logger.LogWarning("{What} was still working {Timeout} after it began to stop; cancelling the running work", what, Drain);
        // The cancellation is part of the bounded wait: it runs the callbacks of the work, which may not return either.
        if (!await EndsOrIsAbandonedAsync(Task.WhenAll(cancelAsync(), loop), AfterCancel, logger, what))
            logger.LogWarning("The message that {What} is working on is not delivered again", what);
    }

    /// <summary>
    /// Waits for <paramref name="cancelled"/>, a cancellation and the work it cancels, for at most
    /// <paramref name="timeout"/>. Returns false when the work goes on: that is logged, and logged again when it ends.
    /// </summary>
    public static async Task<bool> EndsOrIsAbandonedAsync(Task cancelled, TimeSpan timeout, ILogger logger, string what)
    {
        if (await EndsWithinAsync(cancelled, timeout)) return true;

        logger.LogWarning("{What} was still working {Timeout} after the cancellation; the stop no longer waits for it", what, timeout);
        _ = cancelled.ContinueWith(work => LogAbandonedWorkEnded(work, logger, what),
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return false;
    }

    private static void LogAbandonedWorkEnded(Task work, ILogger logger, string what)
    {
        if (work.IsFaulted)
            logger.LogWarning(work.Exception.GetBaseException(), "{What} has finished the work that its stop did not wait for, but cancelling it failed", what);
        else
            logger.LogInformation("{What} has finished the work that its stop did not wait for", what);
    }

    /// <summary>Whether <paramref name="work"/> ends within <paramref name="timeout"/>; rethrows its failure.</summary>
    public static async Task<bool> EndsWithinAsync(Task work, TimeSpan timeout)
    {
        try
        {
            await work.WaitAsync(timeout);
            return true;
        }
        catch (TimeoutException) when (!work.IsFaulted)
        {
            return false;
        }
    }
}

internal static class LoopStopExtensions
{
    /// <summary>
    /// Like <see cref="ChannelReader{T}.ReadAllAsync"/>, but ends at the cancellation even while items are waiting;
    /// <c>ReadAllAsync</c> looks at the token only when the channel is empty. What is left stays in the channel.
    /// </summary>
    public static async IAsyncEnumerable<T> ReadUntilCancelledAsync<T>(this ChannelReader<T> reader, [EnumeratorCancellation] CancellationToken ct)
    {
        while (await reader.WaitToReadAsync(ct))
        {
            while (!ct.IsCancellationRequested && reader.TryRead(out var item))
                yield return item;
        }
    }

    /// <summary>Disposes what <paramref name="loop"/> uses once it has ended: at once, or later when the loop was abandoned.</summary>
    public static void DisposeAfter(this IDisposable resource, Task loop)
        => _ = loop.ContinueWith(_ => resource.Dispose(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
}
