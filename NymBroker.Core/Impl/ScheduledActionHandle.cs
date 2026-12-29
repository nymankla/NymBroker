using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;

namespace NymBroker.Core.Impl;

/// <summary>A running scheduled action: its loop and the cancellation of it.</summary>
/// <param name="what">Names the action in the log.</param>
internal sealed class ScheduledActionHandle(CancellationTokenSource cts, Task loop, string what, ILogger logger)
{
    /// <summary>
    /// Cancels the schedule and waits for its loop. Never throws because of the action (#51), and waits for at most
    /// <paramref name="timeout"/>: an action that ignores its token must not keep the broker from stopping (#322).
    /// </summary>
    public async Task StopAsync(TimeSpan timeout)
    {
        try
        {
            // Async: the action's cancellation callbacks may block or throw, which must not hold up or fail the caller.
            await LoopStopTimeouts.EndsOrIsAbandonedAsync(Task.WhenAll(cts.CancelAsync(), loop), timeout, logger, what);
        }
        catch (OperationCanceledException)
        {
            // Clean shutdown.
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "{What} faulted while stopping", what);
        }
        finally
        {
            cts.DisposeAfter(loop);
        }
    }
}
