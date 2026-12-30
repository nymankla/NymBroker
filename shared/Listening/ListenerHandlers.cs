using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;

namespace NymBroker.Shared;

/// <summary>
/// Lets the handler of a message stop the endpoint that delivered it. The stop waits for the running handlers, so a handler
/// that awaited it would wait for itself: there, the stop is waited for only briefly.
/// </summary>
internal sealed class ListenerHandlers(string endpointName, ILogger logger)
{
    /// <summary>As long as the broker's own stop lets a handler wait, and shorter than the 5 seconds that a consumer with a timeout gets to finish.</summary>
    private static readonly TimeSpan HandlerWait = TimeSpan.FromSeconds(3);

    private readonly AsyncLocal<Handling?> _current = new();

    /// <summary>True in a handler that is still running, and in all it calls.</summary>
    public bool IsCalledByHandler => _current.Value is { Ended: false };

    /// <summary>The handler to call for each message instead of <paramref name="handler"/>, so that a stop knows when it comes from one.</summary>
    public Func<byte[], CancellationToken, Task<ProcessResult>> Mark(Func<byte[], CancellationToken, Task<ProcessResult>> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        return async (message, ct) =>
        {
            using var handling = _current.Value = new Handling();
            return await handler(message, ct);
        };
    }

    /// <summary>
    /// Runs <paramref name="stop"/> and waits for it. In a handler it returns after 3 seconds at the latest, with a warning, and
    /// the stop goes on in the background.
    /// </summary>
    public Task StopAsync(Func<Task> stop) => IsCalledByHandler ? StopFromHandlerAsync(stop) : stop();

    private async Task StopFromHandlerAsync(Func<Task> stop)
    {
        var stopping = stop();   // not on another thread: a handler that doesn't await it must get no message after it
        try
        {
            await stopping.WaitAsync(HandlerWait);
        }
        catch (TimeoutException) when (!stopping.IsFaulted)
        {
            logger.LogWarning("StopListeningAsync of endpoint '{Name}' was called by the handler of one of its messages and returns before the endpoint has stopped: if the handler awaits it, the endpoint can't stop until the handler has returned. The stop goes on in the background", endpointName);
            _ = stopping.ContinueWith(failed => logger.LogError(failed.Exception!.GetBaseException(), "The stop of endpoint '{Name}' that one of its handlers had asked for failed", endpointName),
                CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
    }

    /// <summary>Ended once the handler has returned: work that it left running can wait for the stop.</summary>
    private sealed class Handling : IDisposable
    {
        private volatile bool _ended;

        public bool Ended => _ended;

        public void Dispose() => _ended = true;
    }
}
