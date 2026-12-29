using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;

namespace NymBroker.Core.Impl;

/// <summary>
/// A wire tap that sends its copies from a bounded queue on its own loop, so the tap never holds up processing
/// (<see cref="Factory.WireTapOptions.SendInBackground"/>). Started and stopped with the broker; restartable.
/// </summary>
internal sealed class BackgroundWireTap(string endpoint, int capacity, Func<byte[], CancellationToken, Task> send, ILogger logger)
{
    private volatile Sending? _sending;   // null while not started; volatile: TryEnqueue reads it on the listeners' threads

    /// <summary>What a started tap has: the queue, the loop that sends from it, and the cancellation of its sends.</summary>
    private sealed record Sending(Channel<byte[]> Queue, Task Loop, CancellationTokenSource Stop)
    {
        /// <summary>1 while copies are being dropped, so a full queue is logged once per episode instead of once per message.</summary>
        public int Dropping;
    }

    public string Endpoint => endpoint;

    /// <summary>Settable for the tests.</summary>
    internal LoopStopTimeouts StopTimeouts { get; init; } = new(Drain: TimeSpan.FromSeconds(10), AfterCancel: TimeSpan.FromSeconds(5));

    public void Start()
    {
        var queue = Channel.CreateBounded<byte[]>(new BoundedChannelOptions(capacity)
        {
            SingleReader = true,
            FullMode = BoundedChannelFullMode.Wait   // TryWrite returns false when full, so the drop is ours to count
        });
        var stop = new CancellationTokenSource();
        _sending = new Sending(queue, Task.Run(() => RunAsync(queue.Reader, stop.Token), CancellationToken.None), stop);
    }

    /// <summary>
    /// Queues a copy. Returns false only when the tap is not running (the broker has not started, or is stopping), so the
    /// caller sends it itself; a copy that does not fit because the queue is full is dropped, counted and logged, and true
    /// is returned.
    /// </summary>
    public bool TryEnqueue(byte[] raw)
    {
        if (_sending is not { } sending)
            return false;

        if (sending.Queue.Writer.TryWrite(raw))
        {
            if (Volatile.Read(ref sending.Dropping) == 1 && Interlocked.Exchange(ref sending.Dropping, 0) == 1)
                logger.LogInformation("Wire tap '{Endpoint}' is keeping up again", endpoint);
            return true;
        }

        // The stop clears _sending before it completes the queue, so a write that failed for that reason sees it here (#325).
        if (!ReferenceEquals(_sending, sending))
            return false;

        NymBrokerDiagnostics.WireTapDropped.Add(1, new KeyValuePair<string, object?>("endpoint", endpoint));
        if (Interlocked.Exchange(ref sending.Dropping, 1) == 0)
            logger.LogWarning("Wire tap '{Endpoint}' has {Capacity} copies waiting; dropping copies until it catches up", endpoint, capacity);
        return true;
    }

    /// <summary>
    /// Stops taking copies, sends those still queued for up to 10 seconds, then cancels the send and drops (and logs) the
    /// rest. A send that ignores the cancellation is abandoned after 5 more seconds.
    /// </summary>
    public async Task StopAsync()
    {
        if (_sending is not var (queue, loop, stop))
            return;

        _sending = null;
        queue.Writer.TryComplete();
        try
        {
            await StopTimeouts.StopAsync(loop, stop.CancelAsync, logger, $"Wire tap '{endpoint}'");
        }
        finally
        {
            stop.DisposeAfter(loop);
            var notSent = queue.Reader.Count;
            if (notSent > 0)
                logger.LogWarning("Wire tap '{Endpoint}' stopped with {Count} copies not sent", endpoint, notSent);
        }
    }

    private async Task RunAsync(ChannelReader<byte[]> reader, CancellationToken stop)
    {
        try
        {
            await foreach (var raw in reader.ReadUntilCancelledAsync(stop))
            {
                try
                {
                    await send(raw, stop);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !stop.IsCancellationRequested)
                {
                    logger.LogError(ex, "Wire tap failed for endpoint '{Endpoint}'", endpoint);
                }
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // Stopped after the drain timeout; StopAsync logs what was left.
        }
    }
}
