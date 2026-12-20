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
    private volatile Channel<byte[]>? _channel;
    private Task? _loop;
    private CancellationTokenSource? _stop;
    // 1 while copies are being dropped, so a full queue is logged once per episode instead of once per message.
    private int _dropping;

    public string Endpoint => endpoint;

    /// <summary>Settable for the tests.</summary>
    internal LoopStopTimeouts StopTimeouts { get; init; } = new(Drain: TimeSpan.FromSeconds(10), AfterCancel: TimeSpan.FromSeconds(5));

    public void Start()
    {
        var channel = Channel.CreateBounded<byte[]>(new BoundedChannelOptions(capacity)
        {
            SingleReader = true,
            FullMode = BoundedChannelFullMode.Wait   // TryWrite returns false when full, so the drop is ours to count
        });
        var stop = _stop = new CancellationTokenSource();
        _loop = Task.Run(() => RunAsync(channel.Reader, stop.Token), CancellationToken.None);
        _channel = channel;
    }

    /// <summary>
    /// Queues a copy. Returns false only when the tap is not running (the broker has not started), so the caller sends it
    /// itself; a copy that does not fit because the queue is full is dropped, counted and logged, and true is returned.
    /// </summary>
    public bool TryEnqueue(byte[] raw)
    {
        var channel = _channel;
        if (channel is null)
            return false;

        if (channel.Writer.TryWrite(raw))
        {
            if (Volatile.Read(ref _dropping) == 1 && Interlocked.Exchange(ref _dropping, 0) == 1)
                logger.LogInformation("Wire tap '{Endpoint}' is keeping up again", endpoint);
            return true;
        }

        NymBrokerDiagnostics.WireTapDropped.Add(1, new KeyValuePair<string, object?>("endpoint", endpoint));
        if (Interlocked.Exchange(ref _dropping, 1) == 0)
            logger.LogWarning("Wire tap '{Endpoint}' has {Capacity} copies waiting; dropping copies until it catches up", endpoint, capacity);
        return true;
    }

    /// <summary>
    /// Stops taking copies, sends those still queued for up to 10 seconds, then cancels the send and drops (and logs) the
    /// rest. A send that ignores the cancellation is abandoned after 5 more seconds.
    /// </summary>
    public async Task StopAsync()
    {
        var channel = _channel;
        var (loop, stop) = (_loop, _stop);
        if (channel is null || loop is null || stop is null)
            return;

        _channel = null;
        channel.Writer.TryComplete();
        (_loop, _stop) = (null, null);
        try
        {
            await StopTimeouts.StopAsync(loop, stop.CancelAsync, logger, $"Wire tap '{endpoint}'");
        }
        finally
        {
            stop.DisposeAfter(loop);
            var notSent = channel.Reader.Count;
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
