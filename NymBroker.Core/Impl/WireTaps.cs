using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Factory;

namespace NymBroker.Core.Impl;

/// <summary>Copies of every received message to the wire-tap endpoints.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class WireTaps(EndpointRegistry endpoints, MessageSender sender, ILogger logger)
{
    /// <summary>A wire-tap endpoint; <see cref="Background"/> is set when its copies are sent from a queue.</summary>
    private sealed record WireTap(string Endpoint, BackgroundWireTap? Background);

    private ImmutableArray<WireTap> _taps = [];

    public IEnumerable<string> EndpointNames => _taps.Select(static t => t.Endpoint);

    /// <summary>Adds a tap (configuration time).</summary>
    public void Add(string endpointName, WireTapOptions? options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        options?.Validate();
        var background = options is { SendInBackground: true }
            ? new BackgroundWireTap(endpointName, options.BackgroundCapacity, (raw, ct) => SendToWireTapAsync(endpointName, raw, ct), logger)
            : null;
        _taps = _taps.Add(new WireTap(endpointName, background));
    }

    /// <summary>
    /// Copies the raw bytes to every tap endpoint before processing; taps see all messages, including those that will be
    /// filtered, expired or dead-lettered. The synchronous taps are sent at the same time and awaited, so a message waits
    /// for the slowest one, not for all of them in turn (#142); background taps only queue the copy.
    /// </summary>
    public Task SendAsync(byte[] raw, CancellationToken ct)
    {
        var taps = _taps;
        if (taps.IsEmpty)
            return Task.CompletedTask;

        List<Task>? sends = null;
        foreach (var tap in taps)
        {
            // A background tap that is not running (the broker was not started) sends inline instead of losing the copy.
            if (tap.Background?.TryEnqueue(raw) == true)
                continue;
            (sends ??= []).Add(SendToWireTapAsync(tap.Endpoint, raw, ct));
        }

        return sends switch
        {
            null => Task.CompletedTask,
            [var single] => single,
            _ => Task.WhenAll(sends)
        };
    }

    /// <summary>Sends one copy. A failure is logged and does not affect processing; only the broker's own cancellation propagates.</summary>
    private async Task SendToWireTapAsync(string tapName, byte[] raw, CancellationToken ct)
    {
        if (!endpoints.TryGetValue(tapName, out var tapEndpoint))
        {
            logger.LogWarning("Wire tap references unknown endpoint '{Endpoint}'", tapName);
            return;
        }

        try
        {
            await sender.SendAsync(tapName, tapEndpoint, raw, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            logger.LogError(ex, "Wire tap failed for endpoint '{Endpoint}'", tapName);
        }
    }

    public void Start()
    {
        foreach (var tap in _taps)
            tap.Background?.Start();
    }

    /// <summary>After the listeners have stopped: sends what the background taps still hold (bounded), then stops them. Never throws.</summary>
    public async Task StopAsync()
    {
        foreach (var tap in _taps)
        {
            if (tap.Background is not { } background)
                continue;
            try
            {
                await background.StopAsync();
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Wire tap '{Endpoint}' failed to stop", tap.Endpoint);
            }
        }
    }
}
