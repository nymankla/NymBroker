using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Factory;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    /// <summary>A wire-tap endpoint; <see cref="Background"/> is set when its copies are sent from a queue.</summary>
    private sealed record WireTap(string Endpoint, BackgroundWireTap? Background);

    private ImmutableArray<WireTap> _wireTaps = [];

    private IEnumerable<string> WireTapEndpoints => _wireTaps.Select(static t => t.Endpoint);

    public INymBroker AddWireTap(string endpointName, WireTapOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        options?.Validate();
        var background = options is { SendInBackground: true }
            ? new BackgroundWireTap(endpointName, options.BackgroundCapacity, (raw, ct) => SendToWireTapAsync(endpointName, raw, ct), _logger)
            : null;
        _wireTaps = _wireTaps.Add(new WireTap(endpointName, background));
        return this;
    }

    /// <summary>
    /// Copies the raw bytes to every tap endpoint before processing; taps see all messages, including those that will be
    /// filtered, expired or dead-lettered. The synchronous taps are sent at the same time and awaited, so a message waits
    /// for the slowest one, not for all of them in turn (#142); background taps only queue the copy.
    /// </summary>
    private Task WireTapAsync(byte[] raw, CancellationToken ct)
    {
        var taps = _wireTaps;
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
        if (!_endpoints.TryGetValue(tapName, out var tapEndpoint))
        {
            _logger.LogWarning("Wire tap references unknown endpoint '{Endpoint}'", tapName);
            return;
        }

        try
        {
            await SendAsync(tapName, tapEndpoint, raw, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            _logger.LogError(ex, "Wire tap failed for endpoint '{Endpoint}'", tapName);
        }
    }

    private void StartBackgroundWireTaps()
    {
        foreach (var tap in _wireTaps)
            tap.Background?.Start();
    }

    /// <summary>After the listeners have stopped: sends what the background taps still hold (bounded), then stops them. Never throws.</summary>
    private async Task StopBackgroundWireTapsAsync()
    {
        foreach (var tap in _wireTaps)
        {
            if (tap.Background is not { } background)
                continue;
            try
            {
                await background.StopAsync();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Wire tap '{Endpoint}' failed to stop", tap.Endpoint);
            }
        }
    }
}
