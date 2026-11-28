namespace NymBroker.Core.Factory;

/// <summary>How the broker copies received messages to a wire-tap endpoint (<see cref="NymBrokerBuilder.AddWireTap(string, Action{WireTapOptions})"/>).</summary>
public sealed class WireTapOptions
{
    /// <summary>
    /// False (default): each copy is sent before the message is processed, so the tap has every message before
    /// anything else happens to it, and a slow tap slows processing down. True: copies are queued and sent in the
    /// background, so the tap never holds up processing, but it may lag behind, and a copy is dropped (logged and counted
    /// in <c>nymbroker.wiretap.dropped</c>) when <see cref="BackgroundCapacity"/> copies are already waiting.
    /// Copies still queued when the broker stops are sent for up to 10 seconds; the rest are dropped and logged.
    /// </summary>
    public bool SendInBackground { get; set; }

    /// <summary>How many copies may wait to be sent when <see cref="SendInBackground"/> is true (default 10 000, at least 1).</summary>
    public int BackgroundCapacity { get; set; } = 10_000;

    internal void Validate()
    {
        if (BackgroundCapacity < 1)
            throw new ArgumentOutOfRangeException(nameof(BackgroundCapacity), BackgroundCapacity, "BackgroundCapacity must be at least 1.");
    }
}
