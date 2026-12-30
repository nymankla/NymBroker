namespace NymBroker.Core.Impl;

/// <summary>
/// Knows whether the running code was called by the handling of a message that one of the broker's listeners delivered.
/// Such code must not wait for the listener to end, because the listener waits for it.
/// </summary>
internal sealed class ReceivedMessageScope
{
    private readonly AsyncLocal<Handling?> _current = new();

    /// <summary>The endpoint of the message being handled, or null outside a handler. Also null in work that a handler left
    /// running once the handler itself has returned: no listener waits for that.</summary>
    public string? CurrentEndpoint => _current.Value is { Ended: false } handling ? handling.Endpoint : null;

    /// <summary>Marks the calling async method, and all it calls, as handling a message until the result is disposed.</summary>
    public Handling Enter(string endpoint) => _current.Value = new Handling(endpoint);

    internal sealed class Handling(string endpoint) : IDisposable
    {
        private volatile bool _ended;

        public string Endpoint => endpoint;

        public bool Ended => _ended;

        public void Dispose() => _ended = true;
    }
}
