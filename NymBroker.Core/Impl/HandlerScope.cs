namespace NymBroker.Core.Impl;

/// <summary>
/// Knows whether the running code was called by code of the application that a stop of the broker waits for: the handler of a
/// message that a listener delivered, or a scheduled action. Such code must not wait for that stop.
/// </summary>
internal sealed class HandlerScope
{
    private readonly AsyncLocal<Handling?> _current = new();

    /// <summary>The handling of the message or the run of the action, or null outside both. In work that it left running it has
    /// <see cref="Handling.Ended"/> once the handler or action itself has returned: no stop waits for that work.</summary>
    public Handling? Latest => _current.Value;

    /// <summary>Marks the calling async method, and all it calls, as handling a message until the result is disposed.</summary>
    public Handling EnterMessage(string endpoint) => _current.Value = new Handling(endpoint, isScheduledAction: false);

    /// <summary>Marks the calling async method, and all it calls, as a run of a scheduled action until the result is disposed.</summary>
    public Handling EnterScheduledAction(string name) => _current.Value = new Handling(name, isScheduledAction: true);

    /// <param name="name">Of the endpoint or the scheduled action.</param>
    internal sealed class Handling(string name, bool isScheduledAction) : IDisposable
    {
        private volatile bool _ended;

        /// <summary>For the log. Built only when asked for: there is a handling for every message.</summary>
        public string Caller => isScheduledAction ? $"the scheduled action '{name}'" : $"the handler of a message from '{name}'";

        public bool Ended => _ended;

        public void Dispose() => _ended = true;
    }
}
