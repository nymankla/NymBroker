namespace NymBroker.Core.Endpoint;

public interface IEndPointEventDriven : IEndPoint
{
    /// <summary>
    /// Starts receiving in the background. The broker's handler returns a <see cref="ProcessResult"/> telling the
    /// endpoint how to settle each message (complete, let the transport redeliver, or dead-letter natively).
    /// </summary>
    /// <param name="handler">Called once per received message.</param>
    /// <param name="ct">
    /// Cancels the start. It may be linked into the listener's own token: the broker passes one that is no longer cancelled
    /// once the broker has started. After that, only <see cref="StopListeningAsync"/> stops the listener.
    /// </param>
    Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct);

    /// <summary>
    /// Stops receiving and waits for the messages being handled. A handler must not await it for its own endpoint: each
    /// would wait for the other. <see cref="INymBroker.StopAsync"/> can be called from a handler.
    /// </summary>
    Task StopListeningAsync();

    /// <summary>
    /// True when the transport can dead-letter a received message itself (and the endpoint's settings enable it).
    /// The broker then returns <see cref="ProcessResult.Retry"/> / <see cref="ProcessResult.DeadLetter"/> for failures
    /// instead of posting the message to its own dead-letter endpoint.
    /// </summary>
    bool UsesNativeDeadLetter => false;
}
