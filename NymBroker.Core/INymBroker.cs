using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;

namespace NymBroker.Core;

public interface INymBroker
{
    /// <summary>
    /// Serialize and post a typed message to a named endpoint.
    /// When <paramref name="splitThresholdBytes"/> is set and the envelope as written (with payload protection, if the
    /// endpoint has it) is larger, the message is transparently split into <see cref="Aggregator.SplitMessage"/> parts
    /// (via <see cref="Splitter.ISplitter"/>), each at most <paramref name="splitThresholdBytes"/> bytes as written, and
    /// each part is posted individually; the receiving side reassembles them automatically inside <c>ProcessAsync</c>
    /// once all parts arrive. A threshold too small for one part's envelope throws <see cref="ArgumentOutOfRangeException"/>.
    /// When <paramref name="compress"/> is also true (the default), the payload is compressed
    /// (<see cref="Splitter.ICompressor"/>) before splitting whenever that actually reduces its
    /// size — this typically more than offsets the ~33% Base64 overhead of splitting for
    /// compressible (text/JSON) payloads. Ignored when <paramref name="splitThresholdBytes"/> is null.
    /// </summary>
    Task PostAsync<T>(string endpointName, T message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true) where T : class;

    /// <summary>
    /// Post bytes as-is to a named endpoint: an existing NymBroker envelope, or raw input for an endpoint with an
    /// input transformer. The stream is read from its current position to the end.
    /// When <paramref name="splitThresholdBytes"/> is set and the bytes as written exceed it, they are transparently split
    /// into <see cref="Aggregator.SplitMessage"/> parts of at most that size and posted individually.
    /// See <see cref="PostAsync{T}"/> for the <paramref name="compress"/> behavior.
    /// </summary>
    // RS0026: the two overloads differ in a required parameter (Stream / ReadOnlyMemory<byte>), so calls are never ambiguous.
#pragma warning disable RS0026
    Task PostRawAsync(string endpointName, Stream message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true);

    /// <summary>Post bytes as-is to a named endpoint. See <see cref="PostRawAsync(string, Stream, CancellationToken, int?, bool)"/>.</summary>
    Task PostRawAsync(string endpointName, ReadOnlyMemory<byte> message, CancellationToken ct = default, int? splitThresholdBytes = null, bool compress = true);
#pragma warning restore RS0026

    /// <summary>
    /// Serialize and post a typed message that must not be delivered before <paramref name="deliverAt"/>; a time in the
    /// past means now. Other messages on the endpoint are not held up, and delivery is otherwise unchanged: at least once,
    /// with the retry count starting when the message is first delivered. The envelope's <c>created</c> is set to the
    /// later of now and <paramref name="deliverAt"/>, so <see cref="Factory.NymBrokerBuilder.DiscardMessagesOlderThan"/>, age routes and the age metric count from
    /// the time the message becomes due. Deferred messages cannot be split. For an endpoint that does not implement
    /// <see cref="IDeferredEndPoint"/>, the broker holds the message in memory until it is due: it is not durable, and is
    /// lost if the process stops or crashes first.
    /// </summary>
    /// <exception cref="InvalidOperationException">The broker holds the message itself and has stopped.</exception>
    Task PostDeferredAsync<T>(string endpointName, T message, DateTimeOffset deliverAt, CancellationToken ct = default) where T : class;

    /// <summary>
    /// Post bytes as-is that must not be delivered before <paramref name="deliverAt"/>; see
    /// <see cref="PostDeferredAsync{T}"/>. The bytes are not changed, so an envelope's <c>created</c> keeps its value and
    /// <see cref="Factory.NymBrokerBuilder.DiscardMessagesOlderThan"/> counts from it. The stream is read from its current position to the end.
    /// </summary>
    /// <exception cref="InvalidOperationException">The broker holds the message itself and has stopped.</exception>
    // RS0026: the two overloads differ in a required parameter (Stream / ReadOnlyMemory<byte>), so calls are never ambiguous.
#pragma warning disable RS0026
    Task PostRawDeferredAsync(string endpointName, Stream message, DateTimeOffset deliverAt, CancellationToken ct = default);

    /// <summary>Post bytes as-is, not before <paramref name="deliverAt"/>. See <see cref="PostRawDeferredAsync(string, Stream, DateTimeOffset, CancellationToken)"/>.</summary>
    Task PostRawDeferredAsync(string endpointName, ReadOnlyMemory<byte> message, DateTimeOffset deliverAt, CancellationToken ct = default);
#pragma warning restore RS0026

    /// <summary>Starts the listeners and the scheduled actions. If one fails to start, everything is stopped again and the exception is rethrown.</summary>
    /// <param name="ct">
    /// Cancels the start itself. It has no effect once the broker has started: stop it with <see cref="StopAsync"/>.
    /// </param>
    /// <remarks>
    /// Called from a message handler (a consumer, for example), it returns at once and the broker starts in the background, so a
    /// handler can restart the broker by awaiting <see cref="StopAsync"/> and then this method: the start follows once the
    /// handler has returned and the stop has finished. <paramref name="ct"/> has no effect then, and a failure is logged. A stop from outside a handler, such as the host's
    /// when the application shuts down, wins: the broker then stays stopped. The same applies to a scheduled action.
    /// </remarks>
    /// <exception cref="InvalidOperationException">Called by a message handler or a scheduled action after a stop from outside them.</exception>
    Task StartAsync(CancellationToken ct = default);

    /// <summary>Stops the scheduled actions and the listeners, and waits for the messages being processed.</summary>
    /// <remarks>
    /// Called from a message handler (a consumer, for example), it can't wait for that handler's own message. It then returns
    /// after 3 seconds at the latest, with a logged warning, and the broker finishes stopping once the handler has returned. By
    /// then the handler's cancellation token may be cancelled and endpoints may have stopped, so do all other work before the
    /// call. To stop the application from a handler, call <c>IHostApplicationLifetime.StopApplication()</c> instead.
    /// The same applies to a scheduled action.
    /// </remarks>
    /// <param name="ct">Not used: the broker always stops, even when the token is already cancelled.</param>
    Task StopAsync(CancellationToken ct = default);

    /// <summary>
    /// Checks every registered endpoint (in parallel, on the thread pool) and the broker's own state, and returns one
    /// aggregated <see cref="BrokerHealthReport"/>. An endpoint that does not answer within
    /// <see cref="BrokerHealthCheckOptions.Timeout"/> (default 10 s), or whose check throws, is reported unhealthy.
    /// Never throws, except <see cref="OperationCanceledException"/> when <paramref name="ct"/> is cancelled.
    /// </summary>
    Task<BrokerHealthReport> CheckHealthAsync(CancellationToken ct = default);

    /// <summary>
    /// A read-only <see cref="Endpoint.Queue.IQueueInspector"/> for a named endpoint, or null when the endpoint's transport
    /// does not offer one (currently SQLite does).
    /// </summary>
    /// <exception cref="InvalidOperationException">There is no endpoint with that name.</exception>
    Endpoint.Queue.IQueueInspector? GetQueueInspector(string endpointName) => null;

    /// <summary>
    /// An <see cref="Endpoint.Queue.IQueueReplayer"/> for a named endpoint, or null when the endpoint's transport does not
    /// offer one (the SQLite, PostgreSQL, SQL Server and MySQL queue endpoints do). Every replay through it is logged at
    /// Warning and counted in <c>nymbroker.messages.replayed</c>. Replay is an operator action: expose it only to callers
    /// allowed to run consumers' side effects again.
    /// </summary>
    /// <exception cref="InvalidOperationException">There is no endpoint with that name.</exception>
    Endpoint.Queue.IQueueReplayer? GetQueueReplayer(string endpointName) => null;

    /// <summary>
    /// An <see cref="Endpoint.Queue.IQueueFailedRemover"/> for a named endpoint, or null when the endpoint's transport does
    /// not offer one (the SQLite, PostgreSQL, SQL Server and MySQL queue endpoints do). Every removal through it is logged at
    /// Warning and counted in <c>nymbroker.messages.removed</c>. Removal deletes messages for good: expose it only to
    /// operators allowed to discard failures.
    /// </summary>
    /// <exception cref="InvalidOperationException">There is no endpoint with that name.</exception>
    Endpoint.Queue.IQueueFailedRemover? GetQueueFailedRemover(string endpointName) => null;

    /// <summary>
    /// A read-only snapshot of the broker's configuration: endpoints and their capabilities, routes, topics, consumers,
    /// scheduled actions (with their next run) and broker-wide features. Cheap and without I/O, so a dashboard can call
    /// it on every request. The default implementation, for custom <see cref="INymBroker"/> implementations, throws
    /// <see cref="NotSupportedException"/>.
    /// </summary>
    Description.BrokerDescription Describe()
        => throw new NotSupportedException($"{GetType().Name} does not describe its configuration.");

    /// <summary>
    /// Serialize and post several messages to one endpoint in a single endpoint call (<see cref="IEndPoint.PostBatchAsync"/>).
    /// Each message gets its own envelope and is received and settled on its own; order is preserved.
    /// <paramref name="splitThresholdBytes"/> / <paramref name="compress"/> apply per message, as in <c>PostAsync</c>.
    /// <paramref name="correlationId"/>, when given, is set on every envelope so the batch can be traced.
    /// Whether the batch is atomic depends on the transport (see the endpoint's documentation).
    /// </summary>
    Task PostBatchAsync<T>(string endpointName, IEnumerable<T> messages, CancellationToken ct = default,
        int? splitThresholdBytes = null, bool compress = true, Guid? correlationId = null) where T : class;

    /// <summary>Publish a message to all topics matching its CLR type.</summary>
    Task PublishAsync<T>(T message, CancellationToken ct = default) where T : class;

    /// <summary>Publish a message directly to a named topic, bypassing type-based topic matching.</summary>
    Task PublishAsync<T>(string topicName, T message, CancellationToken ct = default) where T : class;

    /// <summary>
    /// Publish several messages, one at a time through the same path as <see cref="PublishAsync{T}(T, CancellationToken)"/>
    /// (routes, topics and consumers are evaluated per message). Not atomic: a failure surfaces after the messages before it.
    /// </summary>
    Task PublishBatchAsync<T>(IEnumerable<T> messages, CancellationToken ct = default) where T : class;

    /// <summary>
    /// Publish several messages to a named topic. Copies for each subscriber endpoint are sent with one
    /// <see cref="IEndPoint.PostBatchAsync"/> call; <c>ISubscribe&lt;T&gt;</c> subscribers receive the messages one by one.
    /// </summary>
    Task PublishBatchAsync<T>(string topicName, IEnumerable<T> messages, CancellationToken ct = default) where T : class;

    /// <summary>
    /// Process raw UTF-8 JSON bytes arriving from an endpoint. Called by endpoint listeners, which settle the message
    /// according to the returned <see cref="ProcessResult"/>. Never throws except <see cref="OperationCanceledException"/> when
    /// <paramref name="ct"/> is cancelled; a cancellation raised by a consumer itself (e.g. an HTTP timeout) is a failure like any other.
    /// </summary>
    Task<ProcessResult> ProcessAsync(byte[] raw, string? sourceEndpoint = null, CancellationToken ct = default);

    /// <summary>Convenience overload for tests and external callers; converts the string to UTF-8 bytes.</summary>
    Task<ProcessResult> ProcessAsync(string raw, string? sourceEndpoint = null, CancellationToken ct = default);
}
