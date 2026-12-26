namespace NymBroker.Core.Endpoint;

/// <summary>
/// Result of processing one received message, returned to the source endpoint's listener: exactly one of
/// <see cref="Completed"/>, <see cref="Retry"/> or <see cref="DeadLetter"/>. Settle with a <c>switch</c> <b>expression</b>
/// over the cases and no discard arm, so the compiler warns (CS8509) when a case is not handled. It gives no warning for
/// a <c>switch</c> statement that misses one.
/// <code>
/// await (result switch
/// {
///     ProcessResult.Completed => AckAsync(),
///     ProcessResult.Retry => NackAsync(requeue: true),
///     ProcessResult.DeadLetter dead => DeadLetterAsync(dead.Reason, dead.Description)
/// });
/// </code>
/// <c>default(ProcessResult)</c> holds no case; the broker never returns it.
/// </summary>
public union ProcessResult(ProcessResult.Completed, ProcessResult.Retry, ProcessResult.DeadLetter)
{
    /// <summary>Done: ack / complete / delete the message. Use <see cref="Instance"/>.</summary>
    public sealed record Completed
    {
        public static readonly Completed Instance = new();

        private Completed() { }
    }

    /// <summary>Processing failed transiently: let the transport redeliver it (nack, abandon, back to Pending).</summary>
    /// <param name="Exception">The exception behind the failure, if any.</param>
    /// <param name="Description">Human-readable detail; defaults to the exception's message.</param>
    public sealed record Retry(Exception? Exception = null, string? Description = null)
    {
        public string? Description { get; init; } = Description ?? Exception?.Message;

        /// <summary><see cref="DeadLetter.WholeMessage"/>, for the case that this was the last attempt.</summary>
        internal byte[]? WholeMessage { get; init; }
    }

    /// <summary>
    /// The message can never succeed: dead-letter it natively. Only returned to endpoints with
    /// <see cref="IEndPointEventDriven.UsesNativeDeadLetter"/>.
    /// </summary>
    /// <param name="Reason">One of <see cref="DeadLetterReasons"/>.</param>
    /// <param name="Description">Human-readable detail; defaults to the exception's message.</param>
    /// <param name="Exception">The exception behind the failure, if any.</param>
    public sealed record DeadLetter(string Reason, string? Description = null, Exception? Exception = null)
    {
        public string? Description { get; init; } = Description ?? Exception?.Message;

        /// <summary>
        /// The reassembled split message, when the received bytes were only its last part: <see cref="Queue.LeasedQueueListener"/>
        /// keeps it as the failed message, so a replay finds all of it (#254). Null otherwise.
        /// </summary>
        internal byte[]? WholeMessage { get; init; }
    }

    /// <summary>The exception behind a <see cref="Retry"/> or <see cref="DeadLetter"/>, if any; for logging.</summary>
    public Exception? Exception => this switch
    {
        Completed => null,
        Retry retry => retry.Exception,
        DeadLetter dead => dead.Exception
    };

    /// <summary><c>"{Reason}: {Description}"</c> (or whichever part is present) for logs and error columns; null for <see cref="Completed"/>.</summary>
    public string? FailureText => this switch
    {
        Completed => null,
        Retry retry => retry.Description,
        DeadLetter { Description: null } dead => dead.Reason,
        DeadLetter dead => $"{dead.Reason}: {dead.Description}"
    };
}

/// <summary>Reasons the broker gives when it asks an endpoint to dead-letter a message.</summary>
public static class DeadLetterReasons
{
    /// <summary>The bytes could not be deserialized into a message envelope.</summary>
    public const string DeserializationFailed = "DeserializationFailed";

    /// <summary>
    /// The envelope was read, but its payload could not be turned into the type a consumer or topic subscriber takes: it
    /// doesn't fit the type, it is null, or it is a split message's part that is not valid Base64. Retrying can't help.
    /// </summary>
    public const string PayloadDeserializationFailed = "PayloadDeserializationFailed";

    /// <summary>The message was older than the configured maximum age (<c>DiscardMessagesOlderThan</c>).</summary>
    public const string Expired = "Expired";

    /// <summary>A reassembled split message used a compression codec this broker does not have.</summary>
    public const string UnknownCompression = "UnknownCompression";

    /// <summary>
    /// A reassembled split message was larger than the limit (<c>NymBrokerBuilder.LimitSplitMessageSize</c>, 64 MiB by
    /// default) after decompression; decompression stopped at the limit.
    /// </summary>
    public const string MessageTooLarge = "MessageTooLarge";

    /// <summary>
    /// A reassembled split message could not be decompressed with the codec its parts name: the data is corrupt or
    /// truncated. The description names the correlation id and the number of parts, so the other parts can be found.
    /// </summary>
    public const string DecompressionFailed = "DecompressionFailed";

    /// <summary>A consumer threw. Only used on the broker dead-letter endpoint path; native endpoints get <see cref="ProcessResult.Retry"/>.</summary>
    public const string ConsumerFailed = "ConsumerFailed";

    /// <summary>A consumer did not finish within its <c>ConsumerOptions.Timeout</c>. Like <see cref="ConsumerFailed"/>, only used on the broker dead-letter endpoint path, or when retry is off for the consumer.</summary>
    public const string ConsumerTimedOut = "ConsumerTimedOut";

    /// <summary>Topic fan-out failed. Only used on the broker dead-letter endpoint path; native endpoints get <see cref="ProcessResult.Retry"/>.</summary>
    public const string TopicDeliveryFailed = "TopicDeliveryFailed";

    /// <summary>Sending to a route's destination failed. Only used on the broker dead-letter endpoint path; native endpoints get <see cref="ProcessResult.Retry"/>.</summary>
    public const string RouteDeliveryFailed = "RouteDeliveryFailed";

    /// <summary>
    /// A route's or topic's condition threw, so the message was sent nowhere. Retrying can't help: the condition throws
    /// again for the same message. The description names the route or topic.
    /// </summary>
    public const string RouteConditionFailed = "RouteConditionFailed";

    /// <summary>
    /// The payload is protected but could not be decrypted: unknown key id, wrong key, tampered data, another algorithm,
    /// or no protector configured (<c>ProtectPayloads</c>).
    /// </summary>
    public const string PayloadUnprotectFailed = "PayloadUnprotectFailed";

    /// <summary>A plaintext payload arrived on an endpoint that requires protection (<c>PayloadProtectionOptions.RequireOnReceive</c>).</summary>
    public const string PayloadNotProtected = "PayloadNotProtected";
}
