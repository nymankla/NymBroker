namespace NymBroker.Core.Endpoint.Queue;

/// <summary>
/// The settings <see cref="LeasedQueueListener"/> needs, shared by every queue-table endpoint (SQLite, PostgreSQL,
/// SQL Server). Each endpoint's settings class implements it.
/// </summary>
public interface ILeasedQueueSettings
{
    /// <summary>Messages claimed per round trip.</summary>
    int BatchSize { get; }

    /// <summary>How long to wait after a poll that found no messages. While messages are waiting, batches are claimed back to back.</summary>
    TimeSpan PollInterval { get; }

    /// <summary>
    /// How long a claimed message stays locked; afterwards another poller may claim it again. When half of it has passed,
    /// the messages of the batch that have not started go back to the queue, so it must be at least twice the time one
    /// message takes.
    /// </summary>
    TimeSpan LeaseTimeout { get; }

    /// <summary>Attempts (claims) before a message that keeps failing is marked <see cref="QueueMessageStatus.Failed"/>.</summary>
    int MaxRetryCount { get; }

    /// <summary>
    /// When true, failures are settled in the table (retried until <see cref="MaxRetryCount"/>, dead letters marked
    /// Failed at once); when false, the broker posts failures to its own dead-letter endpoint.
    /// </summary>
    bool UseNativeDeadLetter { get; }

    /// <summary>
    /// How long <see cref="QueueMessageStatus.Completed"/> rows are kept. <see cref="TimeSpan.Zero"/> keeps them forever.
    /// Used with <see cref="LeasedQueueListener.DeleteFinishedAsync"/>; a transport without that override needs none of the
    /// cleanup settings, so they all have defaults here.
    /// </summary>
    TimeSpan CompletedRetention => TimeSpan.Zero;

    /// <summary>How long <see cref="QueueMessageStatus.Failed"/> rows are kept. <see cref="TimeSpan.Zero"/> keeps them forever.</summary>
    TimeSpan FailedRetention => TimeSpan.Zero;

    /// <summary>How often old finished rows are deleted while listening. <see cref="TimeSpan.Zero"/> disables the cleanup.</summary>
    TimeSpan CleanupInterval => TimeSpan.Zero;

    /// <summary>Rows deleted per statement during cleanup.</summary>
    int CleanupBatchSize => 1000;

    /// <summary>
    /// How many messages of a claimed batch are handled at the same time (at least 1). Above 1, messages finish in any
    /// order and a consumer's shared state must be thread-safe; the real number is at most <see cref="BatchSize"/>.
    /// The next batch is claimed when the whole batch is done, or when half of <see cref="LeaseTimeout"/> has passed and
    /// the messages already started are done.
    /// </summary>
    int MaxConcurrentCalls => 1;
}

/// <summary>Row status in a queue table. The values are stored in the table, so they must not change.</summary>
public enum QueueMessageStatus
{
    Pending = 0,
    InProgress = 1,
    Completed = 2,
    Failed = 3
}

/// <summary>A claimed row.</summary>
/// <param name="QueueId">The row's key; finalize statements use it together with <paramref name="AttemptCount"/>.</param>
/// <param name="AttemptCount">The attempt count after this claim. Finalize statements must only update a row still at
/// this count, so a poller whose lease expired cannot overwrite a newer claim.</param>
/// <param name="Payload">The message bytes, passed to the broker unchanged.</param>
/// <param name="MessageId">An identifier for log messages only (for example the row's message GUID).</param>
public sealed record QueueMessage(long QueueId, int AttemptCount, byte[] Payload, object? MessageId = null);

/// <summary>
/// What to write back for a handled <see cref="QueueMessage"/>: exactly one of <see cref="Completed"/>,
/// <see cref="RetryLater"/>, <see cref="GivenBack"/> or <see cref="Failed"/>. Finalize statements read <see cref="Message"/>, <see cref="Status"/>
/// and <see cref="Error"/>; <c>default(QueueMessageOutcome)</c> holds no case and is never produced.
/// </summary>
public union QueueMessageOutcome(QueueMessageOutcome.Completed, QueueMessageOutcome.RetryLater, QueueMessageOutcome.GivenBack, QueueMessageOutcome.Failed)
{
    /// <summary>Handled: the row becomes <see cref="QueueMessageStatus.Completed"/>.</summary>
    public sealed record Completed(QueueMessage Message);

    /// <summary>
    /// Failed, attempts left: the row goes back to <see cref="QueueMessageStatus.Pending"/> with the error in <c>last_error</c>.
    /// </summary>
    public sealed record RetryLater(QueueMessage Message, string Error);

    /// <summary>
    /// Not handled at all, because its lease was running out: the row goes back to <see cref="QueueMessageStatus.Pending"/>
    /// without an error. Lower the row's attempt count by one, or the claim counts as an attempt.
    /// </summary>
    public sealed record GivenBack(QueueMessage Message);

    /// <summary>
    /// Terminal: the row becomes <see cref="QueueMessageStatus.Failed"/> with the error in <c>last_error</c>. The message's
    /// <see cref="QueueMessage.Payload"/> is another array than the claimed one when the row held the last part of a split
    /// message: it is then the whole message. Write it to the row, or a replay of the row can't rebuild the message.
    /// </summary>
    public sealed record Failed(QueueMessage Message, string? Error);

    /// <summary>The claimed row.</summary>
    public QueueMessage Message => this switch
    {
        Completed completed => completed.Message,
        RetryLater retry => retry.Message,
        GivenBack givenBack => givenBack.Message,
        Failed failed => failed.Message
    };

    /// <summary>The status to write: never <see cref="QueueMessageStatus.InProgress"/>.</summary>
    public QueueMessageStatus Status => this switch
    {
        Completed => QueueMessageStatus.Completed,
        RetryLater => QueueMessageStatus.Pending,
        GivenBack => QueueMessageStatus.Pending,
        Failed => QueueMessageStatus.Failed
    };

    /// <summary>The failure text for <c>last_error</c>; null when completed. Pending without one means <see cref="GivenBack"/>.</summary>
    public string? Error => this switch
    {
        Completed => null,
        RetryLater retry => retry.Error,
        GivenBack => null,
        Failed failed => failed.Error
    };
}
