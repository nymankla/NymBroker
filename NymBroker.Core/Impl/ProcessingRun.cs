using System.Diagnostics;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;

namespace NymBroker.Core.Impl;

/// <summary>One received message on its way through the pipeline; a split message's parts and whole share one.</summary>
internal sealed class ProcessingRun(string? source, bool nativeDeadLetter, Activity? activity, TagList tags)
{
    private readonly TagList _tags = tags;

    public string? Source { get; } = source;

    /// <summary>
    /// The transport has its own dead-letter queue and settles failures itself (Retry / DeadLetter); for all others
    /// the broker posts to its dead-letter endpoint and reports Completed.
    /// </summary>
    public bool NativeDeadLetter { get; } = nativeDeadLetter;

    /// <summary>
    /// Set while a reassembled split message is processed whose source could only dead-letter the last part of it: the
    /// broker posts the whole message to its dead-letter endpoint instead (#254). Retries are left to the source.
    /// </summary>
    public bool BrokerKeepsDeadLetter { get; set; }

    /// <summary>The parts of the reassembled message arrived encrypted, so the whole is encrypted again before it is stored.</summary>
    public bool PartsWereProtected { get; set; }

    public bool EndpointKeepsDeadLetter => NativeDeadLetter && !BrokerKeepsDeadLetter;

    public Activity? Activity { get; } = activity;
    public bool Failed { get; private set; }

    /// <summary>
    /// The message was dead-lettered, by the endpoint or by the broker (posted to its dead-letter endpoint, or dropped
    /// when none is configured). The broker then reports Completed for a non-native source, although nothing processed it.
    /// </summary>
    public bool DeadLettered { get; private set; }

    public void MarkDeadLettered() => DeadLettered = true;

    public void RecordFailure(Exception? exception = null)
    {
        if (Failed) return;
        Failed = true;
        NymBrokerDiagnostics.MessagesFailed.Add(1, in _tags);
        if (exception != null)
            Activity?.SetTag("error.type", exception.GetType().FullName);
        Activity?.SetStatus(ActivityStatusCode.Error);
    }
}

/// <summary>Why a message is dead-lettered: what <see cref="ProcessResult.DeadLetter"/> and <see cref="DeadLetterInfo"/> carry.</summary>
internal readonly record struct DeadLetterCause(string Reason, string? Description, Exception? Exception)
{
    public static DeadLetterCause Of(string reason, Exception ex) => new(reason, ex.Message, ex);
}
