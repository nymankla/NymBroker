using NymBroker.Core.Message;

namespace NymBroker.Benchmarks;

public sealed class CompletionTracker
{
    private int _target;
    private int _remaining;
    private TaskCompletionSource _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Makes the consumer throw, for the dead-letter scenario; the dead-letter endpoint signals instead.</summary>
    public bool ConsumerFails { get; set; }

    /// <summary>How long the consumer waits per message, as one doing I/O would; zero for the throughput scenarios.</summary>
    public TimeSpan ConsumerDelay { get; set; }

    /// <summary>Work the consumer does per message before it signals, e.g. recording it through the inbox; null for none.</summary>
    public Func<IMessageContext, CancellationToken, Task>? ConsumerWork { get; set; }

    public int Processed => _target - Volatile.Read(ref _remaining);

    public Task Prepare(int count)
    {
        _target = count;
        _tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _remaining, count);
        return _tcs.Task;
    }

    public void Signal()
    {
        if (Interlocked.Decrement(ref _remaining) == 0)
            _tcs.TrySetResult();
    }
}
