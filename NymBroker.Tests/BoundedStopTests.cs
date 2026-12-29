using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Impl;

namespace NymBroker.Tests;

/// <summary>
/// Stopping a Memory or File listener or a background wire tap is bounded, also when its handler or send ignores the
/// cancellation (#230): the work is abandoned, takes nothing more, and what was left is handled after the next start.
/// </summary>
public sealed class BoundedStopTests : IDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static readonly LoopStopTimeouts Short = new(Drain: TimeSpan.FromMilliseconds(50), AfterCancel: TimeSpan.FromMilliseconds(50));
    // Far longer than a test may take: a stop that passes has not needed it.
    private static readonly LoopStopTimeouts Long = new(Drain: TimeSpan.FromMinutes(5), AfterCancel: TimeSpan.FromMinutes(5));

    private readonly string _folder = Path.Combine(Path.GetTempPath(), $"nymbroker-stop-{Guid.NewGuid():N}");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose()
    {
        if (Directory.Exists(_folder)) Directory.Delete(_folder, recursive: true);
    }

    /// <summary>A handler (or tap send) that ignores its token and works on each message until <see cref="Release"/>.</summary>
    private sealed class StubbornHandler
    {
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ConcurrentQueue<string> Started { get; } = new();
        public ConcurrentQueue<string> Finished { get; } = new();

        public async Task SendAsync(byte[] raw, CancellationToken ct)
        {
            var text = Encoding.UTF8.GetString(raw);
            Started.Enqueue(text);
            await _release.Task;
            Finished.Enqueue(text);
        }

        public async Task<ProcessResult> HandleAsync(byte[] raw, CancellationToken ct)
        {
            await SendAsync(raw, ct);
            return ProcessResult.Completed.Instance;
        }

        public void Release() => _release.TrySetResult();
    }

    private static Task UntilAsync(Func<bool> condition) => DeferredContract.WaitUntilAsync(condition, Timeout);

    private static bool Warned<T>(CapturingLogger<T> logger, string text)
        => logger.Entries.Any(e => e.Level == LogLevel.Warning && e.Message.Contains(text, StringComparison.Ordinal));

    /// <summary>The abandoned loop has ended; anything it wrongly took would have started by then.</summary>
    private static Task AbandonedWorkEndsAsync<T>(CapturingLogger<T> logger)
        => UntilAsync(() => logger.Entries.Any(e => e.Level == LogLevel.Information && e.Message.Contains("has finished the work", StringComparison.Ordinal)));

    // --- Wire tap ---

    [Fact]
    public async Task WireTap_ASendThatIgnoresTheCancellation_DoesNotHoldTheStop_AndTheLossIsReported()
    {
        var logger = new CapturingLogger<BackgroundWireTap>();
        var send = new StubbornHandler();
        var tap = new BackgroundWireTap("Audit", 10, send.SendAsync, logger) { StopTimeouts = Short };
        tap.Start();
        foreach (var copy in new[] { "1", "2", "3" }) Assert.True(tap.TryEnqueue(Encoding.UTF8.GetBytes(copy)));
        await UntilAsync(() => send.Started.Count == 1);

        await tap.StopAsync().WaitAsync(Timeout, Ct);

        Assert.True(Warned(logger, "no longer waits"));
        Assert.True(Warned(logger, "2 copies not sent"));
        send.Release();
        await AbandonedWorkEndsAsync(logger);
        Assert.Equal(["1"], send.Started);   // the copies reported as not sent are not sent later
    }

    [Fact]
    public async Task WireTap_Stop_SendsWhatIsQueued()
    {
        var logger = new CapturingLogger<BackgroundWireTap>();
        var send = new StubbornHandler();
        var tap = new BackgroundWireTap("Audit", 10, send.SendAsync, logger) { StopTimeouts = Long };
        tap.Start();
        foreach (var copy in new[] { "1", "2", "3" }) tap.TryEnqueue(Encoding.UTF8.GetBytes(copy));

        var stopping = tap.StopAsync();
        send.Release();
        await stopping.WaitAsync(Timeout, Ct);

        Assert.Equal(["1", "2", "3"], send.Finished);
        Assert.Empty(logger.Entries);
    }

    // #325: a copy that came just as the queue was completed was dropped, and the log said that the queue was full.
    [Fact]
    public async Task WireTap_CopiesThatArriveDuringTheStop_AreQueuedOrGivenBack_NeverDropped()
    {
        const int rounds = 100;
        var logger = new CapturingLogger<BackgroundWireTap>();
        var sent = 0;
        var tap = new BackgroundWireTap("Audit", 1_000_000, (_, _) => { Interlocked.Increment(ref sent); return Task.CompletedTask; }, logger) { StopTimeouts = Long };
        var queued = 0;

        for (var round = 0; round < rounds; round++)
        {
            tap.Start();
            var writing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            // A thread of its own: it never waits, and the tests that run beside this one need the thread pool.
            var writer = Task.Factory.StartNew(() =>
            {
                while (tap.TryEnqueue([1]))
                {
                    queued++;
                    writing.TrySetResult();
                }
            }, Ct, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            await writing.Task.WaitAsync(Timeout, Ct);
            await tap.StopAsync().WaitAsync(Timeout, Ct);
            await writer.WaitAsync(Timeout, Ct);
        }

        Assert.Empty(logger.Entries);
        Assert.Equal(queued, sent);
    }

    [Fact]
    public async Task WireTap_AfterAnAbandonedSend_CanBeStartedAgain()
    {
        var logger = new CapturingLogger<BackgroundWireTap>();
        var send = new StubbornHandler();
        var tap = new BackgroundWireTap("Audit", 10, send.SendAsync, logger) { StopTimeouts = Short };
        tap.Start();
        tap.TryEnqueue("1"u8.ToArray());
        await UntilAsync(() => send.Started.Count == 1);
        await tap.StopAsync().WaitAsync(Timeout, Ct);

        tap.Start();
        Assert.True(tap.TryEnqueue("2"u8.ToArray()));
        send.Release();

        await UntilAsync(() => send.Finished.Count == 2);
        await tap.StopAsync().WaitAsync(Timeout, Ct);
    }

    // --- Memory ---

    [Fact]
    public async Task Memory_AHandlerThatIgnoresTheCancellation_DoesNotHoldTheStop_AndARestartHandlesTheRestOnce()
    {
        var logger = new CapturingLogger<MemoryQueueEndPoint>();
        var endpoint = new MemoryQueueEndPoint("Mem", logger: logger) { StopTimeouts = Short };
        var old = new StubbornHandler();
        foreach (var message in new[] { "1", "2", "3" }) await endpoint.EnqueueAsync(message, Ct);
        await endpoint.StartListeningAsync(old.HandleAsync, Ct);
        await UntilAsync(() => old.Started.Count == 1);

        await endpoint.StopListeningAsync().WaitAsync(Timeout, Ct);

        Assert.True(Warned(logger, "no longer waits"));
        var restarted = new StubbornHandler();
        restarted.Release();
        await endpoint.StartListeningAsync(restarted.HandleAsync, Ct);
        old.Release();   // the abandoned listener ends while the new one runs
        await AbandonedWorkEndsAsync(logger);
        await endpoint.PostAsync("4"u8.ToArray(), Ct);
        await UntilAsync(() => restarted.Finished.Count == 3);

        Assert.Equal(["1"], old.Started);
        Assert.Equal(["2", "3", "4"], restarted.Finished);
        await endpoint.StopListeningAsync().WaitAsync(Timeout, Ct);
    }

    [Fact]
    public async Task Memory_AHandlerThatReturnsAfterTheCancellation_GetsNoFurtherMessage()
    {
        var endpoint = new MemoryQueueEndPoint("Mem") { StopTimeouts = Short with { AfterCancel = TimeSpan.FromMinutes(5) } };
        var started = 0;
        await endpoint.EnqueueAsync("1", Ct);
        await endpoint.EnqueueAsync("2", Ct);
        await endpoint.StartListeningAsync(async (_, ct) =>
        {
            Interlocked.Increment(ref started);
            // Returns normally at the cancellation.
            await Task.Delay(System.Threading.Timeout.Infinite, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return ProcessResult.Completed.Instance;
        }, Ct);

        await endpoint.StopListeningAsync().WaitAsync(Timeout, Ct);

        Assert.Equal(1, Volatile.Read(ref started));
        var left = new List<string>();
        await foreach (var message in endpoint.ReadAsync(Ct)) left.Add(message);
        Assert.Equal(["2"], left);
    }

    [Fact]
    public async Task Memory_ACancellationCallbackThatBlocks_DoesNotHoldTheStop()
    {
        var endpoint = new MemoryQueueEndPoint("Mem") { StopTimeouts = Short };
        using var unblock = new ManualResetEventSlim();
        var handling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await endpoint.EnqueueAsync("1", Ct);
        await endpoint.StartListeningAsync(async (_, ct) =>
        {
            await using var blocking = ct.Register(() => unblock.Wait(CancellationToken.None));
            handling.SetResult();
            await Task.Delay(System.Threading.Timeout.Infinite, ct);
            return ProcessResult.Completed.Instance;
        }, Ct);
        await handling.Task.WaitAsync(Timeout, Ct);

        try { await endpoint.StopListeningAsync().WaitAsync(Timeout, Ct); }
        finally { unblock.Set(); }
    }

    [Fact]
    public async Task Memory_Stop_HandlesWhatIsQueued()
    {
        var logger = new CapturingLogger<MemoryQueueEndPoint>();
        var endpoint = new MemoryQueueEndPoint("Mem", logger: logger) { StopTimeouts = Long };
        var handler = new StubbornHandler();
        foreach (var message in new[] { "1", "2", "3" }) await endpoint.EnqueueAsync(message, Ct);
        await endpoint.StartListeningAsync(handler.HandleAsync, Ct);

        var stopping = endpoint.StopListeningAsync();
        handler.Release();
        await stopping.WaitAsync(Timeout, Ct);

        Assert.Equal(["1", "2", "3"], handler.Finished);
        Assert.Empty(logger.Entries);
    }

    // --- File ---

    private FileEndPoint CreateFileEndPoint(ILogger<FileEndPoint> logger, LoopStopTimeouts timeouts) => new("F",
        new FileSettings { ReadPath = _folder, PostPath = _folder, IsAbsolutePath = true, PollInterval = TimeSpan.Zero }, logger) { StopTimeouts = timeouts };

    private int FileCount(string pattern) => Directory.GetFiles(_folder, pattern).Length;

    [Fact]
    public async Task File_AHandlerThatIgnoresTheCancellation_DoesNotHoldTheStop_AndARestartHandlesTheRestOnce()
    {
        var logger = new CapturingLogger<FileEndPoint>();
        var endpoint = CreateFileEndPoint(logger, Short);
        var old = new StubbornHandler();
        foreach (var message in new[] { "1", "2", "3" }) await endpoint.PostAsync(Encoding.UTF8.GetBytes(message), Ct);
        await endpoint.StartListeningAsync(old.HandleAsync, Ct);
        await UntilAsync(() => old.Started.Count == 1);

        await endpoint.StopListeningAsync().WaitAsync(Timeout, Ct);

        Assert.True(Warned(logger, "no longer waits"));
        old.Release();
        await AbandonedWorkEndsAsync(logger);
        Assert.Single(old.Started);
        Assert.Equal((1, 2), (FileCount("*.processed"), FileCount("*.json")));   // only the file handed over is marked

        var restarted = new StubbornHandler();
        restarted.Release();
        await endpoint.StartListeningAsync(restarted.HandleAsync, Ct);
        await UntilAsync(() => restarted.Finished.Count == 2);
        await endpoint.StopListeningAsync().WaitAsync(Timeout, Ct);
        Assert.Equal(["1", "2", "3"], old.Started.Concat(restarted.Started).Order());
    }

    [Fact]
    public async Task File_Stop_FinishesTheRunningFile_AndLeavesTheRest()
    {
        var logger = new CapturingLogger<FileEndPoint>();
        var endpoint = CreateFileEndPoint(logger, Long);
        var handler = new StubbornHandler();
        await endpoint.PostAsync("1"u8.ToArray(), Ct);
        await endpoint.PostAsync("2"u8.ToArray(), Ct);
        await endpoint.StartListeningAsync(handler.HandleAsync, Ct);
        await UntilAsync(() => handler.Started.Count == 1);

        var stopping = endpoint.StopListeningAsync();
        handler.Release();
        await stopping.WaitAsync(Timeout, Ct);

        Assert.Single(handler.Finished);
        Assert.Equal((1, 1), (FileCount("*.processed"), FileCount("*.json")));
        Assert.Empty(logger.Entries);
    }
}
