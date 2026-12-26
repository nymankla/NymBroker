using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;

namespace NymBroker.Tests;

/// <summary>Which files the File endpoint queues for its reader, and how it treats one it can't open.</summary>
public sealed class FileEndPointQueueTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("nymbroker-file-queue-").FullName;
    private readonly CapturingLogger<FileEndPoint> _logger = new();
    private readonly ConcurrentQueue<string> _handled = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private FileEndPoint CreateEndPoint(TimeSpan pollInterval) => new("Files",
        new FileSettings { ReadPath = _folder, PostPath = _folder, IsAbsolutePath = true, PollInterval = pollInterval }, _logger);

    private void Write(string name, string content) => File.WriteAllText(Path.Combine(_folder, name), content);

    private Task HandledAsync(int count) => TestWait.UntilAsync(() => Task.FromResult(_handled.Count >= count), interval: TimeSpan.FromMilliseconds(5));

    private Func<byte[], CancellationToken, Task<ProcessResult>> Handler(TimeSpan takes) => async (content, ct) =>
    {
        await Task.Delay(takes, ct);
        _handled.Enqueue(Encoding.UTF8.GetString(content));
        return ProcessResult.Completed.Instance;
    };

    // #275: every poll queued the waiting files again, and each duplicate held the reader up for about 0.4 s.
    [Fact]
    public async Task ABacklogThatOutlastsThePollInterval_DoesNotHoldUpTheNextFile()
    {
        const int Backlog = 30;
        for (var i = 0; i < Backlog; i++) Write($"{i:00}.json", "old");
        var endpoint = CreateEndPoint(TimeSpan.FromMilliseconds(20));

        await endpoint.StartListeningAsync(Handler(takes: TimeSpan.FromMilliseconds(20)), Ct);
        await HandledAsync(Backlog);
        var waited = Stopwatch.StartNew();
        Write("new.json", "new");
        await HandledAsync(Backlog + 1);
        waited.Stop();
        await endpoint.StopListeningAsync();

        Assert.True(waited.Elapsed < TimeSpan.FromSeconds(5), $"The new file waited {waited.Elapsed}.");
        Assert.Equal("new", _handled.Last());
        Assert.Equal(Backlog + 1, _handled.Count);
        Assert.DoesNotContain(_logger.Entries, e => e.Level >= LogLevel.Warning);
    }

    [Fact]
    public async Task ANewFileWithTheNameOfAHandledOne_IsHandledToo()
    {
        var endpoint = CreateEndPoint(TimeSpan.FromMilliseconds(20));
        await endpoint.StartListeningAsync(Handler(TimeSpan.Zero), Ct);

        for (var i = 1; i <= 3; i++)
        {
            Write("same.json", $"version {i}");
            await HandledAsync(i);
        }
        await endpoint.StopListeningAsync();

        Assert.Equal(["version 1", "version 2", "version 3"], _handled);
    }

    [Fact]
    public async Task ALockedFile_IsRetried_AndSkippedWithAWarning_UntilItIsReleased()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Only Windows enforces file locks.");
        Write("locked.json", "content");
        var endpoint = CreateEndPoint(TimeSpan.FromMilliseconds(20));

        using (new FileStream(Path.Combine(_folder, "locked.json"), FileMode.Open, FileAccess.Read, FileShare.None))
        {
            await endpoint.StartListeningAsync(Handler(TimeSpan.Zero), Ct);
            await TestWait.UntilAsync(() => Task.FromResult(_logger.Entries.Any(e => e.Level == LogLevel.Warning)));
            Assert.Empty(_handled);
        }
        await HandledAsync(1);
        await endpoint.StopListeningAsync();

        Assert.Equal(["content"], _handled);
        Assert.Contains(_logger.Entries, e => e.Message.StartsWith("Retrying file read", StringComparison.Ordinal));
    }
}
