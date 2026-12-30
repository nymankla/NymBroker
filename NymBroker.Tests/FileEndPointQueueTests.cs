using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.File;

namespace NymBroker.Tests;

/// <summary>Which files the File endpoint queues for its reader, how it treats one it can't open, and how it writes its own.</summary>
public sealed class FileEndPointQueueTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("nymbroker-file-queue-").FullName;
    private readonly CapturingLogger<FileEndPoint> _logger = new();
    private readonly ConcurrentQueue<string> _handled = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private FileEndPoint CreateEndPoint(TimeSpan pollInterval, string searchPattern = "*.json") => new("Files",
        new FileSettings { ReadPath = _folder, PostPath = _folder, IsAbsolutePath = true, PollInterval = pollInterval, SearchPattern = searchPattern }, _logger);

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

    // #273: the way for another program to hand over a complete file. The watcher only listened for new files.
    [Theory]
    [InlineData("*.json")]
    [InlineData("*")]
    [InlineData("order?.*")]
    public async Task AFileRenamedIntoThePattern_IsHandledOnce_WithoutPolling(string searchPattern)
    {
        var endpoint = CreateEndPoint(TimeSpan.Zero, searchPattern);
        await endpoint.StartListeningAsync(Handler(TimeSpan.Zero), Ct);

        Write("order1.json.nymbroker-tmp", "complete");
        File.Move(Path.Combine(_folder, "order1.json.nymbroker-tmp"), Path.Combine(_folder, "order1.json"));
        await HandledAsync(1);
        await Task.Delay(200, Ct);   // the endpoint's own rename to .processed is reported too
        await endpoint.StopListeningAsync();

        Assert.Equal(["complete"], _handled);
    }

    [Fact]
    public async Task ARenameOutOfThePattern_IsNotHandled()
    {
        Write("later.txt", "x");
        var endpoint = CreateEndPoint(TimeSpan.Zero);
        await endpoint.StartListeningAsync(Handler(TimeSpan.Zero), Ct);

        File.Move(Path.Combine(_folder, "later.txt"), Path.Combine(_folder, "later.md"));
        Write("next.json", "next");
        await HandledAsync(1);
        await endpoint.StopListeningAsync();

        Assert.Equal(["next"], _handled);
    }

    [Fact]
    public async Task APatternThatMatchesEverything_SkipsHandledAndUnfinishedFiles()
    {
        Write("old.processed", "handled before");
        Write("half.json.nymbroker-tmp", "hal");
        Write("new.json", "new");
        var endpoint = CreateEndPoint(TimeSpan.FromMilliseconds(20), "*");

        await endpoint.StartListeningAsync(Handler(TimeSpan.Zero), Ct);
        await HandledAsync(1);
        await Task.Delay(200, Ct);   // several scans
        await endpoint.StopListeningAsync();
        await foreach (var content in endpoint.ReadAsync(Ct)) _handled.Enqueue(content);

        Assert.Equal(["new"], _handled);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APostedFile_GetsItsNameOnlyWhenItIsComplete(bool deferred)
    {
        var endpoint = CreateEndPoint(TimeSpan.Zero);
        var events = new ConcurrentQueue<WatcherChangeTypes>();
        using var watcher = new FileSystemWatcher(_folder, "*.json") { NotifyFilter = NotifyFilters.FileName, EnableRaisingEvents = true };
        watcher.Created += (_, e) => events.Enqueue(e.ChangeType);
        watcher.Renamed += (_, e) => events.Enqueue(e.ChangeType);

        if (deferred) await endpoint.PostDeferredAsync("message"u8.ToArray(), DateTimeOffset.UtcNow.AddHours(1), Ct);
        else await endpoint.PostAsync("message"u8.ToArray(), Ct);
        await TestWait.UntilAsync(() => Task.FromResult(!events.IsEmpty));

        Assert.Equal([WatcherChangeTypes.Renamed], events);
        Assert.Equal("message", File.ReadAllText(Assert.Single(Directory.GetFiles(_folder))));
    }

    [Fact]
    public async Task APostThatFails_Throws_AndLeavesNoFile()
    {
        var endpoint = CreateEndPoint(TimeSpan.Zero);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => endpoint.PostAsync("message"u8.ToArray(), cancelled.Token));

        Assert.Empty(Directory.GetFiles(_folder));
        Assert.Empty(_logger.Entries);
    }

    [Fact]
    public Task StartsAtOnce_OnlyOneSucceeds()
        => OverlappingStopContract.StartsAtOnce_OnlyOneSucceeds(() => CreateEndPoint(TimeSpan.Zero));

    [Fact]
    public Task RestartAfterOneOfTwoStops_KeepsTheNewListener()
        => OverlappingStopContract.RestartAfterOneOfTwoStops_KeepsTheNewListener(() =>
        {
            var folder = Path.Combine(_folder, Guid.NewGuid().ToString("N"));
            return new FileEndPoint("Files", new FileSettings { ReadPath = folder, PostPath = folder, IsAbsolutePath = true, PollInterval = TimeSpan.FromMilliseconds(50) }, _logger);
        });
}
