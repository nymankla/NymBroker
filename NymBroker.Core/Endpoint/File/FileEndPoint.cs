using System.Collections.Concurrent;
using System.Globalization;
using System.IO.Enumeration;
using System.Threading.Channels;
using NymBroker.Core.Endpoint.HealthCheck;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Resilience;
using NymBroker.Shared;

namespace NymBroker.Core.Endpoint.File;

public sealed class FileEndPoint : IEndPointEventDriven, IDeferredEndPoint
{
    private const string DeferredFilePrefix = "deferred-";
    private const string DeferredTimeFormat = "yyyyMMddHHmmssfffffff";   // whole ticks, so rounding can never make a file due early
    private const string ProcessedExtension = ".processed";
    private const string UnfinishedExtension = ".nymbroker-tmp";
    // Task.Delay rejects longer waits (about 49 days); the reader checks a file again after each step.
    private static readonly TimeSpan MaxDelayStep = TimeSpan.FromDays(1);

    private readonly FileSettings _settings;
    private readonly ILogger<FileEndPoint> _logger;
    private readonly DirectoryInfo _readDir;
    private readonly DirectoryInfo _postDir;
    private readonly RetryPolicy _fileReadyPolicy;
    private readonly string _name;
    private volatile Listener? _listener;
    // Held while the endpoint starts or stops, so they run one at a time, in the order they were called.
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    private readonly ListenerHandlers _handlers;

    public EndpointMode Mode { get; }

    /// <summary>A handler that never returns must not keep the broker from stopping. Settable for the tests.</summary>
    internal LoopStopTimeouts StopTimeouts { get; init; } = new(Drain: TimeSpan.FromSeconds(30), AfterCancel: TimeSpan.FromSeconds(10));

    public FileEndPoint(string name, FileSettings settings, ILogger<FileEndPoint> logger, EndpointMode mode = EndpointMode.ReadWrite)
    {
        _name = name;
        Mode = mode;
        _settings = settings;
        _logger = logger;
        _handlers = new ListenerHandlers(name, logger);

        var basePath = settings.IsAbsolutePath
            ? string.Empty
            : AppContext.BaseDirectory;

        _readDir = new DirectoryInfo(Path.Combine(basePath, settings.ReadPath));
        _postDir = new DirectoryInfo(Path.Combine(basePath, settings.PostPath));

        _readDir.Create();
        _postDir.Create();

        _fileReadyPolicy = CreateFileReadyPolicy();
    }

    /// <summary>Retries a read while another process still holds the file (an <see cref="IOException"/>). A file that is gone does not come back.</summary>
    private RetryPolicy CreateFileReadyPolicy()
        => new(new RetryOptions
        {
            MaxRetryAttempts = 4,
            Delay = TimeSpan.FromMilliseconds(25),
            BackoffType = RetryBackoffType.Exponential,
            UseJitter = true,
            ShouldHandle = static ex => ex is IOException and not FileNotFoundException,
            OnRetry = args =>
            {
                _logger.LogDebug(
                    "Retrying file read after transient file access failure on attempt {Attempt}: {Error}",
                    args.AttemptNumber + 1,
                    args.Exception.Message);
                return ValueTask.CompletedTask;
            }
        });

    public Task PostAsync(byte[] message, CancellationToken ct = default)
        => WriteFileAsync($"{DateTime.UtcNow:yyyyMMddHHmmss}_{Guid.NewGuid():N}.json", message, ct);

    /// <summary>
    /// Writes under a temporary name and then renames, so a reader never sees part of a message, also when the write is
    /// interrupted (#273). On Linux nothing else stops a reader from taking a file that is still open.
    /// </summary>
    private async Task WriteFileAsync(string name, byte[] message, CancellationToken ct)
    {
        var path = Path.Combine(_postDir.FullName, name);
        var unfinished = path + UnfinishedExtension;
        try
        {
            await System.IO.File.WriteAllBytesAsync(unfinished, message, ct);
            System.IO.File.Move(unfinished, path);
        }
        catch
        {
            DeleteUnfinished(unfinished);
            throw;
        }
    }

    private void DeleteUnfinished(string path)
    {
        try
        {
            if (System.IO.File.Exists(path)) System.IO.File.Delete(path);   // Delete throws when the folder is gone
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(ex, "Could not delete '{File}' after its write failed. No reader takes it; it can be deleted by hand", path);
        }
    }

    /// <summary>
    /// Writes the file now, with its delivery time in the name (<c>deferred-&lt;UTC time&gt;_&lt;guid&gt;.json</c>). A
    /// <see cref="FileEndPoint"/> reading the folder leaves the file alone until then, so it survives a restart of either
    /// side. Another program reading the folder has to do the same.
    /// </summary>
    public Task PostDeferredAsync(byte[] message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        if (deliverAt <= DateTimeOffset.UtcNow) return PostAsync(message, ct);

        var time = deliverAt.UtcDateTime.ToString(DeferredTimeFormat, CultureInfo.InvariantCulture);
        return WriteFileAsync($"{DeferredFilePrefix}{time}_{Guid.NewGuid():N}.json", message, ct);
    }

    /// <summary>The time in a deferred file's name; null for any other file, which is due at once.</summary>
    private static DateTimeOffset? GetDeliverAt(FileInfo file)
    {
        if (!file.Name.StartsWith(DeferredFilePrefix, StringComparison.Ordinal)) return null;

        var separator = file.Name.IndexOf('_', DeferredFilePrefix.Length);
        if (separator < 0) return null;

        return DateTimeOffset.TryParseExact(file.Name.AsSpan(DeferredFilePrefix.Length, separator - DeferredFilePrefix.Length),
            DeferredTimeFormat, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var deliverAt)
            ? deliverAt
            : null;
    }

    private static bool IsDue(FileInfo file) => GetDeliverAt(file) is not { } deliverAt || deliverAt <= DateTimeOffset.UtcNow;

    // Queues the file again when it is due, also if PollInterval is off.
    private void WakeWhenDue(Listener listener, FileInfo file, DateTimeOffset deliverAt)
    {
        if (!listener.WaitingFiles.TryAdd(file.FullName, 0)) return;

        _ = Task.Run(async () =>
        {
            try
            {
                await WaitUntilDueAsync(listener, file, deliverAt);
                listener.Queue(file);
            }
            catch (OperationCanceledException) when (listener.Stopping.IsCancellationRequested) { }   // read again at the next start
            catch (Exception ex) { _logger.LogError(ex, "Error waiting for deferred file '{File}'", file.Name); }
        }, CancellationToken.None);
    }

    /// <summary>Waits until the file is due, or at most <see cref="MaxDelayStep"/>, and then lets it be woken again.</summary>
    private static async Task WaitUntilDueAsync(Listener listener, FileInfo file, DateTimeOffset deliverAt)
    {
        try
        {
            var wait = deliverAt - DateTimeOffset.UtcNow;
            if (wait > TimeSpan.Zero)
                await Task.Delay(wait < MaxDelayStep ? wait : MaxDelayStep, listener.Stopping);
        }
        finally
        {
            listener.WaitingFiles.TryRemove(file.FullName, out _);   // before the caller writes: the reader may need a new wake-up
        }
    }

    /// <summary>Starts reading on the thread pool and returns.</summary>
    /// <exception cref="InvalidOperationException">The endpoint is already listening.</exception>
    public async Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        ThrowIfListening();   // at once, also while a stop waits for the running handler
        await _lifecycleLock.WaitAsync(CancellationToken.None);
        try
        {
            ThrowIfListening();
            await StartAsync(_handlers.Mark(handler), ct);
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private void ThrowIfListening()
    {
        if (_listener is not null)
            throw new InvalidOperationException($"File endpoint '{_name}' is already listening.");
    }

    // Must be called while holding _lifecycleLock.
    private async Task StartAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        var listener = _listener = new Listener(ct);

        // Single reader loop — only this task reads from the channel, so files are processed one at
        // a time. A file can still be queued again just after it was taken (watcher and poll scan race for it):
        // ReadAndArchiveAsync then finds it gone and returns null at once, and no handler call is made.
        listener.Loop = Task.Run(() => ProcessFilesAsync(listener, handler), CancellationToken.None);

        try
        {
            StartWatching(listener);
        }
        catch
        {
            // The folder could not be watched or read (it may be gone): stop the reader loop again, so the endpoint can be started later.
            await StopAsync();
            throw;
        }
    }

    private void StartWatching(Listener listener)
    {
        var watcher = listener.Watcher = new FileSystemWatcher(_readDir.FullName, _settings.SearchPattern)
        {
            NotifyFilter       = NotifyFilters.FileName,
            InternalBufferSize = 65536,
            EnableRaisingEvents = true
        };
        watcher.Created += (_, e) => QueueIfForReader(listener, e);
        watcher.Renamed += (_, e) => QueueIfForReader(listener, e);   // how a file gets its name once it is complete
        watcher.Error   += (_, e) => OnWatcherError(listener, e);

        // Queue any files already present when listening starts.
        QueueExistingFiles(listener);

        // Periodic poll — catches files whose watcher events were dropped under burst load.
        if (_settings.PollInterval > TimeSpan.Zero)
            listener.Poll = Task.Run(() => PollAsync(listener), CancellationToken.None);
    }

    private async Task PollAsync(Listener listener)
    {
        using var timer = new PeriodicTimer(_settings.PollInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(listener.Stopping))
                QueueExistingFiles(listener);
        }
        catch (OperationCanceledException) when (listener.Stopping.IsCancellationRequested) { }
        catch (Exception ex) { _logger.LogError(ex, "Error in poll loop for '{Dir}'", _readDir.FullName); }
    }

    private void QueueExistingFiles(Listener listener)
    {
        foreach (var file in FindFiles())
            listener.Queue(file);
    }

    // A rename is reported when either name matches the pattern, such as the endpoint's own rename to .processed.
    private void QueueIfForReader(Listener listener, FileSystemEventArgs e)
    {
        var file = new FileInfo(e.FullPath);
        if (MatchesSearchPattern(file.Name) && !IsOwnName(file.Name)) listener.Queue(file);
    }

    private IEnumerable<FileInfo> FindFiles()
        => _readDir.GetFiles(_settings.SearchPattern).Where(static file => !IsOwnName(file.Name));

    /// <summary>The same rules as <see cref="DirectoryInfo.GetFiles(string)"/>.</summary>
    private bool MatchesSearchPattern(string name)
        => FileSystemName.MatchesWin32Expression(FileSystemName.TranslateWin32Expression(_settings.SearchPattern), name,
            ignoreCase: OperatingSystem.IsWindows() || OperatingSystem.IsMacOS());

    /// <summary>A file already handled or not complete yet, which a wide pattern such as <c>*</c> matches too.</summary>
    private static bool IsOwnName(string name)
        => name.EndsWith(ProcessedExtension, StringComparison.OrdinalIgnoreCase) || name.EndsWith(UnfinishedExtension, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Waits for the file being handled, so no handler runs after this returns. Files not read yet stay in the folder for
    /// the next start. After 30 seconds the running handler is cancelled. A handler that ignores that is abandoned after 10
    /// more seconds: it may still be running, also beside the handler of a later start, but takes no further file. Called by one of this endpoint's
    /// handlers it returns after 3 seconds at the latest, and the stop goes on in the background.
    /// </summary>
    public Task StopListeningAsync() => _handlers.StopAsync(StopInTurnAsync);

    private async Task StopInTurnAsync()
    {
        await _lifecycleLock.WaitAsync();
        try
        {
            await StopAsync();
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    // Must be called while holding _lifecycleLock.
    private async Task StopAsync()
    {
        if (_listener is not { } listener) return;

        listener.StopQueueing();
        await listener.StopReadingAsync();
        await listener.Poll;
        try
        {
            await StopTimeouts.StopAsync(listener.Loop, listener.CancelHandlerAsync, _logger, $"File endpoint '{_name}'");
        }
        finally
        {
            _listener = null;
            listener.DisposeAfter(listener.Loop);
        }
    }

    /// <summary>Everything that exists only while the endpoint is listening.</summary>
    private sealed class Listener : IDisposable
    {
        private readonly CancellationTokenSource _stopping;
        private readonly CancellationTokenSource _handler;

        /// <summary>
        /// All file events (watcher + poll + startup scan) feed into this channel. Its single reader ensures only one
        /// task processes a given file at a time, eliminating the concurrent-rename race that caused lost signals.
        /// </summary>
        private readonly Channel<FileInfo> _files = Channel.CreateUnbounded<FileInfo>(
            new UnboundedChannelOptions { SingleReader = true, AllowSynchronousContinuations = false });

        /// <summary>The files in the channel: every poll sees a backlog again and must not add it once more (#275).</summary>
        private readonly ConcurrentDictionary<string, byte> _queued = new(StringComparer.Ordinal);

        /// <param name="ct">The broker's startup token. Linked, because stopping does not cancel it.</param>
        public Listener(CancellationToken ct)
        {
            _stopping = CancellationTokenSource.CreateLinkedTokenSource(ct);
            _handler = CancellationTokenSource.CreateLinkedTokenSource(ct);
            // Read once: a wake-up may still look at the token after the source has been disposed.
            Stopping = _stopping.Token;
            HandlerStopping = _handler.Token;
        }

        /// <summary>Ends the reading, polling and waiting at once.</summary>
        public CancellationToken Stopping { get; }

        /// <summary>Ends only a handler that outlasts the drain timeout of <see cref="StopTimeouts"/>.</summary>
        public CancellationToken HandlerStopping { get; }

        /// <summary>Queues the file for the reader, unless it is waiting there already.</summary>
        public void Queue(FileInfo file)
        {
            if (_queued.TryAdd(file.FullName, 0))
                _files.Writer.TryWrite(file);
        }

        /// <summary>The queued files, until the stop. From here on, a file can be queued again: a new one may get the same name.</summary>
        public async IAsyncEnumerable<FileInfo> TakeFilesAsync()
        {
            await foreach (var file in _files.Reader.ReadUntilCancelledAsync(Stopping))
            {
                _queued.TryRemove(file.FullName, out _);
                yield return file;
            }
        }

        /// <summary>Files waiting for their time, each with one wake-up: the poll loop sees them again and must not add more.</summary>
        public ConcurrentDictionary<string, byte> WaitingFiles { get; } = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Null when the folder could not be watched.</summary>
        public FileSystemWatcher? Watcher { get; set; }

        public Task Loop { get; set; } = Task.CompletedTask;

        /// <summary>Already completed when polling is off.</summary>
        public Task Poll { get; set; } = Task.CompletedTask;

        /// <summary>No more files are queued after this.</summary>
        public void StopQueueing()
        {
            if (Watcher is not null)
            {
                Watcher.EnableRaisingEvents = false;
                Watcher.Dispose();
            }
            _files.Writer.TryComplete();
        }

        public Task StopReadingAsync() => _stopping.CancelAsync();

        public Task CancelHandlerAsync() => _handler.CancelAsync();

        public void Dispose()
        {
            _stopping.Dispose();
            _handler.Dispose();
        }
    }

    public async IAsyncEnumerable<string> ReadAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        foreach (var file in FindFiles())
        {
            if (ct.IsCancellationRequested) yield break;
            if (!IsDue(file)) continue;
            var content = await ReadAndArchiveAsync(file, ct);
            if (content != null) yield return ToText(content);
        }
    }

    /// <summary>UTF-8, or the encoding a byte order mark names, which is not part of the text.</summary>
    private static string ToText(byte[] content)
    {
        using var reader = new StreamReader(new MemoryStream(content));
        return reader.ReadToEnd();
    }

    /// <summary>Healthy when both directories exist; the check only reads directory metadata.</summary>
    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult(CheckDirectories());

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => CheckDirectories();

    private IHealthCheckResult CheckDirectories()
    {
        try
        {
            return _readDir.Exists && _postDir.Exists
                ? HealthCheckResult.Healthy()
                : HealthCheckResult.Unhealthy($"Directory missing: read={_readDir.FullName} post={_postDir.FullName}");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "File endpoint health check failed (read={ReadPath}, post={PostPath})", _readDir.FullName, _postDir.FullName);
            return HealthCheckResult.Unhealthy(ex.Message);
        }
    }

    private void OnWatcherError(Listener listener, ErrorEventArgs e)
    {
        _logger.LogError(e.GetException(), "FileSystemWatcher error on '{Dir}' — some file events may have been lost", _readDir.FullName);
        // Re-scan so any files whose events were dropped are still queued. This runs on a thread pool callback, where an
        // exception (the folder itself may be gone, which is why the watcher failed) would end the process.
        try { QueueExistingFiles(listener); }
        catch (Exception ex) { _logger.LogError(ex, "Could not re-scan '{Dir}' after the watcher error", _readDir.FullName); }
    }

    private async Task ProcessFilesAsync(Listener listener, Func<byte[], CancellationToken, Task<ProcessResult>> handler)
    {
        var stopping = listener.Stopping;
        var handlerToken = listener.HandlerStopping;
        try
        {
            await foreach (var file in listener.TakeFilesAsync())
            {
                if (GetDeliverAt(file) is { } deliverAt && deliverAt > DateTimeOffset.UtcNow)
                {
                    WakeWhenDue(listener, file, deliverAt);
                    continue;
                }
                var content = await ReadAndArchiveAsync(file, stopping);
                if (content == null) continue;

                var result = await EndpointHandler.InvokeAsync(handler, content, _logger, _name, handlerToken, file.Name);
                // The file was already renamed to .processed, so it cannot be redelivered; the broker never
                // asks this endpoint to dead-letter (UsesNativeDeadLetter is false).
                if (result is not ProcessResult.Completed)
                    _logger.LogError(result.Exception, "File '{File}' was not processed ({Failure}) and will not be retried",
                        file.Name, result.FailureText);
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested || handlerToken.IsCancellationRequested) { }
        catch (Exception ex) { _logger.LogCritical(ex, "File processing loop terminated unexpectedly for '{Dir}'", _readDir.FullName); }
    }

    private static async ValueTask<byte[]> ReadAndRenameAsync(string path, CancellationToken ct)
    {
        using var fs = new FileStream(path, FileMode.Open, FileAccess.Read,
            FileShare.ReadWrite | FileShare.Delete, bufferSize: 4096, useAsync: false);
        using var buffer = new MemoryStream();
        await fs.CopyToAsync(buffer, ct);
        var content = buffer.ToArray();
        // Guard: writer may not have flushed yet when the Created event fires early.
        // Throw so the retry policy retries; the file is NOT renamed and stays available for re-read.
        if (content.Length == 0)
            throw new IOException("File has no content yet.");
        ct.ThrowIfCancellationRequested();   // stopped (or given up on) while reading: leave the file for the next start
        // Rename to .processed so it is not picked up again.
        System.IO.File.Move(path, Path.ChangeExtension(path, ProcessedExtension), overwrite: true);
        return content;
    }

    /// <summary>The file's bytes, unchanged: an input transformer may expect another encoding or a binary format (#258).</summary>
    private async Task<byte[]?> ReadAndArchiveAsync(FileInfo file, CancellationToken ct)
    {
        try
        {
            return await _fileReadyPolicy.ExecuteAsync(token => ReadAndRenameAsync(file.FullName, token), ct);
        }
        catch (FileNotFoundException)
        {
            _logger.LogDebug("'{File}' is gone: it was taken already, here or by another reader of the folder", file.Name);
            return null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning("Could not read '{File}' after retries: {Error}", file.Name, ex.Message);
            return null;
        }
    }
}
