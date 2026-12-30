using System.Text;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NymBroker.Endpoint.Sqlite;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;

namespace NymBroker.Tests;

public sealed class SqliteEndPointTests : IAsyncDisposable
{
    private readonly SqliteEndPoint _ep = new("test-sql",
        new SqliteSettings { ConnectionString = "Data Source=:memory:", AutoCreateTable = true },
        NullLogger<SqliteEndPoint>.Instance);

    public async ValueTask DisposeAsync() => await _ep.DisposeAsync();

    [Fact]
    public async Task PostAsync_InsertsRow()
    {
        var payload = """{"test":true}""";
        await _ep.PostAsync(Encoding.UTF8.GetBytes(payload), TestContext.Current.CancellationToken);

        var items = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            items.Add(item);

        Assert.Single(items);
        Assert.Equal(payload, items[0]);
    }

    // #198: stopping early returned only the current item; the rest of the batch stayed InProgress until the lease expired.
    [Fact]
    public async Task ReadAsync_StoppedAfterTheFirstItem_ReturnsTheWholeBatchToPending()
    {
        await Post("""{"n":1}""");
        await Post("""{"n":2}""");
        await Post("""{"n":3}""");

        await foreach (var _ in _ep.ReadAsync(TestContext.Current.CancellationToken))
            break;

        var items = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            items.Add(item);
        Assert.Equal(["""{"n":1}""", """{"n":2}""", """{"n":3}"""], items);
    }

    // #298: the messages that were never handed out had used up an attempt too, so they failed after fewer real ones.
    [Fact]
    public async Task ReadAsync_StoppedAfterTheFirstItem_CountsAnAttemptOnlyForThatItem()
    {
        await Post("""{"n":1}""");
        await Post("""{"n":2}""");
        await Post("""{"n":3}""");

        await foreach (var _ in _ep.ReadAsync(TestContext.Current.CancellationToken))
            break;

        var attempts = await PendingAttempts();
        Assert.Equal([1, 0, 0], attempts);
    }

    [Fact]
    public async Task ReadAsync_CancelledBetweenTwoItems_CountsNoAttemptForTheRest()
    {
        await Post("""{"n":1}""");
        await Post("""{"n":2}""");
        await Post("""{"n":3}""");

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        await foreach (var _ in _ep.ReadAsync(cts.Token))
            await cts.CancelAsync();

        var attempts = await PendingAttempts();
        Assert.Equal([0, 0], attempts);
    }

    // #324: the fraction of the second was dropped, so a lease taken late in one ended almost at once.
    [Fact]
    public async Task ALeaseTakenLateInASecond_IsNotShorterThanConfigured()
    {
        await using var ep = new SqliteEndPoint("late",
            new SqliteSettings { ConnectionString = "Data Source=:memory:", LeaseTimeout = TimeSpan.FromSeconds(1) }, NullLogger<SqliteEndPoint>.Instance);
        await ep.PostAsync("1"u8.ToArray(), TestContext.Current.CancellationToken);
        await TestClock.UntilLateInTheSecondAsync(TestContext.Current.CancellationToken);
        await using var first = ep.ReadAsync(TestContext.Current.CancellationToken).GetAsyncEnumerator(TestContext.Current.CancellationToken);
        Assert.True(await first.MoveNextAsync());

        await Task.Delay(500, TestContext.Current.CancellationToken);

        await using var second = ep.ReadAsync(TestContext.Current.CancellationToken).GetAsyncEnumerator(TestContext.Current.CancellationToken);
        Assert.False(await second.MoveNextAsync());
    }

    // #307: the whole batch was handed out, also when its lease had expired and another poller could have claimed it again.
    [Fact]
    public async Task ReadAsync_WhenHalfTheLeaseHasPassed_GivesTheRestBackWithoutAnAttempt()
    {
        await using var ep = new SqliteEndPoint("slow-reader",
            new SqliteSettings { ConnectionString = "Data Source=:memory:", LeaseTimeout = TimeSpan.FromSeconds(1) }, NullLogger<SqliteEndPoint>.Instance);
        foreach (var payload in new[] { "1", "2", "3" })
            await ep.PostAsync(Encoding.UTF8.GetBytes(payload), TestContext.Current.CancellationToken);

        var items = new List<string>();
        await foreach (var item in ep.ReadAsync(TestContext.Current.CancellationToken))
        {
            items.Add(item);
            await Task.Delay(600, TestContext.Current.CancellationToken);
        }

        Assert.Equal(["1"], items);
        var pending = (await ep.GetMessagesAsync(QueueInspectionState.Pending, ct: TestContext.Current.CancellationToken)).Messages;
        Assert.Equal([("2", 0), ("3", 0)], pending.Select(m => (Encoding.UTF8.GetString(m.Payload.ToArray()), m.Attempts)));
    }

    [Fact]
    public async Task ReadAsync_MovingPastAnItem_CompletesIt_AndStoppingReturnsTheRest()
    {
        await Post("""{"n":1}""");
        await Post("""{"n":2}""");
        await Post("""{"n":3}""");

        var first = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            if (first.Count == 1) break;
            else first.Add(item);

        var rest = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            rest.Add(item);
        Assert.Equal(["""{"n":1}"""], first);
        Assert.Equal(["""{"n":2}""", """{"n":3}"""], rest);
    }

    [Fact]
    public async Task ReadAsync_YieldsPendingRows()
    {
        await Post("""{"n":1}""");
        await Post("""{"n":2}""");
        await Post("""{"n":3}""");

        var items = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            items.Add(item);

        Assert.Equal(3, items.Count);
    }

    [Fact]
    public async Task ReadAsync_MarksRowsProcessed()
    {
        await Post("""{"x":1}""");

        await foreach (var _ in _ep.ReadAsync(TestContext.Current.CancellationToken)) { }

        var items = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            items.Add(item);

        Assert.Empty(items);
    }

    [Fact]
    public async Task ReadAsync_IgnoresAlreadyProcessed()
    {
        await Post("""{"a":1}""");
        await Post("""{"a":2}""");

        await foreach (var _ in _ep.ReadAsync(TestContext.Current.CancellationToken)) { }

        await Post("""{"a":3}""");

        var items = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            items.Add(item);

        Assert.Single(items);
    }

    [Fact]
    public async Task ReadAsync_RespectsBatchSize()
    {
        await using var ep = new SqliteEndPoint("batch-test",
            new SqliteSettings { ConnectionString = "Data Source=:memory:", AutoCreateTable = true, BatchSize = 2 },
            NullLogger<SqliteEndPoint>.Instance);

        for (var i = 0; i < 5; i++)
            await ep.PostAsync(Encoding.UTF8.GetBytes($$$"""{"i":{{{i}}}}"""), TestContext.Current.CancellationToken);

        var items = new List<string>();
        await foreach (var item in ep.ReadAsync(TestContext.Current.CancellationToken))
            items.Add(item);

        Assert.Equal(2, items.Count);
    }

    [Fact]
    public async Task ReadAsync_NoDuplicatesOnConsecutiveCalls()
    {
        await Post("""{"seq":1}""");
        await Post("""{"seq":2}""");

        var first = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            first.Add(item);

        var second = new List<string>();
        await foreach (var item in _ep.ReadAsync(TestContext.Current.CancellationToken))
            second.Add(item);

        Assert.Equal(2, first.Count);
        Assert.Empty(second);
    }

    [Fact]
    public async Task HealthCheck_ReturnsHealthy()
    {
        var result = (await _ep.HealthCheckAsync(TestContext.Current.CancellationToken));
        Assert.True(result.IsHealthy);
    }

    /// <summary>The second dispose returned at once, while the handler was still running.</summary>
    [Fact]
    public async Task Dispose_WhileDisposing_WaitsForTheHandler()
    {
        var ct = TestContext.Current.CancellationToken;
        var ep = new SqliteEndPoint("two-disposes",
            new SqliteSettings { ConnectionString = "Data Source=:memory:", AutoCreateTable = true, PollInterval = TimeSpan.Zero },
            NullLogger<SqliteEndPoint>.Instance);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await ep.StartListeningAsync(async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;
            return ProcessResult.Completed.Instance;
        }, ct);
        await ep.PostAsync("{}"u8.ToArray(), ct);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);

        var first = ep.DisposeAsync().AsTask();
        var second = ep.DisposeAsync().AsTask();
        await Task.WhenAny(first, second, Task.Delay(200, ct));
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);

        release.SetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(15), ct);
        Assert.False((await ep.HealthCheckAsync(ct)).IsHealthy);
    }

    /// <summary>
    /// Posts that overlap the dispose are stored, or throw <see cref="ObjectDisposedException"/>. They used the connection
    /// while it was being closed, opened a new one that nothing closed, or were stored and threw.
    /// </summary>
    [Fact]
    public async Task PostsWhileDisposing_AreStoredOrThrow()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = Path.Combine(Path.GetTempPath(), $"nb_dispose_{Guid.NewGuid():N}.db");
        SqliteEndPoint Create() => new("dispose-race", new SqliteSettings { ConnectionString = $"Data Source={file};Pooling=False", AutoCreateTable = true },
            NullLogger<SqliteEndPoint>.Instance);
        try
        {
            var stored = 0;
            for (var round = 0; round < 30; round++)
            {
                var ep = Create();
                using var together = new Barrier(5);
                var posts = Enumerable.Range(0, 4).Select(_ => Task.Factory.StartNew(async () =>
                {
                    together.SignalAndWait(ct);
                    return await Record.ExceptionAsync(() => ep.PostAsync("{}"u8.ToArray(), ct));
                }, ct, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap()).ToArray();
                together.SignalAndWait(ct);
                await ep.DisposeAsync();

                var failures = await Task.WhenAll(posts);
                Assert.All(failures.Where(static f => f is not null), static f => Assert.IsType<ObjectDisposedException>(f));
                stored += failures.Count(static f => f is null);
            }

            await using var after = Create();
            Assert.Equal(stored, (await after.GetCountsAsync(ct)).Pending);
        }
        finally
        {
            // Fails on Windows when a connection was left open.
            File.Delete(file);
        }
    }

    [Fact]
    public async Task DisposeWhoseStopFails_StillClosesTheConnection()
    {
        var logger = new CapturingLogger<SqliteEndPoint>();
        var ep = new SqliteEndPoint("failing-dispose",
            new SqliteSettings { ConnectionString = "Data Source=:memory:", AutoCreateTable = true, PollInterval = TimeSpan.Zero }, logger);

        await OverlappingStopContract.StopThatFails_StillWaitsForTheHandler(ep, static ep => ep.DisposeAsync().AsTask());

        Assert.Contains(logger.Entries, static e => e.Level == LogLevel.Error && e.Exception is not null);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => ep.PostAsync("late"u8.ToArray(), TestContext.Current.CancellationToken));
    }

    [Fact]
    public Task StartsAtOnce_OnlyOneSucceeds()
        => OverlappingStopContract.StartsAtOnce_OnlyOneSucceeds(static () => new SqliteEndPoint("start-test",
            new SqliteSettings { ConnectionString = "Data Source=:memory:", AutoCreateTable = true }, NullLogger<SqliteEndPoint>.Instance));

    [Fact]
    public async Task StartListeningAsync_DeliversMessages()
    {
        await using var ep = new SqliteEndPoint("listen-test",
            new SqliteSettings
            {
                ConnectionString = "Data Source=:memory:",
                AutoCreateTable  = true,
                PollInterval     = TimeSpan.Zero,
                MaxRetryCount    = 3
            },
            NullLogger<SqliteEndPoint>.Instance);

        await ep.PostAsync(Encoding.UTF8.GetBytes("""{"e":1}"""), TestContext.Current.CancellationToken);
        await ep.PostAsync(Encoding.UTF8.GetBytes("""{"e":2}"""), TestContext.Current.CancellationToken);

        var received = new List<string>();
        var tcs = new TaskCompletionSource();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await ep.StartListeningAsync(async (msg, _) =>
        {
            received.Add(System.Text.Encoding.UTF8.GetString(msg));
            if (received.Count >= 2) tcs.TrySetResult();
            await Task.CompletedTask;
            return ProcessResult.Completed.Instance;
        }, cts.Token);

        await tcs.Task;
        await ep.StopListeningAsync();

        Assert.Equal(2, received.Count);
    }

    [Fact]
    public async Task StartListeningAsync_RetriesFailedMessages_AndEventuallyCompletes()
    {
        await using var ep = new SqliteEndPoint("retry-test",
            new SqliteSettings
            {
                ConnectionString = "Data Source=:memory:",
                AutoCreateTable  = true,
                PollInterval     = TimeSpan.Zero,
                MaxRetryCount    = 3,
                LeaseTimeout     = TimeSpan.FromSeconds(1)
            },
            NullLogger<SqliteEndPoint>.Instance);

        await ep.PostAsync(Encoding.UTF8.GetBytes("""{"retry":true}"""), TestContext.Current.CancellationToken);

        var attempts = 0;
        var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await ep.StartListeningAsync((_, _) =>
        {
            attempts++;
            if (attempts < 2)
                throw new InvalidOperationException("Transient failure");

            completed.TrySetResult();
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, cts.Token);

        await completed.Task;
        await ep.StopListeningAsync();

        Assert.Equal(2, attempts);

        var items = new List<string>();
        await foreach (var item in ep.ReadAsync(TestContext.Current.CancellationToken))
            items.Add(item);

        Assert.Empty(items);
    }

    [Fact]
    public async Task StartListeningAsync_MarksMessageFailed_AfterMaxRetries()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"nymbroker-sqlite-{Guid.NewGuid():N}.db");
        SqliteEndPoint? ep = null;
        try
        {
            var connectionString = $"Data Source={dbPath}";
            ep = new SqliteEndPoint("failed-test",
                new SqliteSettings
                {
                    ConnectionString = connectionString,
                    AutoCreateTable  = true,
                    PollInterval     = TimeSpan.Zero,
                    MaxRetryCount    = 2,
                    LeaseTimeout     = TimeSpan.FromSeconds(1)
                },
                NullLogger<SqliteEndPoint>.Instance);

            await ep.PostAsync(Encoding.UTF8.GetBytes("""{"fail":true}"""), TestContext.Current.CancellationToken);

            var attempts = 0;
            var exhausted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await ep.StartListeningAsync((_, _) =>
            {
                attempts++;
                if (attempts >= 2) exhausted.TrySetResult();
                throw new InvalidOperationException("Permanent failure");
            }, cts.Token);

            await exhausted.Task;
            await ep.StopListeningAsync();

            await using var conn = new SqliteConnection(connectionString);
            await conn.OpenAsync(TestContext.Current.CancellationToken);

            var failedCount = await SqliteTestDb.ScalarAsync<int>(conn, "SELECT COUNT(1) FROM NymBrokerMessages WHERE Status = 3");
            var pendingCount = await SqliteTestDb.ScalarAsync<int>(conn, "SELECT COUNT(1) FROM NymBrokerMessages WHERE Status = 0");
            var inProgressCount = await SqliteTestDb.ScalarAsync<int>(conn, "SELECT COUNT(1) FROM NymBrokerMessages WHERE Status = 1");

            Assert.Equal(2, attempts);
            Assert.Equal(1, failedCount);
            Assert.Equal(0, pendingCount);
            Assert.Equal(0, inProgressCount);
        }
        finally
        {
            if (ep is not null)
                await ep.DisposeAsync();

            if (File.Exists(dbPath))
            {
                try
                {
                    File.Delete(dbPath);
                }
                catch (IOException)
                {
                }
                catch (UnauthorizedAccessException)
                {
                }
            }
        }
    }

    // --- Native rewrite (#60) ---

    private static SqliteEndPoint FileEndPoint(string connectionString, int batchSize = 10, TimeSpan? pollInterval = null,
        int maxRetryCount = 5) => new("file-test", new SqliteSettings
    {
        ConnectionString = connectionString,
        AutoCreateTable  = true,
        BatchSize        = batchSize,
        PollInterval     = pollInterval ?? TimeSpan.FromMilliseconds(10),
        MaxRetryCount    = maxRetryCount
    }, NullLogger<SqliteEndPoint>.Instance);

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(10));
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition was not met in time.");
            await Task.Delay(20, TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public async Task BinaryPayload_NotValidUtf8_RoundTripsUnchanged()
    {
        await using var ep = new SqliteEndPoint("binary", new SqliteSettings
        {
            ConnectionString = "Data Source=:memory:", PollInterval = TimeSpan.FromMilliseconds(10)
        }, NullLogger<SqliteEndPoint>.Instance);
        var payload = new byte[] { 0xFF, 0xFE, 0x00, 0x80 };
        var received = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);

        await ep.PostAsync(payload, TestContext.Current.CancellationToken);
        await ep.StartListeningAsync((raw, _) => { received.TrySetResult(raw); return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance); },
            TestContext.Current.CancellationToken);

        Assert.Equal(payload, await received.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task ExistingV1Table_IsMigrated_AndPendingRowsAreProcessed()
    {
        using var db = new SqliteTestDb.TempFile();
        await using (var conn = await SqliteTestDb.OpenAsync(db.ConnectionString))
        {
            // The schema created by versions before #60.
            await SqliteTestDb.ExecuteAsync(conn, """
                CREATE TABLE NymBrokerMessages (
                    QueueId INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, MessageId TEXT NOT NULL UNIQUE,
                    Status INTEGER NOT NULL DEFAULT 0 CHECK (Status IN (0, 1, 2, 3)), CreatedAtUtc INTEGER NOT NULL DEFAULT (unixepoch()),
                    LockedUntilUtc INTEGER NULL, CompletedAtUtc INTEGER NULL, FailedAtUtc INTEGER NULL,
                    AttemptCount INTEGER NOT NULL DEFAULT 0, LastError TEXT NULL, Payload TEXT NOT NULL);
                CREATE INDEX IX_NymBrokerMessages_Status_CreatedAt ON NymBrokerMessages(Status, CreatedAtUtc, QueueId);
                CREATE INDEX IX_NymBrokerMessages_LockedUntil ON NymBrokerMessages(Status, LockedUntilUtc);
                INSERT INTO NymBrokerMessages (MessageId, Status, Payload) VALUES ('a', 0, '{"n":1}'), ('b', 0, '{"n":2}'), ('c', 2, '{"n":3}');
                """);
        }

        await using var ep = FileEndPoint(db.ConnectionString);
        var received = new System.Collections.Concurrent.ConcurrentQueue<string>();
        await ep.StartListeningAsync((raw, _) => { received.Enqueue(Encoding.UTF8.GetString(raw)); return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance); },
            TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => Task.FromResult(received.Count >= 2));
        await ep.StopListeningAsync();

        Assert.Equal(["""{"n":1}""", """{"n":2}"""], received.ToArray());
        Assert.Equal(2, await SqliteTestDb.ScalarAsync<int>(db.ConnectionString, "PRAGMA user_version"));
        Assert.Equal("BLOB", await SqliteTestDb.ScalarAsync<string>(db.ConnectionString,
            "SELECT type FROM pragma_table_info('NymBrokerMessages') WHERE name = 'Payload'"));
        Assert.Equal(3, await SqliteTestDb.ScalarAsync<int>(db.ConnectionString, "SELECT COUNT(1) FROM NymBrokerMessages WHERE Status = 2"));
    }

    [Fact]
    public async Task ConcurrentEndpoints_MigrateV1Table_AndPreserveRows()
    {
        using var db = new SqliteTestDb.TempFile();
        await SqliteTestDb.ExecuteAsync(db.ConnectionString, """
            CREATE TABLE NymBrokerMessages (
                QueueId INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, MessageId TEXT NOT NULL UNIQUE,
                Status INTEGER NOT NULL DEFAULT 0 CHECK (Status IN (0, 1, 2, 3)), CreatedAtUtc INTEGER NOT NULL DEFAULT (unixepoch()),
                LockedUntilUtc INTEGER NULL, CompletedAtUtc INTEGER NULL, FailedAtUtc INTEGER NULL,
                AttemptCount INTEGER NOT NULL DEFAULT 0, LastError TEXT NULL, Payload TEXT NOT NULL);
            INSERT INTO NymBrokerMessages (MessageId, Status, Payload) VALUES ('a', 0, 'old');
            """);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = Enumerable.Range(0, 12).Select(async i =>
        {
            await gate.Task;
            await Task.Run(async () =>
            {
                await using var endpoint = FileEndPoint(db.ConnectionString);
                await endpoint.PostAsync(Encoding.UTF8.GetBytes($"new-{i}"), TestContext.Current.CancellationToken);
            });
        }).ToArray();
        gate.SetResult();
        await Task.WhenAll(tasks);

        Assert.Equal(13, await SqliteTestDb.ScalarAsync<int>(db.ConnectionString, "SELECT COUNT(*) FROM NymBrokerMessages"));
        Assert.Equal(1, await SqliteTestDb.ScalarAsync<int>(db.ConnectionString, "SELECT COUNT(*) FROM NymBrokerMessages WHERE Payload = CAST('old' AS BLOB)"));
        Assert.Equal("BLOB", await SqliteTestDb.ScalarAsync<string>(db.ConnectionString,
            "SELECT type FROM pragma_table_info('NymBrokerMessages') WHERE name = 'Payload'"));
        Assert.Equal(1, await SqliteTestDb.ScalarAsync<int>(db.ConnectionString,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name GLOB 'NymBrokerMessages_v1_*'"));
    }

    [Fact]
    public async Task BatchFinalize_MixedOutcomes_AreWrittenTogether()
    {
        using var db = new SqliteTestDb.TempFile();
        await using var ep = FileEndPoint(db.ConnectionString, batchSize: 3);
        await ep.PostBatchAsync(["completed"u8.ToArray(), "retry"u8.ToArray(), "deadletter"u8.ToArray()], TestContext.Current.CancellationToken);
        using var listening = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var calls = 0;

        await ep.StartListeningAsync((raw, _) =>
        {
            // Stop after the first batch so its outcomes are written on shutdown, before anything is claimed again.
            if (Interlocked.Increment(ref calls) == 3) listening.Cancel();
            return Task.FromResult<ProcessResult>(Encoding.UTF8.GetString(raw) switch
            {
                "completed" => ProcessResult.Completed.Instance,
                "retry" => new ProcessResult.Retry(Description: "later"),
                _ => new ProcessResult.DeadLetter(DeadLetterReasons.Expired, "too old")
            });
        }, listening.Token);
        await WaitUntilAsync(() => Task.FromResult(Volatile.Read(ref calls) >= 3));
        await ep.StopListeningAsync();

        var rows = await SqliteTestDb.QueryAsync(db.ConnectionString, "SELECT Status, LastError FROM NymBrokerMessages ORDER BY QueueId");
        Assert.Equal([2L, 0L, 3L], rows.Select(r => (long)r[0]!));
        Assert.Equal([null, "later", "Expired: too old"], rows.Select(r => (string?)r[1]));
    }

    [Fact]
    public async Task StaleAttempt_DoesNotOverwriteReclaimedRow()
    {
        using var db = new SqliteTestDb.TempFile();
        await using var ep = FileEndPoint(db.ConnectionString);
        await ep.PostAsync("x"u8.ToArray(), TestContext.Current.CancellationToken);

        await foreach (var _ in ep.ReadAsync(TestContext.Current.CancellationToken))
        {
            // Claimed with attempt 1. Simulate another poller re-claiming it after our lease expired (attempt 2).
            await SqliteTestDb.ExecuteAsync(db.ConnectionString, "UPDATE NymBrokerMessages SET AttemptCount = 2");
        }   // moving past the item completes it — with the stale attempt 1

        var row = Assert.Single(await SqliteTestDb.QueryAsync(db.ConnectionString, "SELECT Status, AttemptCount FROM NymBrokerMessages"));
        Assert.Equal(1L, row[0]);   // still InProgress for the other poller
        Assert.Equal(2L, row[1]);
    }

    [Fact]
    public async Task Backlog_DrainsBackToBack_WithoutWaitingPollInterval()
    {
        await using var ep = new SqliteEndPoint("drain", new SqliteSettings
        {
            ConnectionString = "Data Source=:memory:", BatchSize = 10, PollInterval = TimeSpan.FromSeconds(1)
        }, NullLogger<SqliteEndPoint>.Instance);
        await ep.PostBatchAsync(Enumerable.Range(0, 50).Select(i => Encoding.UTF8.GetBytes($"m{i}")).ToList(), TestContext.Current.CancellationToken);
        var handled = 0;
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sw = System.Diagnostics.Stopwatch.StartNew();

        await ep.StartListeningAsync((_, _) =>
        {
            if (Interlocked.Increment(ref handled) == 50) all.TrySetResult();
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);
        await all.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        sw.Stop();

        // Five full batches; waiting PollInterval between them would take at least 4 s.
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"Took {sw.Elapsed}.");
    }

    [Fact]
    public async Task FileDatabase_UsesWal_AndTwoEndpointsProcessEachMessageOnce()
    {
        using var db = new SqliteTestDb.TempFile();
        await using var ep1 = FileEndPoint(db.ConnectionString);
        await using var ep2 = FileEndPoint(db.ConnectionString);
        await ep1.PostBatchAsync(Enumerable.Range(0, 100).Select(i => Encoding.UTF8.GetBytes($"m{i}")).ToList(), TestContext.Current.CancellationToken);
        var counts = new System.Collections.Concurrent.ConcurrentDictionary<string, int>();

        Task<ProcessResult> Handle(byte[] raw, CancellationToken _)
        {
            counts.AddOrUpdate(Encoding.UTF8.GetString(raw), 1, (_, n) => n + 1);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }
        await ep1.StartListeningAsync(Handle, TestContext.Current.CancellationToken);
        await ep2.StartListeningAsync(Handle, TestContext.Current.CancellationToken);
        await WaitUntilAsync(async () => await SqliteTestDb.ScalarAsync<int>(db.ConnectionString,
            "SELECT COUNT(1) FROM NymBrokerMessages WHERE Status = 2") == 100);
        await ep1.StopListeningAsync();
        await ep2.StopListeningAsync();

        Assert.Equal(100, counts.Count);
        Assert.All(counts.Values, n => Assert.Equal(1, n));
        Assert.Equal("wal", await SqliteTestDb.ScalarAsync<string>(db.ConnectionString, "PRAGMA journal_mode"));
    }

    [Fact]
    public void InvalidTableName_Throws()
    {
        Assert.Throws<ArgumentException>(() => new SqliteEndPoint("bad",
            new SqliteSettings { ConnectionString = "Data Source=:memory:", TableName = "x; DROP TABLE y" },
            NullLogger<SqliteEndPoint>.Instance));
    }

    [Fact]
    public async Task Claim_UsesThePartialActiveIndex()
    {
        await using var conn = await SqliteTestDb.OpenAsync("Data Source=:memory:");
        await SqliteTestDb.ExecuteAsync(conn, SqliteQueueSql.CreateTable("Q"));
        await using var command = conn.CreateCommand();
        command.CommandText = "EXPLAIN QUERY PLAN " + SqliteQueueSql.Claim("Q");
        command.Parameters.AddWithValue("$leaseSeconds", 60);
        command.Parameters.AddWithValue("$batchSize", 10);
        var plan = new List<string>();
        await using (var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken))
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
                plan.Add(reader.GetString(3));

        Assert.Contains(plan, line => line.Contains("IX_Q_Active"));
    }

    private async Task<int[]> PendingAttempts()
        => [.. (await _ep.GetMessagesAsync(QueueInspectionState.Pending, ct: TestContext.Current.CancellationToken)).Messages.Select(m => m.Attempts)];

    private Task Post(string payload) =>
        _ep.PostAsync(Encoding.UTF8.GetBytes(payload));
}
