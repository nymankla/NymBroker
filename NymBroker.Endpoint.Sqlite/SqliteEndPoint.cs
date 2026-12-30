using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Shared;

namespace NymBroker.Endpoint.Sqlite;

/// <summary>
/// Queue table in SQLite. One connection, serialized by <see cref="_dbLock"/> (a <see cref="SqliteConnection"/> is not
/// safe for concurrent use), with every statement prepared once. The listener claims a batch with one
/// <c>UPDATE … RETURNING</c>, and writes the batch's outcomes in the same transaction as the next claim. The loop itself
/// is the shared <see cref="LeasedQueueListener"/>.
/// </summary>
public sealed partial class SqliteEndPoint : IEndPointEventDriven, IDeferredEndPoint, IQueueInspector, IQueueReplayer, IQueueFailedRemover, IAsyncDisposable
{
    private const string ReadAsyncLeaseReturnedMessage = "Message lease returned by ReadAsync without acknowledgement.";

    private readonly SqliteSettings _settings;
    private readonly SqliteQueueSchema _schema;
    // Serializes all DB operations — ensures single-connection SQLite is never accessed concurrently.
    // Never disposed: a post that waited for the dispose still releases it.
    private readonly SemaphoreSlim _dbLock = new(1, 1);
    private SqliteConnection? _connection;
    private SqlitePreparedCommands? _commands;
    private readonly QueueTableListener _listener;
    private readonly Lock _disposeLock = new();
    private bool _disposed;   // guarded by _disposeLock: no more starts
    private bool _closed;     // guarded by _dbLock: no more connections

    public EndpointMode Mode { get; }

    public SqliteEndPoint(string name, SqliteSettings settings, ILogger<SqliteEndPoint> logger, EndpointMode mode = EndpointMode.ReadWrite)
    {
        QueueConnectionString.Require("SQLite", name, settings.ConnectionString);
        SqliteQueueSql.ValidateTableName(settings.TableName);
        Mode = mode;
        _settings = settings;
        _schema = new SqliteQueueSchema(settings, logger);
        _listener = new QueueTableListener(name, settings, logger, new QueueTableOperations(
            async (outcomes, ct) => await FinalizeAndClaimAsync(outcomes, claim: true, ct),
            (outcomes, ct) => FinalizeAndClaimAsync(outcomes, claim: false, ct),
            PromoteDueAsync, DeleteFinishedAsync, StorePayloadAsync));
    }

    // ── IEndPointEventDriven ────────────────────────────────────────────────

    /// <summary>Dead-letters by marking the row <c>Failed</c> immediately, with the reason in <c>LastError</c>.</summary>
    public bool UsesNativeDeadLetter => _settings.UseNativeDeadLetter;

    public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        lock (_disposeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _listener.Start(handler, ct);
        }
        return Task.CompletedTask;
    }

    /// <summary>Stops polling and waits for the loop to finish, so no handler runs after this returns.</summary>
    public Task StopListeningAsync() => _listener.StopListeningAsync();

    /// <summary>
    /// Claims one batch and yields its payloads (UTF-8 decoded). An item is completed when the caller moves past it.
    /// If the enumeration stops early (the caller stops or <paramref name="ct"/> is cancelled), the item it stopped on
    /// and every item not yet yielded go back to Pending in one write (#198). Those not yielded go back without an error, so their attempt isn't counted (#298).
    /// It also stops when half of <see cref="SqliteSettings.LeaseTimeout"/> has passed since the claim (#307), as the
    /// listener does: another poller may claim the rest once the lease expires. Call it again for the next batch.
    /// </summary>
    public async IAsyncEnumerable<string> ReadAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        await PromoteDueAsync(ct);
        var claimSent = Stopwatch.GetTimestamp();
        var messages = await FinalizeAndClaimAsync([], claim: true, ct);
        var (yielded, completed) = (0, 0);
        try
        {
            // The first item is always yielded, or a slow claim could keep the queue from ever moving.
            for (; completed < messages.Count && !ct.IsCancellationRequested && (completed == 0 || HasLeaseLeft(claimSent)); completed++)
            {
                yield return Encoding.UTF8.GetString(messages[yielded++].Payload);
                await FinalizeAndClaimAsync([new QueueMessageOutcome.Completed(messages[completed])], claim: false, CancellationToken.None);
            }
        }
        finally
        {
            if (completed < messages.Count)
                await FinalizeAndClaimAsync(ReturnedToPending(messages, completed, yielded), claim: false, CancellationToken.None);
        }
    }

    /// <summary>Less than half of the lease has passed: the other half is for the item that is yielded next.</summary>
    private bool HasLeaseLeft(long claimSent)
        => Stopwatch.GetElapsedTime(claimSent) < TimeSpan.FromSeconds(LeasedQueueListener.GetLeaseTimeoutSeconds(_settings)) / 2;

    private static QueueMessageOutcome[] ReturnedToPending(List<QueueMessage> messages, int completed, int yielded)
        => [.. messages.Skip(completed).Select(QueueMessageOutcome (m, i) => completed + i < yielded ? new QueueMessageOutcome.RetryLater(m, ReadAsyncLeaseReturnedMessage) : new QueueMessageOutcome.GivenBack(m))];

    // ── IEndPoint ───────────────────────────────────────────────────────────

    /// <summary>All messages in one transaction (atomic, order preserved).</summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        await _dbLock.WaitAsync(ct);
        try
        {
            var (conn, commands) = await EnsureConnectionAsync(ct);
            await using var tx = BeginImmediate(conn);
            commands.Insert.Command.Transaction = tx;
            try
            {
                foreach (var message in messages)
                    await ExecuteInsertAsync(commands, message, ct);
                await tx.CommitAsync(ct);
            }
            finally
            {
                commands.Insert.Command.Transaction = null;
            }
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task PostAsync(byte[] message, CancellationToken ct = default)
    {
        await _dbLock.WaitAsync(ct);
        try
        {
            var (_, commands) = await EnsureConnectionAsync(ct);
            await ExecuteInsertAsync(commands, message, ct);
        }
        finally
        {
            _dbLock.Release();
        }
    }

    /// <summary>Stored in <c>&lt;table&gt;_deferred</c>; a listener moves the message to the queue when it is due.</summary>
    public async Task PostDeferredAsync(byte[] message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        // Whole milliseconds, rounded up: a message must not be early.
        var deliverAtMs = (long)Math.Ceiling((deliverAt - DateTimeOffset.UnixEpoch).TotalMilliseconds);

        await _dbLock.WaitAsync(ct);
        try
        {
            var (_, commands) = await EnsureConnectionAsync(ct);
            commands.InsertDeferred.DeliverAt.Value = deliverAtMs;
            commands.InsertDeferred.MessageId.Value = Guid.NewGuid().ToByteArray();
            commands.InsertDeferred.Payload.Value = message;
            await commands.InsertDeferred.Command.ExecuteNonQueryAsync(ct);
        }
        finally
        {
            _dbLock.Release();
        }
    }

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken cancellationToken = default)
        => _listener.CheckHealthAsync("SQLite", async ct =>
        {
            if (_connection?.State == System.Data.ConnectionState.Open)
                return;

            await using var probe = new SqliteConnection(_settings.ConnectionString);
            await probe.OpenAsync(ct);
            await using var command = probe.CreateCommand();
            command.CommandText = "SELECT 1";
            await command.ExecuteScalarAsync(ct);
        }, cancellationToken);

    // ── IAsyncDisposable ────────────────────────────────────────────────────

    public async ValueTask DisposeAsync()
    {
        lock (_disposeLock)
        {
            if (_disposed) return;
            _disposed = true;
        }

        try
        {
            await StopListeningAsync();
        }
        finally
        {
            await CloseConnectionAsync();
        }
    }

    // After the stop: a handler that it waits for may still post.
    private async Task CloseConnectionAsync()
    {
        await _dbLock.WaitAsync();
        try
        {
            _closed = true;
            _commands?.Dispose();
            _commands = null;
            if (_connection is not null)
            {
                await _connection.DisposeAsync();
                _connection = null;
            }
        }
        finally
        {
            _dbLock.Release();
        }
    }

    // ── Data access ─────────────────────────────────────────────────────────

    /// <summary>
    /// Writes <paramref name="outcomes"/> and (when <paramref name="claim"/>) claims the next batch, in one
    /// <c>BEGIN IMMEDIATE</c> transaction: one commit per batch instead of one per message.
    /// </summary>
    private async Task<List<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, bool claim, CancellationToken ct)
    {
        if (outcomes.Count == 0 && !claim) return [];

        await _dbLock.WaitAsync(ct);
        try
        {
            var (conn, commands) = await EnsureConnectionAsync(ct);
            await using var tx = BeginImmediate(conn);
            commands.SetTransaction(tx);
            try
            {
                foreach (var outcome in outcomes)
                    await ExecuteFinalizeAsync(commands, outcome, ct);

                var claimed = claim ? await ExecuteClaimAsync(commands, ct) : [];
                await tx.CommitAsync(ct);
                return claimed;
            }
            finally
            {
                commands.SetTransaction(null);
            }
        }
        finally
        {
            _dbLock.Release();
        }
    }

    private async Task StorePayloadAsync(QueueMessage message, CancellationToken ct)
    {
        await _dbLock.WaitAsync(ct);
        try
        {
            var (conn, _) = await EnsureConnectionAsync(ct);
            await QueueTableListener.StorePayloadAsync(conn, SqliteQueueSql.StorePayload(_settings.TableName), message, ct);
        }
        finally
        {
            _dbLock.Release();
        }
    }

    /// <summary>Moves up to one batch of due deferred messages to the queue. See <see cref="SqliteQueueSql.CopyDue"/>.</summary>
    private async Task<int> PromoteDueAsync(CancellationToken ct)
    {
        await _dbLock.WaitAsync(ct);
        try
        {
            var (conn, commands) = await EnsureConnectionAsync(ct);
            await using var tx = BeginImmediate(conn);
            commands.CopyDue.Command.Transaction = commands.DeleteDue.Command.Transaction = tx;
            try
            {
                commands.CopyDue.Now.Value = commands.DeleteDue.Now.Value = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                commands.CopyDue.BatchSize.Value = commands.DeleteDue.BatchSize.Value = _settings.BatchSize;
                var moved = await commands.CopyDue.Command.ExecuteNonQueryAsync(ct);
                if (moved > 0)
                    await commands.DeleteDue.Command.ExecuteNonQueryAsync(ct);
                await tx.CommitAsync(ct);
                return moved;
            }
            finally
            {
                commands.CopyDue.Command.Transaction = commands.DeleteDue.Command.Transaction = null;
            }
        }
        finally
        {
            _dbLock.Release();
        }
    }

    /// <summary>One autocommit batch of old finished rows. The lock is released between batches, so messages keep moving.</summary>
    private async Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
    {
        await _dbLock.WaitAsync(ct);
        try
        {
            var (_, commands) = await EnsureConnectionAsync(ct);
            var (command, olderThan, batchSize) = status == QueueMessageStatus.Completed
                ? commands.DeleteCompleted
                : commands.DeleteFailed;
            olderThan.Value = olderThanSeconds;
            batchSize.Value = _settings.CleanupBatchSize;
            return await command.ExecuteNonQueryAsync(ct);
        }
        finally
        {
            _dbLock.Release();
        }
    }

    private static async Task ExecuteInsertAsync(SqlitePreparedCommands commands, byte[] message, CancellationToken ct)
    {
        commands.Insert.MessageId.Value = Guid.NewGuid().ToByteArray();
        commands.Insert.Payload.Value = message;
        await commands.Insert.Command.ExecuteNonQueryAsync(ct);
    }

    private async Task<List<QueueMessage>> ExecuteClaimAsync(SqlitePreparedCommands commands, CancellationToken ct)
    {
        commands.Claim.LeaseSeconds.Value = LeasedQueueListener.GetLeaseTimeoutSeconds(_settings);
        commands.Claim.BatchSize.Value = _settings.BatchSize;

        var claimed = new List<QueueMessage>(_settings.BatchSize);
        await using (var reader = await commands.Claim.Command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                claimed.Add(new QueueMessage(
                    QueueId: reader.GetInt64(0),
                    AttemptCount: reader.GetInt32(3),
                    Payload: reader.GetFieldValue<byte[]>(2),
                    MessageId: MessageIdText(reader.GetFieldValue<byte[]>(1))));
        }

        // RETURNING doesn't guarantee order; handle in queue order.
        claimed.Sort(static (a, b) => a.QueueId.CompareTo(b.QueueId));
        return claimed;
    }

    private static async Task ExecuteFinalizeAsync(SqlitePreparedCommands commands, QueueMessageOutcome outcome, CancellationToken ct)
    {
        var (command, id, attempt, error) = outcome switch
        {
            QueueMessageOutcome.Completed => commands.MarkCompleted,
            QueueMessageOutcome.Failed => commands.MarkFailed,
            QueueMessageOutcome.RetryLater or QueueMessageOutcome.GivenBack => commands.MarkPending
        };

        id.Value = outcome.Message.QueueId;
        attempt.Value = outcome.Message.AttemptCount;
        error?.Value = (object?)outcome.Error ?? DBNull.Value;
        await command.ExecuteNonQueryAsync(ct);
    }

    private static SqliteTransaction BeginImmediate(SqliteConnection conn)
        => conn.BeginTransaction(deferred: false);   // BEGIN IMMEDIATE: take the write lock up front

    // Must be called while holding _dbLock.
    private async Task<(SqliteConnection Connection, SqlitePreparedCommands Commands)> EnsureConnectionAsync(CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_closed, this);
        if (_connection is not null && _commands is not null) return (_connection, _commands);

        var conn = await _schema.OpenAsync(new SqliteConnection(_settings.ConnectionString), ct);
        try
        {
            _commands = SqlitePreparedCommands.Create(conn, _settings.TableName);
            _connection = conn;
            return (_connection, _commands);
        }
        catch
        {
            await conn.DisposeAsync();
            throw;
        }
    }

    /// <summary>16 bytes → the GUID; anything else (rows migrated from a TEXT id) → UTF-8 text. Only logged.</summary>
    private static string MessageIdText(byte[] messageId)
        => messageId.Length == 16 ? new Guid(messageId).ToString() : Encoding.UTF8.GetString(messageId);
}
