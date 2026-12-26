using System.Text.Json;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Shared;

namespace NymBroker.Endpoint.MySql;

/// <summary>
/// MySQL 8.0+ / MariaDB 10.6+ queue endpoint. Same lifecycle as the PostgreSQL and SQL Server endpoints: rows are
/// claimed with a lease (<c>FOR UPDATE SKIP LOCKED</c>, so several instances can poll one table), dispatched, then
/// marked Completed, returned to Pending, or marked Failed after <see cref="MySqlSettings.MaxRetryCount"/>. The loop
/// itself is the shared <see cref="LeasedQueueListener"/>.
/// <para>
/// MySQL has no <c>UPDATE … RETURNING</c>, so a claim is two round trips in one transaction: finalize the previous
/// batch + lock the next ids, then claim + read + commit. Polls on a timer when idle.
/// </para>
/// </summary>
public sealed partial class MySqlEndPoint : IEndPointEventDriven, IDeferredEndPoint, IAsyncDisposable, IQueueInspector, IQueueReplayer, IQueueFailedRemover
{
    private readonly MySqlSettings _settings;
    private readonly ILogger<MySqlEndPoint> _logger;
    private readonly AsyncOnce _schema = new();
    private readonly string _name;
    private readonly string _table;
    private readonly QueueTableListener _listener;
    private readonly string _insertSql;
    private readonly string _insertDeferredSql;
    private readonly string _finalizeAndLockSql;
    private readonly string _lockDueSql;
    private readonly string _finalizeSql;
    private readonly string _deleteCompletedSql;
    private readonly string _deleteFailedSql;

    public EndpointMode Mode { get; }

    public MySqlEndPoint(string name, MySqlSettings settings, ILogger<MySqlEndPoint> logger, EndpointMode mode = EndpointMode.ReadWrite)
    {
        QueueConnectionString.Require("MySQL", name, settings.ConnectionString);
        _name = name;
        Mode = mode;
        _settings = settings;
        _logger = logger;
        _table = MySqlQueueSql.QuoteTableName(settings.TableName);
        _insertSql = MySqlQueueSql.InsertMessage(_table);
        _insertDeferredSql = MySqlQueueSql.InsertDeferred(_table);
        _finalizeAndLockSql = MySqlQueueSql.FinalizeAndLock(_table);
        _lockDueSql = MySqlQueueSql.LockDue(_table);
        _finalizeSql = MySqlQueueSql.Finalize(_table);
        _deleteCompletedSql = MySqlQueueSql.DeleteCompleted(_table);
        _deleteFailedSql = MySqlQueueSql.DeleteFailed(_table);
        _listener = new QueueTableListener(name, settings, logger,
            new QueueTableOperations(FinalizeAndClaimAsync, FinalizeAsync, PromoteDueAsync, DeleteFinishedAsync, StorePayloadAsync));
    }

    /// <summary>Dead-letters by marking the row <c>Failed</c> immediately, with the reason in <c>last_error</c>.</summary>
    public bool UsesNativeDeadLetter => _settings.UseNativeDeadLetter;

    public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        _listener.Start(handler, ct);
        return Task.CompletedTask;
    }

    /// <summary>Stops polling and waits for the loop to finish, so no handler runs after this returns.</summary>
    public Task StopListeningAsync() => _listener.StopListeningAsync();

    public async Task PostAsync(byte[] message, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = new MySqlCommand(_insertSql, conn);
        cmd.Parameters.AddWithValue("@messageId", Guid.NewGuid().ToByteArray());
        cmd.Parameters.AddWithValue("@payload", message);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Multi-row INSERTs of at most <see cref="MySqlQueueSql.MaxPayloadBytesPerInsert"/> payload bytes and
    /// <see cref="MySqlQueueSql.MaxRowsPerInsert"/> rows each (#206): the driver writes the values into the statement, and
    /// the server rejects a statement over <c>max_allowed_packet</c>. One chunk is one autocommit statement; several run in
    /// one transaction. Atomic, order preserved.
    /// </summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        var chunks = MySqlQueueSql.InsertChunks(messages);
        await using var conn = await OpenConnectionAsync(ct);
        if (chunks.Count == 1)
        {
            await InsertChunkAsync(conn, null, new BatchChunk(messages, chunks[0]), ct);
            return;
        }

        await using var transaction = await conn.BeginTransactionAsync(ct);
        foreach (var chunk in chunks)
            await InsertChunkAsync(conn, transaction, new BatchChunk(messages, chunk), ct);
        await transaction.CommitAsync(ct);
    }

    private readonly record struct BatchChunk(IReadOnlyList<byte[]> Messages, Range Rows);

    private async Task InsertChunkAsync(MySqlConnection conn, MySqlTransaction? transaction, BatchChunk chunk, CancellationToken ct)
    {
        var (start, count) = chunk.Rows.GetOffsetAndLength(chunk.Messages.Count);
        await using var cmd = new MySqlCommand(MySqlQueueSql.InsertMessages(_table, count), conn, transaction);
        for (var i = 0; i < count; i++)
        {
            cmd.Parameters.AddWithValue($"@m{i}", Guid.NewGuid().ToByteArray());
            cmd.Parameters.AddWithValue($"@p{i}", chunk.Messages[start + i]);
        }
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Stored in <c>&lt;table&gt;_deferred</c>; a listener moves the message to the queue when it is due.</summary>
    public async Task PostDeferredAsync(byte[] message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = new MySqlCommand(_insertDeferredSql, conn);
        cmd.Parameters.AddWithValue("@deliverAt", deliverAt.UtcDateTime);
        cmd.Parameters.AddWithValue("@messageId", Guid.NewGuid().ToByteArray());
        cmd.Parameters.AddWithValue("@payload", message);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken cancellationToken = default)
        => _listener.SelectOneAsync("MySQL", async ct => await OpenConnectionAsync(ct), cancellationToken);

    public async ValueTask DisposeAsync() => await StopListeningAsync();

    private async Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        try
        {
            var ids = await FinalizeAndLockAsync(conn, outcomes, ct);
            if (ids.Count == 0)
            {
                await using var commit = new MySqlCommand("COMMIT;", conn);
                await commit.ExecuteNonQueryAsync(ct);
                return [];
            }
            return await ClaimLockedAsync(conn, ids, ct);
        }
        catch
        {
            // The connection goes back to the pool: don't leave the transaction (and its row locks) open until reuse.
            await RollbackQuietlyAsync(conn);
            throw;
        }
    }

    /// <summary>Starts the transaction: writes the outcomes and locks the next batch's rows, returning their ids.</summary>
    private async Task<List<long>> FinalizeAndLockAsync(MySqlConnection conn, IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        var ids = new List<long>();
        await using var lockCmd = new MySqlCommand(_finalizeAndLockSql, conn);
        AddItemsParameter(lockCmd, outcomes);
        lockCmd.Parameters.AddWithValue("@batchSize", _settings.BatchSize);
        await using var reader = await lockCmd.ExecuteReaderAsync(ct);
        do
        {
            while (await reader.ReadAsync(ct))
                ids.Add(reader.GetInt64(0));
        } while (await reader.NextResultAsync(ct));
        return ids;
    }

    /// <summary>Claims the locked rows and commits the transaction, returning the claimed messages.</summary>
    private async Task<List<QueueMessage>> ClaimLockedAsync(MySqlConnection conn, List<long> ids, CancellationToken ct)
    {
        var claimed = new List<QueueMessage>(ids.Count);
        await using var claimCmd = new MySqlCommand(MySqlQueueSql.Claim(_table, ids), conn);
        claimCmd.Parameters.AddWithValue("@leaseTimeout", LeasedQueueListener.GetLeaseTimeoutSeconds(_settings));
        await using var reader = await claimCmd.ExecuteReaderAsync(ct);
        do
        {
            while (await reader.ReadAsync(ct))
            {
                claimed.Add(new QueueMessage(
                    QueueId: reader.GetInt64(0),
                    AttemptCount: reader.GetInt32(3),
                    Payload: reader.GetFieldValue<byte[]>(2),
                    MessageId: new Guid(reader.GetFieldValue<byte[]>(1))));
            }
        } while (await reader.NextResultAsync(ct));   // drain, so a COMMIT error surfaces here
        return claimed;
    }

    private async Task<int> PromoteDueAsync(CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        try
        {
            var ids = new List<long>();
            await using (var lockCmd = new MySqlCommand(_lockDueSql, conn))
            {
                lockCmd.Parameters.AddWithValue("@batchSize", _settings.BatchSize);
                await using var reader = await lockCmd.ExecuteReaderAsync(ct);
                do
                {
                    while (await reader.ReadAsync(ct))
                        ids.Add(reader.GetInt64(0));
                } while (await reader.NextResultAsync(ct));
            }

            await using var finish = new MySqlCommand(ids.Count == 0 ? "COMMIT;" : MySqlQueueSql.PromoteDue(_table, ids), conn);
            await finish.ExecuteNonQueryAsync(ct);
            return ids.Count;
        }
        catch
        {
            await RollbackQuietlyAsync(conn);
            throw;
        }
    }

    private async Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = new MySqlCommand(status == QueueMessageStatus.Completed
            ? _deleteCompletedSql
            : _deleteFailedSql, conn);
        cmd.Parameters.AddWithValue("@olderThanSeconds", olderThanSeconds);
        cmd.Parameters.AddWithValue("@batchSize", _settings.CleanupBatchSize);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task StorePayloadAsync(QueueMessage message, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await QueueTableListener.StorePayloadAsync(conn, MySqlQueueSql.StorePayload(_table), message, ct);
    }

    private async Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = new MySqlCommand(_finalizeSql, conn);
        AddItemsParameter(cmd, outcomes);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static void AddItemsParameter(MySqlCommand cmd, IReadOnlyList<QueueMessageOutcome> outcomes)
    {
        var items = outcomes.Count == 0
            ? (object)DBNull.Value
            : JsonSerializer.Serialize(
                [.. outcomes.Select(static o => new FinalizeItem(o.Message.QueueId, o.Message.AttemptCount, (int)o.Status, o.Error))],
                MySqlFinalizeJsonContext.Default.FinalizeItemArray);
        cmd.Parameters.AddWithValue("@items", items);
    }

    private async Task RollbackQuietlyAsync(MySqlConnection conn)
    {
        try
        {
            await using var rollback = new MySqlCommand("ROLLBACK;", conn);
            await rollback.ExecuteNonQueryAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            // The original exception is rethrown and logged by the listener; this only explains the follow-up.
            _logger.LogWarning(ex, "Could not roll back the claim transaction on endpoint '{Name}'; the server releases it when the connection closes", _name);
        }
    }

    private async Task<MySqlConnection> OpenConnectionAsync(CancellationToken ct)
    {
        // MySqlConnector pools connections per connection string, so one connection per operation is cheap
        // and keeps PostAsync safe to call concurrently (MySqlConnection itself is not thread-safe).
        var conn = new MySqlConnection(_settings.ConnectionString);
        try
        {
            await conn.OpenAsync(ct);
            if (_settings.AutoCreateTable)
                await _schema.RunAsync((Owner: this, Conn: conn), static (s, ct) => s.Owner.CreateSchemaAsync(s.Conn, ct), ct);
            return conn;
        }
        catch
        {
            await conn.DisposeAsync();
            throw;
        }
    }

    private async Task CreateSchemaAsync(MySqlConnection conn, CancellationToken ct)
    {
        await using (var cmd = new MySqlCommand(MySqlQueueSql.CreateSchema(_table), conn))
            await cmd.ExecuteNonQueryAsync(ct);

        await using (var find = new MySqlCommand(MySqlQueueSql.FindCompletedAtIndex(_table), conn))
        {
            if (await find.ExecuteScalarAsync(ct) is not null)
                return;
        }

        try
        {
            await using var add = new MySqlCommand(MySqlQueueSql.AddCompletedAtIndex(_table), conn);
            await add.ExecuteNonQueryAsync(ct);
        }
        catch (MySqlException ex) when (ex.ErrorCode == MySqlErrorCode.DuplicateKeyName)
        {
            _logger.LogDebug("Another instance added the completed-at index to {Table} first", _table);
        }
    }

    internal sealed record FinalizeItem(long Id, int Attempt, int Status, string? Error);
}
