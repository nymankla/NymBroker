using System.Collections.Concurrent;
using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Shared;

namespace NymBroker.Endpoint.SqlServer;

/// <summary>
/// SQL Server queue endpoint. Same lifecycle as <c>PostgresEndPoint</c>: rows are claimed with a lease
/// (<c>UPDLOCK, READPAST</c>, so several instances can poll one table), dispatched, then marked
/// Completed, returned to Pending, or marked Failed after <see cref="SqlServerSettings.MaxRetryCount"/>. The loop itself is the
/// shared <see cref="LeasedQueueListener"/>.
/// <para>
/// SQL Server specifics: a batch's results are written in the same statement and transaction that claims the
/// next batch (one commit per batch), and a filtered index keeps claiming cheap as completed rows accumulate.
/// Polls on a timer when idle — SQL Server has no lightweight LISTEN/NOTIFY equivalent.
/// </para>
/// </summary>
public sealed partial class SqlServerEndPoint : IEndPointEventDriven, IDeferredEndPoint, IQueueInspector, IQueueReplayer, IQueueFailedRemover, IAsyncDisposable
{
    private readonly SqlServerSettings _settings;
    private readonly AsyncOnce _schema = new();
    private readonly QueueTableListener _listener;
    private readonly string _insertSql;
    private readonly ConcurrentDictionary<int, string> _insertBatchSql = new();
    private readonly string _insertDeferredSql;
    private readonly string _finalizeAndClaimSql;
    private readonly string _finalizeSql;
    private readonly string _promoteDueSql;
    private readonly string _deleteCompletedSql;
    private readonly string _deleteFailedSql;

    public EndpointMode Mode { get; }

    public SqlServerEndPoint(string name, SqlServerSettings settings, ILogger<SqlServerEndPoint> logger, EndpointMode mode = EndpointMode.ReadWrite)
    {
        QueueConnectionString.Require("SQL Server", name, settings.ConnectionString);
        Mode = mode;
        _settings = settings;
        _insertSql = SqlServerQueueSql.InsertMessage(settings.TableName);
        _insertDeferredSql = SqlServerQueueSql.InsertDeferred(settings.TableName);
        _finalizeAndClaimSql = SqlServerQueueSql.FinalizeAndClaim(settings.TableName);
        _finalizeSql = SqlServerQueueSql.Finalize(settings.TableName);
        _promoteDueSql = SqlServerQueueSql.PromoteDue(settings.TableName);
        _deleteCompletedSql = SqlServerQueueSql.DeleteCompleted(settings.TableName);
        _deleteFailedSql = SqlServerQueueSql.DeleteFailed(settings.TableName);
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
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _insertSql;
        cmd.Parameters.Add("@messageId", SqlDbType.UniqueIdentifier).Value = Guid.NewGuid();
        // Explicit VARBINARY(MAX) — an inferred size would create one cached plan per payload length.
        cmd.Parameters.Add("@payload", SqlDbType.VarBinary, -1).Value = message;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// The payloads as <c>VARBINARY(MAX)</c> parameters of an <c>INSERT … SELECT FROM (VALUES …)</c>: one statement and one
    /// commit for up to 1 000 messages, more in chunks inside one transaction. Atomic, order preserved.
    /// </summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        await using var conn = await OpenConnectionAsync(ct);
        if (messages.Count <= SqlServerQueueSql.MaxRowsPerInsert)
        {
            await InsertChunkAsync(conn, null, new BatchChunk(messages, 0, messages.Count), ct);
            return;
        }

        await using var transaction = (SqlTransaction)await conn.BeginTransactionAsync(ct);
        for (var start = 0; start < messages.Count; start += SqlServerQueueSql.MaxRowsPerInsert)
            await InsertChunkAsync(conn, transaction, new BatchChunk(messages, start, Math.Min(SqlServerQueueSql.MaxRowsPerInsert, messages.Count - start)), ct);
        await transaction.CommitAsync(ct);
    }

    /// <summary>Stored in <c>&lt;table&gt;_deferred</c>; a listener moves the message to the queue when it is due.</summary>
    public async Task PostDeferredAsync(byte[] message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _insertDeferredSql;
        cmd.Parameters.Add("@deliverAt", SqlDbType.DateTime2).Value = deliverAt.UtcDateTime;
        cmd.Parameters.Add("@messageId", SqlDbType.UniqueIdentifier).Value = Guid.NewGuid();
        cmd.Parameters.Add("@payload", SqlDbType.VarBinary, -1).Value = message;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken cancellationToken = default)
        => _listener.SelectOneAsync("SQL Server", async ct => await OpenConnectionAsync(ct), cancellationToken);

    public async ValueTask DisposeAsync() => await StopListeningAsync();

    private async Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        // The transaction lives inside the T-SQL batch (BEGIN/COMMIT + XACT_ABORT), so finalize + claim + commit
        // is a single round trip instead of three (BeginTransaction, execute, Commit).
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = FinalizeAndClaimSql(outcomes);
        AddItemsParameter(cmd, outcomes);
        cmd.Parameters.Add("@batchSize", SqlDbType.Int).Value = _settings.BatchSize;
        cmd.Parameters.Add("@leaseTimeout", SqlDbType.Int).Value = LeasedQueueListener.GetLeaseTimeoutSeconds(_settings);

        var claimed = new List<QueueMessage>();
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                claimed.Add(new QueueMessage(
                    QueueId: reader.GetInt64(0),
                    AttemptCount: reader.GetInt32(3),
                    Payload: reader.GetFieldValue<byte[]>(2),
                    MessageId: reader.GetGuid(1)));
            }

            // Drain remaining results so a COMMIT error (rare) surfaces here instead of being lost.
            while (await reader.NextResultAsync(ct)) { }
        }

        return claimed;
    }

    /// <summary>The usual statement, or the slower one that takes back attempts when messages were given back unhandled (#271).</summary>
    private string FinalizeAndClaimSql(IReadOnlyList<QueueMessageOutcome> outcomes)
        => outcomes.Any(static o => o is QueueMessageOutcome.RetryLater { Error: null })
            ? SqlServerQueueSql.FinalizeAndClaim(_settings.TableName, takeBackAttempts: true)
            : _finalizeAndClaimSql;

    private async Task<int> PromoteDueAsync(CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _promoteDueSql;
        cmd.Parameters.Add("@batchSize", SqlDbType.Int).Value = _settings.BatchSize;
        return (int)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private async Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = status == QueueMessageStatus.Completed
            ? _deleteCompletedSql
            : _deleteFailedSql;
        cmd.Parameters.Add("@olderThanSeconds", SqlDbType.Int).Value = olderThanSeconds;
        cmd.Parameters.Add("@batchSize", SqlDbType.Int).Value = _settings.CleanupBatchSize;
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task StorePayloadAsync(QueueMessage message, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await QueueTableListener.StorePayloadAsync(conn, SqlServerQueueSql.StorePayload(_settings.TableName), message, ct);
    }

    private async Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _finalizeSql;
        AddItemsParameter(cmd, outcomes);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static void AddItemsParameter(SqlCommand cmd, IReadOnlyList<QueueMessageOutcome> outcomes)
    {
        var items = outcomes.Count == 0
            ? (object)DBNull.Value
            : JsonSerializer.Serialize(
                [.. outcomes.Select(static o => new FinalizeItem(o.Message.QueueId, o.Message.AttemptCount, (int)o.Status, o.Error))],
                SqlServerFinalizeJsonContext.Default.FinalizeItemArray);
        cmd.Parameters.Add("@items", SqlDbType.NVarChar, -1).Value = items;
    }

    private async Task<SqlConnection> OpenConnectionAsync(CancellationToken ct)
    {
        // SqlClient pools connections per connection string, so one connection per operation is cheap
        // and keeps PostAsync safe to call concurrently (SqlConnection itself is not thread-safe).
        var conn = new SqlConnection(_settings.ConnectionString);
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

    private async Task CreateSchemaAsync(SqlConnection conn, CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = SqlServerQueueSql.CreateSchema(_settings.TableName);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Messages <see cref="Start"/> to <see cref="Start"/> + <see cref="Count"/> of a batch.</summary>
    private readonly record struct BatchChunk(IReadOnlyList<byte[]> Messages, int Start, int Count);

    /// <summary>One INSERT for a chunk: padded to a slot size with NULL parameters that <c>@count</c> leaves out.</summary>
    private async Task InsertChunkAsync(SqlConnection conn, SqlTransaction? transaction, BatchChunk chunk, CancellationToken ct)
    {
        var slots = SqlServerQueueSql.InsertSlots(chunk.Count);
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = _insertBatchSql.GetOrAdd(slots, static (n, table) => SqlServerQueueSql.InsertMessages(table, n), _settings.TableName);
        for (var i = 0; i < slots; i++)
            cmd.Parameters.Add($"@p{i}", SqlDbType.VarBinary, -1).Value = i < chunk.Count ? chunk.Messages[chunk.Start + i] : DBNull.Value;
        cmd.Parameters.Add("@count", SqlDbType.Int).Value = chunk.Count;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal sealed record FinalizeItem(long Id, int Attempt, int Status, string? Error);
}
