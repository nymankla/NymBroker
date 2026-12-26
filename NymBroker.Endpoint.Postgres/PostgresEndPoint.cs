using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Shared;

namespace NymBroker.Endpoint.Postgres;

/// <summary>
/// PostgreSQL queue endpoint. Rows are claimed with a lease (<c>FOR UPDATE SKIP LOCKED</c>, so several instances
/// can poll one table), dispatched, then marked Completed, returned to Pending, or marked Failed after
/// <see cref="PostgresSettings.MaxRetryCount"/>. The loop itself is the shared <see cref="LeasedQueueListener"/>.
/// <para>
/// While messages are waiting, batches are claimed back to back; a batch's results are written in the same
/// round trip and transaction that claims the next batch. When the queue is empty the loop waits for a
/// <c>NOTIFY</c> (if <see cref="PostgresSettings.UseNotifications"/>) or <see cref="PostgresSettings.PollInterval"/>.
/// </para>
/// </summary>
public sealed partial class PostgresEndPoint : IEndPointEventDriven, IDeferredEndPoint, IQueueInspector, IQueueReplayer, IQueueFailedRemover, IAsyncDisposable
{
    private readonly PostgresSettings _settings;
    private readonly ILogger<PostgresEndPoint> _logger;
    private readonly AsyncOnce _schema = new();
    private readonly string _name;
    private readonly Listener _listener;
    private readonly string _insertSql;
    private readonly string _insertBatchSql;
    private readonly string _insertDeferredSql;
    private readonly string _claimSql;
    private readonly string _finalizeSql;
    private readonly string _promoteDueSql;
    private readonly string _deleteCompletedSql;
    private readonly string _deleteFailedSql;

    private readonly Lazy<NpgsqlDataSource> _dataSource;
    // False when the data source was passed in (the builder's shared one, or the application's): its owner disposes it.
    private readonly bool _ownsDataSource;

    public EndpointMode Mode { get; }

    // RS0027: the overload that takes a data source has no optional parameter, so calls are never ambiguous.
#pragma warning disable RS0027
    /// <summary>Creates the endpoint with a data source (connection pool) of its own, created on first use from the connection string.</summary>
    public PostgresEndPoint(string name, PostgresSettings settings, ILogger<PostgresEndPoint> logger, EndpointMode mode = EndpointMode.ReadWrite)
        : this(name, settings, logger, mode, new Lazy<NpgsqlDataSource>(() => PostgresDataSources.Create(settings.ConnectionString)), ownsDataSource: true)
    {
        QueueConnectionString.Require("PostgreSQL", name, settings.ConnectionString);
    }
#pragma warning restore RS0027

    /// <summary>
    /// Creates the endpoint on <paramref name="dataSource"/>, so it shares that connection pool (#138); the endpoint does not
    /// dispose it. <c>AddPostgresEndPoint</c> passes one data source per connection string, shared with the PostgreSQL stores.
    /// <see cref="PostgresSettings.ConnectionString"/> is not used.
    /// </summary>
    public PostgresEndPoint(string name, PostgresSettings settings, ILogger<PostgresEndPoint> logger, EndpointMode mode, NpgsqlDataSource dataSource)
        : this(name, settings, logger, mode, new Lazy<NpgsqlDataSource>(dataSource ?? throw new ArgumentNullException(nameof(dataSource))), ownsDataSource: false)
    {
    }

    private PostgresEndPoint(string name, PostgresSettings settings, ILogger<PostgresEndPoint> logger, EndpointMode mode,
        Lazy<NpgsqlDataSource> dataSource, bool ownsDataSource)
    {
        PostgresQueueSql.ValidateTableNameLength(settings.TableName);
        _name = name;
        Mode = mode;
        _settings = settings;
        _dataSource = dataSource;
        _ownsDataSource = ownsDataSource;
        _logger = logger;
        _insertSql = PostgresQueueSql.InsertMessage(settings.TableName, settings.UseNotifications);
        _insertBatchSql = PostgresQueueSql.InsertMessages(settings.TableName, settings.UseNotifications);
        _insertDeferredSql = PostgresQueueSql.InsertDeferred(settings.TableName);
        _claimSql = PostgresQueueSql.ClaimMessages(settings.TableName);
        _finalizeSql = PostgresQueueSql.FinalizeMessages(settings.TableName);
        _promoteDueSql = PostgresQueueSql.PromoteDue(settings.TableName);
        _deleteCompletedSql = PostgresQueueSql.DeleteCompleted(settings.TableName);
        _deleteFailedSql = PostgresQueueSql.DeleteFailed(settings.TableName);
        _listener = new Listener(this);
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
        cmd.Parameters.AddWithValue("messageId", Guid.NewGuid());
        cmd.Parameters.Add(new NpgsqlParameter<byte[]>("payload", NpgsqlDbType.Bytea) { TypedValue = message });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>All messages in one INSERT (one transaction, one NOTIFY); atomic, order preserved.</summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _insertBatchSql;
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]>("messageIds", NpgsqlDbType.Array | NpgsqlDbType.Uuid)
        {
            TypedValue = messages.Select(static _ => Guid.NewGuid()).ToArray()
        });
        cmd.Parameters.Add(new NpgsqlParameter<byte[][]>("payloads", NpgsqlDbType.Array | NpgsqlDbType.Bytea)
        {
            TypedValue = messages as byte[][] ?? messages.ToArray()
        });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Stored in <c>&lt;table&gt;_deferred</c>; a listener moves the message to the queue when it is due.</summary>
    public async Task PostDeferredAsync(byte[] message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _insertDeferredSql;
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset>("deliverAt", NpgsqlDbType.TimestampTz) { TypedValue = deliverAt.ToUniversalTime() });
        cmd.Parameters.AddWithValue("messageId", Guid.NewGuid());
        cmd.Parameters.Add(new NpgsqlParameter<byte[]>("payload", NpgsqlDbType.Bytea) { TypedValue = message });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken cancellationToken = default)
        => _listener.SelectOneAsync("PostgreSQL", async ct => await OpenConnectionAsync(ct), cancellationToken);

    public async ValueTask DisposeAsync()
    {
        await StopListeningAsync();
        if (_ownsDataSource && _dataSource.IsValueCreated)
            await _dataSource.Value.DisposeAsync();
    }

    /// <summary>
    /// Finalizes the previous batch and claims the next one in a single <see cref="NpgsqlBatch"/>: one round trip,
    /// executed by PostgreSQL as one implicit transaction (one commit / WAL flush per batch).
    /// </summary>
    private async Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var batch = conn.CreateBatch();

        if (outcomes.Count > 0)
            batch.BatchCommands.Add(CreateFinalizeCommand(outcomes));

        var claim = new NpgsqlBatchCommand(_claimSql);
        claim.Parameters.Add(new NpgsqlParameter<int>("batchSize", _settings.BatchSize));
        claim.Parameters.Add(new NpgsqlParameter<int>("leaseTimeout", LeasedQueueListener.GetLeaseTimeoutSeconds(_settings)));
        batch.BatchCommands.Add(claim);

        await using var reader = await batch.ExecuteReaderAsync(ct);
        return await ReadClaimedAsync(reader, ct);
    }

    /// <summary>The claim's RETURNING rows; the finalize UPDATE returns no rows, so its result set has no fields.</summary>
    private static async Task<List<QueueMessage>> ReadClaimedAsync(NpgsqlDataReader reader, CancellationToken ct)
    {
        var claimed = new List<QueueMessage>();
        do
        {
            if (reader.FieldCount == 0)
                continue;

            while (await reader.ReadAsync(ct))
            {
                claimed.Add(new QueueMessage(
                    QueueId: reader.GetInt64(0),
                    AttemptCount: reader.GetInt32(3),
                    Payload: reader.GetFieldValue<byte[]>(2),
                    MessageId: reader.GetGuid(1)));
            }
        }
        while (await reader.NextResultAsync(ct));

        return claimed;
    }

    private async Task<int> PromoteDueAsync(CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _promoteDueSql;
        cmd.Parameters.Add(new NpgsqlParameter<int>("batchSize", _settings.BatchSize));
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = status == QueueMessageStatus.Completed
            ? _deleteCompletedSql
            : _deleteFailedSql;
        cmd.Parameters.Add(new NpgsqlParameter<int>("olderThanSeconds", olderThanSeconds));
        cmd.Parameters.Add(new NpgsqlParameter<int>("batchSize", _settings.CleanupBatchSize));
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task StorePayloadAsync(QueueMessage message, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await QueueTableListener.StorePayloadAsync(conn, PostgresQueueSql.StorePayload(_settings.TableName), message, ct);
    }

    private async Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var batch = conn.CreateBatch();
        batch.BatchCommands.Add(CreateFinalizeCommand(outcomes));
        await batch.ExecuteNonQueryAsync(ct);
    }

    private NpgsqlBatchCommand CreateFinalizeCommand(IReadOnlyList<QueueMessageOutcome> outcomes)
    {
        var cmd = new NpgsqlBatchCommand(_finalizeSql);
        cmd.Parameters.Add(new NpgsqlParameter<long[]>("queueIds", NpgsqlDbType.Array | NpgsqlDbType.Bigint)
        {
            TypedValue = outcomes.Select(static o => o.Message.QueueId).ToArray()
        });
        cmd.Parameters.Add(new NpgsqlParameter<int[]>("attempts", NpgsqlDbType.Array | NpgsqlDbType.Integer)
        {
            TypedValue = outcomes.Select(static o => o.Message.AttemptCount).ToArray()
        });
        cmd.Parameters.Add(new NpgsqlParameter<int[]>("statuses", NpgsqlDbType.Array | NpgsqlDbType.Integer)
        {
            TypedValue = outcomes.Select(static o => (int)o.Status).ToArray()
        });
        cmd.Parameters.Add(new NpgsqlParameter<string?[]>("errors", NpgsqlDbType.Array | NpgsqlDbType.Text)
        {
            TypedValue = outcomes.Select(static o => o.Error).ToArray()
        });
        return cmd;
    }

    private async Task<NpgsqlConnection> OpenNotificationConnectionAsync(CancellationToken ct)
    {
        var conn = await OpenConnectionAsync(ct);
        try
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = PostgresQueueSql.Listen(_settings.TableName);
            await cmd.ExecuteNonQueryAsync(ct);
            return conn;
        }
        catch
        {
            await conn.DisposeAsync();
            throw;
        }
    }

    private async Task<NpgsqlConnection> OpenConnectionAsync(CancellationToken ct)
    {
        var conn = await _dataSource.Value.OpenConnectionAsync(ct);
        try
        {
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

    /// <summary>The data source this endpoint opens its connections from (tests check it is the shared one).</summary>
    internal NpgsqlDataSource DataSource => _dataSource.Value;

    private async Task CreateSchemaAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        // Key by unqualified name so qualified and search-path references to the same table coordinate.
        await using var transaction = await conn.BeginTransactionAsync(ct);
        await using (var schemaLock = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('nymbroker:queue:' || CAST(@name AS name)::text, 0));", conn, transaction))
        {
            schemaLock.Parameters.AddWithValue("name", PostgresIdentifier.Split(_settings.TableName)[^1]);
            await schemaLock.ExecuteNonQueryAsync(ct);
        }
        await using (var cmd = new NpgsqlCommand(PostgresQueueSql.CreateSchema(_settings.TableName), conn, transaction))
            await cmd.ExecuteNonQueryAsync(ct);
        await transaction.CommitAsync(ct);
    }

    /// <summary>The shared queue loop over this table, plus waiting for a NOTIFY instead of the full poll interval when idle.</summary>
    private sealed class Listener(PostgresEndPoint owner) : QueueTableListener(owner._name, owner._settings, owner._logger,
        new QueueTableOperations(owner.FinalizeAndClaimAsync, owner.FinalizeAsync, owner.PromoteDueAsync, owner.DeleteFinishedAsync, owner.StorePayloadAsync))
    {
        private NpgsqlConnection? _notificationConnection;

        /// <summary>
        /// Waits for a NOTIFY (or <see cref="PostgresSettings.PollInterval"/>, whichever comes first). If the LISTEN
        /// connection cannot be opened or fails, falls back to a plain delay and retries LISTEN on the next idle cycle
        /// instead of terminating the loop.
        /// </summary>
        protected override async Task WaitWhenIdleAsync(CancellationToken ct)
        {
            if (!owner._settings.UseNotifications)
            {
                await Task.Delay(IdleDelay, ct);
                return;
            }

            try
            {
                _notificationConnection ??= await owner.OpenNotificationConnectionAsync(ct);
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                waitCts.CancelAfter(IdleDelay);
                await _notificationConnection.WaitAsync(waitCts.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                // Poll interval elapsed without a notification.
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                Logger.LogWarning(ex, "Notification wait failed on endpoint '{Name}', falling back to timer-based polling", EndpointName);
                await DisposeNotificationConnectionAsync();
                await Task.Delay(IdleDelay, ct);
            }
        }

        protected override async ValueTask OnLoopExitAsync()
        {
            await base.OnLoopExitAsync();
            await DisposeNotificationConnectionAsync();
        }

        private async ValueTask DisposeNotificationConnectionAsync()
        {
            if (_notificationConnection is not null)
            {
                await _notificationConnection.DisposeAsync();
                _notificationConnection = null;
            }
        }
    }
}
