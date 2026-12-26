using NymBroker.Core.Endpoint.Queue;
using NymBroker.Shared;

namespace NymBroker.Endpoint.SqlServer;

/// <summary>
/// T-SQL for the queue table. Status values are inlined as literals (0 Pending, 1 InProgress,
/// 2 Completed, 3 Failed) rather than passed as parameters: SQL Server only uses the filtered
/// "active" index when it can prove the predicate matches the index filter at compile time.
/// </summary>
internal static class SqlServerQueueSql
{
    internal const int Pending = (int)QueueMessageStatus.Pending;
    internal const int InProgress = (int)QueueMessageStatus.InProgress;
    internal const int Completed = (int)QueueMessageStatus.Completed;
    internal const int Failed = (int)QueueMessageStatus.Failed;

    internal static string QuoteQualifiedIdentifier(string identifier) => SqlServerIdentifier.QuoteQualified(identifier);

    internal static string QuoteSimpleIdentifier(string identifier) => SqlServerIdentifier.QuoteSimple(identifier);

    private static string Literal(string value) => SqlServerIdentifier.Literal(value);

    /// <summary>
    /// Clustered on the IDENTITY key (append-only inserts, FIFO order). One filtered index covers only
    /// Pending/InProgress rows, so claiming stays cheap no matter how many Completed/Failed rows accumulate; one more
    /// per finished status finds rows for the retention cleanup.
    /// </summary>
    internal static string CreateSchema(string tableName)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        var tableLiteral = Literal(table);
        var safeName = tableName.Replace('.', '_');
        var primaryKey = $"pk_{safeName}";
        var deferred = DeferredTable(tableName);
        var dueIndex = $"ix_{safeName}_deferred_due";
        var activeIndex = IndexIfMissing($"ix_{safeName}_active", tableLiteral,
            $"ON {table}(queue_id) INCLUDE (status, locked_until_utc) WHERE status IN ({Pending}, {InProgress})");
        var completedIndex = IndexIfMissing($"ix_{safeName}_completed", tableLiteral, $"ON {table}(completed_at_utc) WHERE status = {Completed}");
        var failedIndex = IndexIfMissing($"ix_{safeName}_failed", tableLiteral, $"ON {table}(failed_at_utc) WHERE status = {Failed}");

        return WithSchemaLock($"""
            IF OBJECT_ID(N'{tableLiteral}', N'U') IS NULL
            BEGIN
                CREATE TABLE {table} (
                    queue_id         BIGINT IDENTITY(1,1) NOT NULL,
                    message_id       UNIQUEIDENTIFIER NOT NULL,
                    status           INT              NOT NULL DEFAULT {Pending} CHECK (status IN ({Pending}, {InProgress}, {Completed}, {Failed})),
                    created_at_utc   DATETIME2(7)     NOT NULL DEFAULT SYSUTCDATETIME(),
                    locked_until_utc DATETIME2(7)     NULL,
                    completed_at_utc DATETIME2(7)     NULL,
                    failed_at_utc    DATETIME2(7)     NULL,
                    attempt_count    INT              NOT NULL DEFAULT 0,
                    last_error       NVARCHAR(MAX)    NULL,
                    payload          VARBINARY(MAX)   NOT NULL,
                    CONSTRAINT {QuoteSimpleIdentifier(primaryKey)} PRIMARY KEY CLUSTERED (queue_id)
                );
            END;
            {activeIndex}
            {completedIndex}
            {failedIndex}
            IF OBJECT_ID(N'{Literal(deferred)}', N'U') IS NULL
                CREATE TABLE {deferred} (
                    deferred_id    BIGINT IDENTITY(1,1) NOT NULL,
                    deliver_at_utc DATETIME2(7)     NOT NULL,
                    message_id     UNIQUEIDENTIFIER NOT NULL,
                    payload        VARBINARY(MAX)   NOT NULL,
                    CONSTRAINT {QuoteSimpleIdentifier($"pk_{safeName}_deferred")} PRIMARY KEY CLUSTERED (deferred_id)
                );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{Literal(dueIndex)}' AND object_id = OBJECT_ID(N'{Literal(deferred)}'))
                CREATE INDEX {QuoteSimpleIdentifier(dueIndex)} ON {deferred}(deliver_at_utc);
            """);
    }

    private static string WithSchemaLock(string schemaSql)
    {
        // Identifier equality depends on database collation; a shared lock covers all equivalent spellings.
        return $"""
            SET NOCOUNT ON;
            SET XACT_ABORT ON;
            BEGIN TRY
                BEGIN TRANSACTION;
                DECLARE @lockResult int;
                EXEC @lockResult = sys.sp_getapplock
                    @Resource = N'NymBroker:QueueSchema',
                    @LockMode = N'Exclusive',
                    @LockOwner = N'Transaction';
                IF @lockResult < 0
                    THROW 51000, 'Could not acquire the queue schema lock.', 1;
                {schemaSql}
                COMMIT TRANSACTION;
            END TRY
            BEGIN CATCH
                IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
                THROW;
            END CATCH;
            """;
    }

    /// <summary>Creates index <paramref name="indexName"/> with <paramref name="definition"/> unless it exists on the table.</summary>
    private static string IndexIfMissing(string indexName, string tableLiteral, string definition)
        => $"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{Literal(indexName)}' AND object_id = OBJECT_ID(N'{tableLiteral}')) " +
           $"CREATE INDEX {QuoteSimpleIdentifier(indexName)} {definition};";

    internal static string DeleteCompleted(string tableName) => DeleteFinished(tableName, Completed, "completed_at_utc");

    internal static string DeleteFailed(string tableName) => DeleteFinished(tableName, Failed, "failed_at_utc");

    /// <summary>
    /// One batch of old finished rows, found through the status's filtered index. <c>READPAST</c> lets several instances do
    /// this at the same time. No <c>SET NOCOUNT ON</c>: the caller uses the row count.
    /// </summary>
    private static string DeleteFinished(string tableName, int status, string finishedAtColumn) => $"""
        DELETE TOP (@batchSize) FROM {QuoteQualifiedIdentifier(tableName)} WITH (UPDLOCK, READPAST, ROWLOCK)
        WHERE status = {status}
          AND {finishedAtColumn} < DATEADD(SECOND, -@olderThanSeconds, SYSUTCDATETIME());
        """;

    /// <summary>
    /// Deferred messages wait in their own table, not in the queue table, so any number of them leaves the claim's
    /// index scan untouched and older versions of this package never deliver them early.
    /// </summary>
    private static string DeferredTable(string tableName) => QuoteQualifiedIdentifier($"{tableName}_deferred");

    internal static string InsertDeferred(string tableName) => $"""
        SET NOCOUNT ON;
        INSERT INTO {DeferredTable(tableName)} (deliver_at_utc, message_id, payload) VALUES (@deliverAt, @messageId, @payload);
        """;

    /// <summary>
    /// Moves up to <c>@batchSize</c> due messages to the queue in one transaction and returns how many: the earliest due
    /// first, inserted in due order, so they get their <c>queue_id</c> (the order they are handled in) by due time (#205).
    /// <c>DELETE TOP</c> takes no <c>ORDER BY</c>, so the rows are picked by an ordered CTE; the due index holds
    /// <c>deferred_id</c> as its clustered key, so the order needs no sort. Through a table variable, because
    /// <c>OUTPUT INTO</c> cannot write to a table with a CHECK constraint.
    /// </summary>
    internal static string PromoteDue(string tableName) => $"""
        SET NOCOUNT ON;
        SET XACT_ABORT ON;
        DECLARE @due TABLE (deliver_at_utc DATETIME2(7) NOT NULL, deferred_id BIGINT NOT NULL, message_id UNIQUEIDENTIFIER NOT NULL, payload VARBINARY(MAX) NOT NULL);
        DECLARE @moved INT;
        BEGIN TRANSACTION;
        WITH next AS (
            SELECT TOP (@batchSize) deliver_at_utc, deferred_id, message_id, payload
            FROM {DeferredTable(tableName)} WITH (UPDLOCK, READPAST, ROWLOCK)
            WHERE deliver_at_utc <= SYSUTCDATETIME()
            ORDER BY deliver_at_utc, deferred_id)
        DELETE FROM next
        OUTPUT deleted.deliver_at_utc, deleted.deferred_id, deleted.message_id, deleted.payload INTO @due (deliver_at_utc, deferred_id, message_id, payload);
        SET @moved = @@ROWCOUNT;
        IF @moved > 0
            INSERT INTO {QuoteQualifiedIdentifier(tableName)} (message_id, status, created_at_utc, attempt_count, payload)
            SELECT message_id, {Pending}, SYSUTCDATETIME(), 0, payload FROM @due ORDER BY deliver_at_utc, deferred_id;
        COMMIT TRANSACTION;
        SELECT @moved;
        """;

    internal static string InsertMessage(string tableName)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        return $"""
            SET NOCOUNT ON;
            INSERT INTO {table}
                (message_id, status, created_at_utc, attempt_count, payload)
            VALUES
                (@messageId, {Pending}, SYSUTCDATETIME(), 0, @payload);
            """;
    }

    /// <summary>Most rows one INSERT takes: the table value constructor's limit (and one parameter per row, under 2 100).</summary>
    internal const int MaxRowsPerInsert = 1000;

    /// <summary>
    /// Inserts up to <paramref name="slots"/> rows from <c>@p0</c>… <c>@p{slots-1}</c> (<c>VARBINARY(MAX)</c>), of which the
    /// first <c>@count</c> are real (#146): the payloads travel as binary parameters instead of base64 inside NVARCHAR JSON,
    /// about 2.7 times fewer bytes. <c>ORDER BY</c> on an <c>INSERT … SELECT</c> assigns the identity values in batch order.
    /// Callers pass a <see cref="InsertSlots"/> size, so the plan cache holds a handful of statements, not one per count.
    /// </summary>
    internal static string InsertMessages(string tableName, int slots)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        var rows = string.Join(", ", Enumerable.Range(0, slots).Select(static i => $"({i}, @p{i})"));
        return $"""
            SET NOCOUNT ON;
            INSERT INTO {table}
                (message_id, status, created_at_utc, attempt_count, payload)
            SELECT NEWID(), {Pending}, SYSUTCDATETIME(), 0, v.payload
            FROM (VALUES
                    {rows}) AS v(i, payload)
            WHERE v.i < @count
            ORDER BY v.i;
            """;
    }

    /// <summary>The statement size for <paramref name="rows"/> rows: the next power of two, capped at <see cref="MaxRowsPerInsert"/>.</summary>
    internal static int InsertSlots(int rows)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(rows, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(rows, MaxRowsPerInsert);
        return Math.Min((int)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)rows), MaxRowsPerInsert);
    }

    /// <summary>
    /// One round trip, one commit: finalizes the previous batch (when <c>@items</c> is not NULL) and claims the
    /// next one. <c>@items</c> is a JSON array of <c>{"id", "attempt", "status", "error"}</c> objects.
    /// The finalize only touches rows still InProgress with the same attempt number, so a late finalize never
    /// overwrites a row another poller has re-claimed after its lease expired.
    /// <c>UPDLOCK, READPAST, ROWLOCK</c> is the SQL Server equivalent of <c>FOR UPDATE SKIP LOCKED</c>.
    /// </summary>
    /// <param name="takeBackAttempts">Set it only when the batch gave messages back unhandled (see <see cref="FinalizeStatement"/>): in every batch it cost about 10 % of the throughput.</param>
    internal static string FinalizeAndClaim(string tableName, bool takeBackAttempts = false)
        => $"""
            SET NOCOUNT ON;
            SET XACT_ABORT ON;
            BEGIN TRANSACTION;
            {FinalizeStatement(tableName, takeBackAttempts)}
            {ClaimStatement(tableName)}
            COMMIT TRANSACTION;
            """;

    /// <summary>Replaces the payload of a claimed row, with the same guard as the finalize statement (#254).</summary>
    internal static string StorePayload(string tableName) => $"""
        UPDATE {QuoteQualifiedIdentifier(tableName)}
           SET payload = @payload
         WHERE queue_id = @id AND status = {InProgress} AND attempt_count = @attempt
        """;

    /// <summary>Finalize only — used for the last batch when the listener stops.</summary>
    internal static string Finalize(string tableName)
        => $"""
            SET NOCOUNT ON;
            {FinalizeStatement(tableName, takeBackAttempts: true)}
            """;

    /// <summary>With <paramref name="takeBackAttempts"/>, a row that goes back to Pending without an error was not handled (#271), so the attempt that the claim counted is taken back.</summary>
    private static string FinalizeStatement(string tableName, bool takeBackAttempts)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        var attempts = takeBackAttempts
            ? $", attempt_count = target.attempt_count - CASE WHEN source.status = {Pending} AND source.error IS NULL THEN 1 ELSE 0 END"
            : "";
        return $"""
            IF @items IS NOT NULL
                UPDATE target
                SET status           = source.status,
                    locked_until_utc = NULL,
                    completed_at_utc = CASE WHEN source.status = {Completed} THEN SYSUTCDATETIME() ELSE NULL END,
                    failed_at_utc    = CASE WHEN source.status = {Failed} THEN SYSUTCDATETIME() ELSE NULL END,
                    last_error       = source.error{attempts}
                FROM OPENJSON(@items) WITH (
                        queue_id BIGINT        '$.id',
                        attempt  INT           '$.attempt',
                        status   INT           '$.status',
                        error    NVARCHAR(MAX) '$.error') AS source
                INNER LOOP JOIN {table} AS target WITH (FORCESEEK)
                  ON target.queue_id = source.queue_id
                WHERE target.status = {InProgress}
                  AND target.attempt_count = source.attempt;
            """;
    }

    private static string ClaimStatement(string tableName)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        return $"""
            WITH claimed AS (
                SELECT TOP (@batchSize) queue_id, message_id, payload, status, locked_until_utc, attempt_count, last_error, failed_at_utc
                FROM {table} WITH (UPDLOCK, READPAST, ROWLOCK)
                WHERE status IN ({Pending}, {InProgress})
                  AND (status = {Pending} OR locked_until_utc <= SYSUTCDATETIME())
                ORDER BY queue_id
            )
            UPDATE claimed
            SET status           = {InProgress},
                locked_until_utc = DATEADD(SECOND, @leaseTimeout, SYSUTCDATETIME()),
                attempt_count    = attempt_count + 1,
                last_error       = NULL,
                failed_at_utc    = NULL
            OUTPUT inserted.queue_id, inserted.message_id, inserted.payload, inserted.attempt_count;
            """;
    }

    /// <summary>
    /// Moves the selected Failed rows back to Pending with a fresh attempt count and returns their message ids.
    /// <c>@items</c> is a JSON array of <c>{"id", "at"}</c> (message id, failure time). A row matches only while it is still
    /// Failed with the listed failure time; SQL Server re-checks the predicate after waiting for a concurrent replay or
    /// retention delete, so each row is replayed at most once. <c>last_error</c> is kept until the next claim clears it.
    /// As in the finalize, OPENJSON drives a loop join with <c>FORCESEEK</c>: here the seek goes through the filtered
    /// failed index on <c>failed_at_utc</c> (<c>message_id</c> has no index), instead of a scan of the whole table.
    /// </summary>
    internal static string ReplayFailed(string tableName) => $"""
        SET NOCOUNT ON;
        UPDATE target
        SET status           = {Pending},
            attempt_count    = 0,
            failed_at_utc    = NULL,
            locked_until_utc = NULL
        OUTPUT inserted.message_id
        FROM OPENJSON(@items) WITH (
                id UNIQUEIDENTIFIER '$.id',
                at DATETIME2(7)     '$.at') AS source
        INNER LOOP JOIN {QuoteQualifiedIdentifier(tableName)} AS target WITH (FORCESEEK)
          ON target.failed_at_utc = source.at
         AND target.message_id = source.id
        WHERE target.status = {Failed};
        """;

    /// <summary>
    /// Deletes the selected rows that are still Failed with the listed failure time and returns their message ids; same
    /// selection, guard and seek as <see cref="ReplayFailed"/>.
    /// </summary>
    internal static string RemoveFailed(string tableName) => $"""
        SET NOCOUNT ON;
        DELETE target
        OUTPUT deleted.message_id
        FROM OPENJSON(@items) WITH (
                id UNIQUEIDENTIFIER '$.id',
                at DATETIME2(7)     '$.at') AS source
        INNER LOOP JOIN {QuoteQualifiedIdentifier(tableName)} AS target WITH (FORCESEEK)
          ON target.failed_at_utc = source.at
         AND target.message_id = source.id
        WHERE target.status = {Failed};
        """;

    /// <summary>One statement for all five counts.</summary>
    internal static string InspectCounts(string tableName)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        return $"""
            SELECT (SELECT COUNT_BIG(*) FROM {table} WHERE status = {Pending}),
                   (SELECT COUNT_BIG(*) FROM {table} WHERE status = {InProgress}),
                   (SELECT COUNT_BIG(*) FROM {table} WHERE status = {Failed}),
                   (SELECT COUNT_BIG(*) FROM {table} WHERE status = {Completed}),
                   (SELECT COUNT_BIG(*) FROM {DeferredTable(tableName)})
            """;
    }

    /// <summary>
    /// One keyset page. Columns: key1, key2, message_id, created_at_utc, deliver_at_utc, failed_at_utc,
    /// attempt_count, last_error, payload.
    /// </summary>
    internal static string InspectList(string tableName, QueueInspectionState state)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        return state switch
        {
            QueueInspectionState.Pending or QueueInspectionState.InProgress => InspectQueued(table, state),
            QueueInspectionState.Failed => InspectFailed(table),
            _ => InspectDeferred(tableName),
        };
    }

    private static string InspectQueued(string table, QueueInspectionState state) => $"""
            SELECT TOP (@limit) queue_id, CAST(0 AS BIGINT), message_id, created_at_utc,
                   CAST(NULL AS DATETIME2(7)), CAST(NULL AS DATETIME2(7)), attempt_count, last_error, payload
              FROM {table}
             WHERE status = {(state == QueueInspectionState.Pending ? Pending : InProgress)}
               AND queue_id > @after1
             ORDER BY queue_id
            """;

    private static string InspectFailed(string table) => $"""
            SELECT TOP (@limit) failed_at_utc AS key_time, queue_id AS key_id, message_id, created_at_utc,
                   CAST(NULL AS DATETIME2(7)), failed_at_utc, attempt_count, last_error, payload
              FROM {table}
             WHERE status = {Failed} AND failed_at_utc >= @since
               AND (@hasCursor = 0 OR failed_at_utc > @afterTime
                    OR (failed_at_utc = @afterTime AND queue_id > @after2))
             ORDER BY key_time, key_id
            """;

    private static string InspectDeferred(string tableName) => $"""
            SELECT TOP (@limit) deliver_at_utc AS key_time, deferred_id AS key_id, message_id, deliver_at_utc,
                   deliver_at_utc, CAST(NULL AS DATETIME2(7)), 0, CAST(NULL AS NVARCHAR(MAX)), payload
              FROM {DeferredTable(tableName)}
             WHERE @hasCursor = 0 OR deliver_at_utc > @afterTime
                   OR (deliver_at_utc = @afterTime AND deferred_id > @after2)
             ORDER BY key_time, key_id
            """;
}
