using System.Text.RegularExpressions;
using NymBroker.Core.Endpoint.Queue;

namespace NymBroker.Endpoint.Sqlite;

/// <summary>
/// SQL for the queue table (schema version 2). Status values are inlined as literals (0 Pending, 1 InProgress,
/// 2 Completed, 3 Failed), never parameters: SQLite only uses the partial "active" index when it can prove the
/// query's predicate implies the index's <c>WHERE Status IN (0, 1)</c> when the statement is prepared.
/// </summary>
internal static partial class SqliteQueueSql
{
    internal const int Pending = (int)QueueMessageStatus.Pending;
    internal const int InProgress = (int)QueueMessageStatus.InProgress;
    internal const int Completed = (int)QueueMessageStatus.Completed;
    internal const int Failed = (int)QueueMessageStatus.Failed;

    internal const int SchemaVersion = 2;

    [GeneratedRegex("^[A-Za-z_][A-Za-z0-9_]*$")]
    private static partial Regex TableNamePattern();

    internal static void ValidateTableName(string tableName)
    {
        if (string.IsNullOrEmpty(tableName) || !TableNamePattern().IsMatch(tableName))
            throw new ArgumentException(
                $"SQLite table name '{tableName}' is invalid: use letters, digits and underscores, not starting with a digit.",
                nameof(tableName));
    }

    /// <summary>Quotes a validated identifier (<c>"name"</c>, embedded quotes doubled).</summary>
    internal static string Quote(string identifier) => $"\"{identifier.Replace("\"", "\"\"")}\"";

    internal static string ActiveIndexName(string tableName) => $"IX_{tableName}_Active";

    internal static string CompletedIndexName(string tableName) => $"IX_{tableName}_Completed";

    internal static string FailedIndexName(string tableName) => $"IX_{tableName}_Failed";

    /// <summary>
    /// No AUTOINCREMENT (it writes <c>sqlite_sequence</c> on every insert); <c>QueueId</c> is the rowid and still
    /// increases monotonically while rows exist. <c>MessageId</c> is a 16-byte GUID, only logged, so it has no index.
    /// <c>Payload</c> holds the raw bytes unchanged.
    /// </summary>
    internal static string CreateTable(string tableName) => $"""
        CREATE TABLE IF NOT EXISTS {Quote(tableName)} (
            QueueId        INTEGER NOT NULL PRIMARY KEY,
            MessageId      BLOB    NOT NULL,
            Status         INTEGER NOT NULL DEFAULT {Pending} CHECK (Status IN ({Pending}, {InProgress}, {Completed}, {Failed})),
            CreatedAtUtc   INTEGER NOT NULL DEFAULT (unixepoch()),
            LockedUntilUtc INTEGER NULL,
            CompletedAtUtc INTEGER NULL,
            FailedAtUtc    INTEGER NULL,
            AttemptCount   INTEGER NOT NULL DEFAULT 0,
            LastError      TEXT    NULL,
            Payload        BLOB    NOT NULL
        );
        CREATE INDEX IF NOT EXISTS {Quote(ActiveIndexName(tableName))} ON {Quote(tableName)}(QueueId) WHERE Status IN ({Pending}, {InProgress});
        CREATE INDEX IF NOT EXISTS {Quote(CompletedIndexName(tableName))} ON {Quote(tableName)}(CompletedAtUtc) WHERE Status = {Completed};
        CREATE INDEX IF NOT EXISTS {Quote(FailedIndexName(tableName))} ON {Quote(tableName)}(FailedAtUtc) WHERE Status = {Failed};
        CREATE TABLE IF NOT EXISTS {Quote(DeferredTableName(tableName))} (
            DeferredId    INTEGER NOT NULL PRIMARY KEY,
            DeliverAtUtc  INTEGER NOT NULL,
            MessageId     BLOB    NOT NULL,
            Payload       BLOB    NOT NULL
        );
        CREATE INDEX IF NOT EXISTS {Quote(DueIndexName(tableName))} ON {Quote(DeferredTableName(tableName))}(DeliverAtUtc, DeferredId);
        PRAGMA user_version = {SchemaVersion};
        """;

    internal static string DeleteCompleted(string tableName) => DeleteFinished(tableName, Completed, "CompletedAtUtc");

    internal static string DeleteFailed(string tableName) => DeleteFinished(tableName, Failed, "FailedAtUtc");

    /// <summary>
    /// One batch of old finished rows, found through the status's partial index: without it, a cleanup with nothing to
    /// delete would read the whole table while holding the write lock.
    /// </summary>
    private static string DeleteFinished(string tableName, int status, string finishedAtColumn) => $"""
        DELETE FROM {Quote(tableName)}
         WHERE QueueId IN (
               SELECT QueueId FROM {Quote(tableName)}
                WHERE Status = {status} AND {finishedAtColumn} < unixepoch() - $olderThanSeconds
                LIMIT $batchSize)
        """;

    /// <summary>
    /// Deferred messages wait in their own table, not in the queue table, so any number of them leaves the claim's
    /// index scan untouched and older versions of this package never deliver them early.
    /// </summary>
    internal static string DeferredTableName(string tableName) => $"{tableName}_deferred";

    internal static string DueIndexName(string tableName) => $"IX_{tableName}_deferred_Due";

    /// <summary><c>DeliverAtUtc</c> is in Unix milliseconds, rounded up so a message is never early.</summary>
    internal static string InsertDeferred(string tableName) =>
        $"INSERT INTO {Quote(DeferredTableName(tableName))} (DeliverAtUtc, MessageId, Payload) VALUES ($deliverAt, $messageId, $payload)";

    /// <summary>
    /// First half of moving due messages to the queue. Together with <see cref="DeleteDue"/> it
    /// selects the same rows: both have one <c>$now</c> and <c>BEGIN IMMEDIATE</c> keeps other writers out in between.
    /// </summary>
    internal static string CopyDue(string tableName) => $"""
        INSERT INTO {Quote(tableName)} (MessageId, Status, CreatedAtUtc, AttemptCount, Payload)
        SELECT MessageId, {Pending}, unixepoch(), 0, Payload
          FROM {Quote(DeferredTableName(tableName))}
         WHERE DeliverAtUtc <= $now
         ORDER BY DeliverAtUtc, DeferredId
         LIMIT $batchSize
        """;

    internal static string DeleteDue(string tableName) => $"""
        DELETE FROM {Quote(DeferredTableName(tableName))}
         WHERE DeferredId IN (
               SELECT DeferredId FROM {Quote(DeferredTableName(tableName))}
                WHERE DeliverAtUtc <= $now
                ORDER BY DeliverAtUtc, DeferredId
                LIMIT $batchSize)
        """;

    /// <summary>
    /// Copies a version-1 table (QueueId, TEXT MessageId UNIQUE, AUTOINCREMENT, TEXT Payload) into the new table.
    /// TEXT values cast to BLOB keep their UTF-8 bytes.
    /// </summary>
    internal static string CopyFromVersion1(string tableName, string backupTableName) => $"""
        INSERT INTO {Quote(tableName)}
            (QueueId, MessageId, Status, CreatedAtUtc, LockedUntilUtc, CompletedAtUtc, FailedAtUtc, AttemptCount, LastError, Payload)
        SELECT QueueId, CAST(MessageId AS BLOB), Status, CreatedAtUtc, LockedUntilUtc, CompletedAtUtc, FailedAtUtc, AttemptCount, LastError,
               CAST(Payload AS BLOB)
        FROM {Quote(backupTableName)};
        """;

    /// <summary>Copies the legacy single-status table (Id, Status 'Processed'/…, CreatedAt, ProcessedAt, Payload).</summary>
    internal static string CopyFromLegacy(string tableName, string backupTableName) => $"""
        INSERT INTO {Quote(tableName)}
            (MessageId, Status, CreatedAtUtc, LockedUntilUtc, CompletedAtUtc, FailedAtUtc, AttemptCount, LastError, Payload)
        SELECT CAST(Id AS BLOB),
               CASE WHEN Status = 'Processed' THEN {Completed} ELSE {Pending} END,
               COALESCE(unixepoch(CreatedAt), unixepoch()),
               NULL,
               CASE WHEN ProcessedAt IS NOT NULL THEN unixepoch(ProcessedAt) ELSE NULL END,
               NULL,
               CASE WHEN Status = 'Processed' THEN 1 ELSE 0 END,
               NULL,
               CAST(Payload AS BLOB)
        FROM {Quote(backupTableName)};
        """;

    /// <summary>The version-1 index names; after a rename they belong to the backup table, which doesn't need them.</summary>
    internal static string DropVersion1Indexes(string tableName) => $"""
        DROP INDEX IF EXISTS {Quote($"IX_{tableName}_Status_CreatedAt")};
        DROP INDEX IF EXISTS {Quote($"IX_{tableName}_LockedUntil")};
        """;

    /// <summary>One statement, so the five counts are one snapshot. Each subquery's predicate matches a partial index.</summary>
    internal static string InspectCounts(string tableName)
    {
        var t = Quote(tableName);
        return $"""
            SELECT (SELECT COUNT(*) FROM {t} WHERE Status = {Pending}),
                   (SELECT COUNT(*) FROM {t} WHERE Status = {InProgress}),
                   (SELECT COUNT(*) FROM {t} WHERE Status = {Failed}),
                   (SELECT COUNT(*) FROM {t} WHERE Status = {Completed}),
                   (SELECT COUNT(*) FROM {Quote(DeferredTableName(tableName))})
            """;
    }

    /// <summary>
    /// One page (<c>$limit</c> rows) after the cursor <c>($after1, $after2)</c>. Columns: key1, key2, MessageId,
    /// CreatedAtUtc (s), DeliverAtUtc (ms), FailedAtUtc (s), AttemptCount, LastError, Payload. Active states are keyed by
    /// <c>QueueId</c>, failed by <c>(FailedAtUtc, QueueId)</c> through the failed index, deferred by <c>(DeliverAtUtc, DeferredId)</c>
    /// through the due index.
    /// </summary>
    internal static string InspectList(string tableName, QueueInspectionState state)
    {
        var t = Quote(tableName);
        return state switch
        {
            QueueInspectionState.Pending or QueueInspectionState.InProgress => $"""
                SELECT QueueId, 0, MessageId, CreatedAtUtc, NULL, NULL, AttemptCount, LastError, Payload
                  FROM {t}
                 WHERE Status = {(state == QueueInspectionState.Pending ? Pending : InProgress)} AND QueueId > $after1
                 ORDER BY QueueId
                 LIMIT $limit
                """,
            QueueInspectionState.Failed => $"""
                SELECT FailedAtUtc, QueueId, MessageId, CreatedAtUtc, NULL, FailedAtUtc, AttemptCount, LastError, Payload
                  FROM {t}
                 WHERE Status = {Failed} AND FailedAtUtc >= $since
                   AND (FailedAtUtc > $after1 OR (FailedAtUtc = $after1 AND QueueId > $after2))
                 ORDER BY FailedAtUtc, QueueId
                 LIMIT $limit
                """,
            _ => $"""
                SELECT DeliverAtUtc, DeferredId, MessageId, DeliverAtUtc / 1000, DeliverAtUtc, NULL, 0, NULL, Payload
                  FROM {Quote(DeferredTableName(tableName))}
                 WHERE DeliverAtUtc > $after1 OR (DeliverAtUtc = $after1 AND DeferredId > $after2)
                 ORDER BY DeliverAtUtc, DeferredId
                 LIMIT $limit
                """
        };
    }

    internal static string Insert(string tableName) =>
        $"INSERT INTO {Quote(tableName)} (MessageId, Status, CreatedAtUtc, AttemptCount, Payload) VALUES ($messageId, {Pending}, unixepoch(), 0, $payload)";

    /// <summary>
    /// Claims up to <c>$batchSize</c> Pending or lease-expired rows in one statement (SQLite ≥ 3.35 for RETURNING).
    /// <c>unixepoch()</c> drops the fraction of the second, so a lease gets one second more: it is never shorter than
    /// configured and less than a second longer (#324).
    /// </summary>
    internal static string Claim(string tableName)
    {
        var t = Quote(tableName);
        return $"""
            UPDATE {t}
               SET Status = {InProgress},
                   LockedUntilUtc = unixepoch() + $leaseSeconds + 1,
                   AttemptCount = AttemptCount + 1,
                   LastError = NULL,
                   FailedAtUtc = NULL
             WHERE QueueId IN (
                   SELECT QueueId FROM {t}
                    WHERE Status IN ({Pending}, {InProgress})   -- the partial index's own predicate, verbatim
                      AND (Status = {Pending} OR LockedUntilUtc <= unixepoch())
                    ORDER BY QueueId
                    LIMIT $batchSize)
            RETURNING QueueId, MessageId, Payload, AttemptCount
            """;
    }

    /// <summary>
    /// Moves one selected row back to Pending with a fresh attempt count, if it is still Failed with the listed failure
    /// time (seconds). Found through the partial failed index. <c>$legacyId</c> is the id as UTF-8 text, for rows
    /// copied from a version-1 table. <c>LastError</c> is kept until the next claim clears it.
    /// </summary>
    internal static string ReplayFailed(string tableName) => $"""
        UPDATE {Quote(tableName)}
           SET Status = {Pending}, AttemptCount = 0, FailedAtUtc = NULL, LockedUntilUtc = NULL
         WHERE Status = {Failed} AND FailedAtUtc = $failedAt AND MessageId IN ($id, $legacyId)
        """;

    /// <summary>Deletes one selected row if it is still Failed with the listed failure time; same guard as <see cref="ReplayFailed"/>.</summary>
    internal static string RemoveFailed(string tableName) => $"""
        DELETE FROM {Quote(tableName)}
         WHERE Status = {Failed} AND FailedAtUtc = $failedAt AND MessageId IN ($id, $legacyId)
        """;

    // Finalize updates. The guard (still InProgress with the attempt we claimed) stops a poller whose lease expired
    // from overwriting a row another poller has claimed since.

    internal static string MarkCompleted(string tableName) => $"""
        UPDATE {Quote(tableName)}
           SET Status = {Completed}, LockedUntilUtc = NULL, CompletedAtUtc = unixepoch(), FailedAtUtc = NULL, LastError = NULL
         WHERE QueueId = $id AND Status = {InProgress} AND AttemptCount = $attempt
        """;

    internal static string MarkFailed(string tableName) => $"""
        UPDATE {Quote(tableName)}
           SET Status = {Failed}, LockedUntilUtc = NULL, FailedAtUtc = unixepoch(), CompletedAtUtc = NULL, LastError = $error
         WHERE QueueId = $id AND Status = {InProgress} AND AttemptCount = $attempt
        """;

    /// <summary>Replaces the payload of a claimed row, with the same guard as the finalize statement (#254).</summary>
    internal static string StorePayload(string tableName) => $"""
        UPDATE {Quote(tableName)}
           SET Payload = @payload
         WHERE QueueId = @id AND Status = {InProgress} AND AttemptCount = @attempt
        """;

    /// <summary>Without an error the message was not handled (#271), so the attempt that the claim counted is taken back.</summary>
    internal static string MarkPending(string tableName) => $"""
        UPDATE {Quote(tableName)}
           SET Status = {Pending}, AttemptCount = AttemptCount - ($error IS NULL), LockedUntilUtc = NULL, LastError = $error, FailedAtUtc = NULL, CompletedAtUtc = NULL
         WHERE QueueId = $id AND Status = {InProgress} AND AttemptCount = $attempt
        """;
}
