using System.Security.Cryptography;
using System.Text;
using NymBroker.Core.Idempotency;
using NymBroker.Shared;

namespace NymBroker.Idempotency.Postgres;

internal static class PostgresIdempotencySql
{
    internal const short InProgress = IdempotencyDialect.InProgressStatus;
    internal const short Completed = IdempotencyDialect.CompletedStatus;

    internal static string QuoteQualifiedIdentifier(string identifier) => PostgresIdentifier.QuoteQualified(identifier);

    internal static string QuoteSimpleIdentifier(string identifier) => PostgresIdentifier.QuoteSimple(identifier);

    internal static string CreateSchema(string tableName)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        var readableName = string.Concat(tableName.Select(ch => ch is >= 'a' and <= 'z' or >= 'A' and <= 'Z' or >= '0' and <= '9' or '_' ? ch : '_'));
        var suffix = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(tableName)))[..12].ToLowerInvariant();
        var indexName = $"ix_{readableName[..Math.Min(readableName.Length, 38)]}_{suffix}_expires";

        // @lockKey: serializes concurrent creators (run inside a transaction; see PostgresIdempotencyStore.CreateSchemaAsync).
        return $"""
            SELECT pg_advisory_xact_lock(hashtext(@lockKey));
            CREATE TABLE IF NOT EXISTS {table} (
                message_id     UUID        PRIMARY KEY,
                status         SMALLINT    NOT NULL CHECK (status IN ({InProgress}, {Completed})),
                expires_at_utc TIMESTAMPTZ NOT NULL,
                created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS {QuoteSimpleIdentifier(indexName)} ON {table}(expires_at_utc);
            """;
    }

    // Claim outcomes, the single column the Claim statement returns (IdempotencyDialect.FromCode).
    private const int ClaimedResult = IdempotencyDialect.ClaimedCode;
    private const int DuplicateResult = IdempotencyDialect.DuplicateCode;
    private const int InProgressResult = IdempotencyDialect.InProgressCode;

    /// <summary>The result of a claim, from the column the Claim statement returns.</summary>
    internal static IdempotencyClaimResult ClaimResult(object? code) => IdempotencyDialect.FromCode(code);

    /// <summary>
    /// Claims in one statement (#150): the upsert takes a new or expired row; when it takes nothing, the live row's status
    /// says Duplicate or InProgress. No row at all: the conflicting row is not visible to this statement yet (committed
    /// after it started) or vanished in between, so the caller treats it as InProgress and the transport retries.
    /// </summary>
    internal static string Claim(string tableName)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        return $"""
            WITH claimed AS (
                INSERT INTO {table} AS target_row
                    (message_id, status, expires_at_utc, created_at_utc)
                VALUES
                    (@id, {InProgress}, NOW() + (@leaseSeconds * INTERVAL '1 second'), NOW())
                ON CONFLICT (message_id) DO UPDATE
                    SET status = {InProgress},
                        expires_at_utc = NOW() + (@leaseSeconds * INTERVAL '1 second')
                    WHERE target_row.expires_at_utc <= NOW()
                RETURNING {ClaimedResult} AS outcome
            )
            SELECT outcome FROM claimed
            UNION ALL
            SELECT CASE status WHEN {Completed} THEN {DuplicateResult} WHEN {InProgress} THEN {InProgressResult} ELSE {IdempotencyDialect.UnknownStatusCode} END
            FROM {table}
            WHERE message_id = @id AND expires_at_utc > NOW() AND NOT EXISTS (SELECT 1 FROM claimed)
            LIMIT 1;
            """;
    }

    internal static string Complete(string tableName)
    {
        var table = QuoteQualifiedIdentifier(tableName);
        return $"""
            INSERT INTO {table}
                (message_id, status, expires_at_utc, created_at_utc)
            VALUES
                (@id, {Completed}, NOW() + (@ttlSeconds * INTERVAL '1 second'), NOW())
            ON CONFLICT (message_id) DO UPDATE
                SET status = {Completed},
                    expires_at_utc = NOW() + (@ttlSeconds * INTERVAL '1 second')
            """;
    }

    internal static string Release(string tableName)
        => $"""
            DELETE FROM {QuoteQualifiedIdentifier(tableName)}
            WHERE message_id = @id AND status = {InProgress}
            """;

    internal static string DeleteExpired(string tableName)
        => $"""
            DELETE FROM {QuoteQualifiedIdentifier(tableName)}
            WHERE ctid IN (
                SELECT ctid FROM {QuoteQualifiedIdentifier(tableName)}
                WHERE expires_at_utc < NOW()
                LIMIT @batchSize
            )
            """;
}
