using System.Data;
using System.Data.Common;
using NymBroker.Core.Idempotency;

namespace NymBroker.Shared;

/// <summary>
/// The idempotency table's statements. Parameters: <c>@id</c> (all), <c>@ttlSeconds</c> (Complete),
/// <c>@batchSize</c> (DeleteExpired). The claim is the dialect's: its shape differs per database.
/// </summary>
internal sealed record IdempotencyStatements(string Complete, string Release, string DeleteExpired);

/// <summary>How one database stores a message id and claims it.</summary>
internal abstract class IdempotencyDialect(IdempotencyStatements sql)
{
    // The outcome codes a one-statement claim returns (SQL Server, PostgreSQL).
    internal const int ClaimedCode = 0;
    internal const int DuplicateCode = 1;
    internal const int InProgressCode = 2;
    internal const int UnknownStatusCode = 3;   // not negative: the SQL would get the culture's minus sign

    // The status column, the same in every database.
    internal const int InProgressStatus = 1;
    internal const int CompletedStatus = 2;

    public IdempotencyStatements Sql { get; } = sql;

    /// <summary>The message id as the table holds it: <c>uuid</c>, <c>UNIQUEIDENTIFIER</c>, <c>BINARY(16)</c> or text.</summary>
    public abstract (DbType Type, object Value) Id(Guid messageId);

    /// <summary>Claims the id with a lease of <paramref name="leaseSeconds"/> on <paramref name="connection"/>.</summary>
    public abstract Task<IdempotencyClaimResult> ClaimAsync(DbConnection connection, Guid messageId, int leaseSeconds, CancellationToken ct);

    /// <summary>Runs DeleteExpired and returns the rows deleted: the affected-row count, unless the SQL selects it.</summary>
    public virtual async Task<int> DeleteBatchAsync(DbCommand command, CancellationToken ct) => await command.ExecuteNonQueryAsync(ct);

    /// <summary>A command with <c>@id</c> bound.</summary>
    public DbCommand Command(DbConnection connection, string sql, Guid messageId, DbTransaction? transaction = null)
    {
        var command = StoreCommand.Create(connection, sql, transaction);
        var (type, value) = Id(messageId);
        StoreCommand.Add(command, "@id", type, value);
        return command;
    }

    /// <summary>
    /// The result of a one-statement claim that returns <see cref="ClaimedCode"/>, <see cref="DuplicateCode"/> or
    /// <see cref="InProgressCode"/>. No row: the conflicting row vanished in between, so the transport retries (InProgress).
    /// Any other code is a bug in the claim's SQL; read as InProgress, it would be retried without an error that says why.
    /// </summary>
    public static IdempotencyClaimResult FromCode(object? code) => code switch
    {
        null or DBNull => IdempotencyClaimResult.InProgress,
        _ => Convert.ToInt32(code, System.Globalization.CultureInfo.InvariantCulture) switch
        {
            ClaimedCode => IdempotencyClaimResult.Claimed,
            DuplicateCode => IdempotencyClaimResult.Duplicate,
            InProgressCode => IdempotencyClaimResult.InProgress,
            UnknownStatusCode => throw UnknownStatus("a status"),
            var unknown => throw new InvalidOperationException($"The idempotency claim returned the unknown code {unknown}.")
        }
    };

    /// <summary>
    /// The result of a claim that was refused, from the status in the live row. Any other status was written by a newer
    /// version or by hand; read as InProgress, the message would be retried without an error that says why (#326).
    /// </summary>
    protected static IdempotencyClaimResult FromStatus(long status) => status switch
    {
        InProgressStatus => IdempotencyClaimResult.InProgress,
        CompletedStatus => IdempotencyClaimResult.Duplicate,
        _ => throw UnknownStatus($"the status {status}")
    };

    private static InvalidOperationException UnknownStatus(string status)
        => new($"The message's row in the idempotency table has {status} that this version of NymBroker does not know.");
}

/// <summary>
/// What every database <see cref="IIdempotencyStore"/> does, whichever database it uses (#143): claim, complete, release,
/// delete expired rows, and complete in the caller's transaction (<see cref="IInbox"/>). Each package supplies its SQL,
/// a dialect, how it opens its own connection and how it creates the table.
/// </summary>
/// <param name="open">Opens the store's own connection.</param>
/// <param name="ensureSchema">Creates the table if needed (and allowed); runs before every operation, cheap once done.</param>
internal sealed class IdempotencyStoreCore<TConnection>(
    IdempotencyDialect dialect,
    ExpiringStoreTimes times,
    Func<CancellationToken, Task<StoreConnection>> open,
    Func<CancellationToken, Task> ensureSchema) where TConnection : DbConnection
{
    public async ValueTask<IdempotencyClaimResult> TryClaimAsync(Guid messageId, CancellationToken ct)
    {
        await ensureSchema(ct);
        await using var connection = await open(ct);
        return await dialect.ClaimAsync(connection.Connection, messageId, times.LeaseSeconds, ct);
    }

    public async ValueTask CompleteAsync(Guid messageId, CancellationToken ct)
    {
        await ensureSchema(ct);
        await using var connection = await open(ct);
        await using var command = dialect.Command(connection.Connection, dialect.Sql.Complete, messageId);
        StoreCommand.Add(command, "@ttlSeconds", DbType.Int32, times.TtlSeconds);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Runs Complete on the caller's connection, in the caller's transaction.</summary>
    public async Task CompleteInTransactionAsync(Guid messageId, DbTransaction transaction, CancellationToken ct)
    {
        await ensureSchema(ct);
        await TransactionalCompletion.ExecuteAsync<TConnection>(transaction, dialect.Sql.Complete, dialect.Id(messageId), times.TtlSeconds, ct);
    }

    public async ValueTask ReleaseAsync(Guid messageId, CancellationToken ct)
    {
        await ensureSchema(ct);
        await using var connection = await open(ct);
        await using var command = dialect.Command(connection.Connection, dialect.Sql.Release, messageId);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Deletes expired rows in batches until one comes back short; returns the number deleted.</summary>
    public async Task<int> DeleteExpiredAsync(CancellationToken ct)
    {
        await ensureSchema(ct);
        return await ExpiringStore.DeleteAllAsync(DeleteBatchAsync, times.CleanupBatchSize, ct);
    }

    private async Task<int> DeleteBatchAsync(CancellationToken ct)
    {
        await using var connection = await open(ct);
        await using var command = StoreCommand.Create(connection.Connection, dialect.Sql.DeleteExpired);
        StoreCommand.Add(command, "@batchSize", DbType.Int32, times.CleanupBatchSize);
        return await dialect.DeleteBatchAsync(command, ct);
    }
}

/// <summary>The settings values the core uses, in the units the SQL takes.</summary>
internal readonly record struct ExpiringStoreTimes(int LeaseSeconds, int TtlSeconds, int CleanupBatchSize);
