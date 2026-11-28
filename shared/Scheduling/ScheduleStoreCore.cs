using System.Data;
using System.Data.Common;
using NymBroker.Core.Scheduling;

namespace NymBroker.Shared;

/// <summary>The schedule table's statements. Parameters: <c>@name</c> (both), plus the dialect's claim parameters.</summary>
internal sealed record ScheduleStatements(string GetLastRun, string Claim);

/// <summary>How one database binds a schedule name and occurrence, and reads the last run and the claim.</summary>
internal abstract class ScheduleDialect(ScheduleStatements sql)
{
    public ScheduleStatements Sql { get; } = sql;

    public virtual void AddName(DbCommand command, string name) => StoreCommand.Add(command, "@name", DbType.String, name);

    /// <summary>Binds <c>@occurrence</c> (and any other parameter the Claim statement needs).</summary>
    public abstract void AddClaimParameters(DbCommand command, DateTimeOffset occurrence);

    /// <summary>The GetLastRun value: a UTC <see cref="DateTime"/> by default; null when the action never ran.</summary>
    public virtual DateTimeOffset? ReadLastRun(object? value)
        => value is DateTime lastRun ? new DateTimeOffset(DateTime.SpecifyKind(lastRun, DateTimeKind.Utc)) : null;

    /// <summary>Runs Claim: true when this call took the occurrence. By default the statement returns a row only then.</summary>
    public virtual async Task<bool> ClaimAsync(DbCommand command, CancellationToken ct)
        => await command.ExecuteScalarAsync(ct) is not (null or DBNull);
}

/// <summary>
/// What every database <see cref="IScheduleStore"/> does, whichever database it uses (#144): read a named action's last
/// run, and claim one occurrence so it runs once per cluster. Each package supplies its SQL, a dialect, how it opens its
/// own connection and how it creates the table.
/// </summary>
/// <param name="open">Opens the store's own connection.</param>
/// <param name="ensureSchema">Creates the table if needed (and allowed); runs before every operation, cheap once done.</param>
internal sealed class ScheduleStoreCore(
    ScheduleDialect dialect,
    Func<CancellationToken, Task<StoreConnection>> open,
    Func<CancellationToken, Task> ensureSchema)
{
    public async ValueTask<DateTimeOffset?> GetLastRunAsync(string name, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(name);
        await ensureSchema(ct);
        await using var connection = await open(ct);
        await using var command = StoreCommand.Create(connection.Connection, dialect.Sql.GetLastRun);
        dialect.AddName(command, name);
        return dialect.ReadLastRun(await command.ExecuteScalarAsync(ct));
    }

    public async ValueTask<bool> TryClaimAsync(string name, DateTimeOffset occurrence, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(name);
        await ensureSchema(ct);
        await using var connection = await open(ct);
        await using var command = StoreCommand.Create(connection.Connection, dialect.Sql.Claim);
        dialect.AddName(command, name);
        dialect.AddClaimParameters(command, occurrence);
        return await dialect.ClaimAsync(command, ct);
    }
}
