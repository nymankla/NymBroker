using System.Data.Common;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;

namespace NymBroker.Shared;

/// <summary>The data access a queue-table endpoint gives <see cref="QueueTableListener"/>: one delegate per operation.</summary>
/// <param name="FinalizeAndClaim">Writes the outcomes (may be empty) and claims the next batch, ideally in one transaction.</param>
/// <param name="Finalize">Writes the outcomes without claiming (once, when the loop stops).</param>
/// <param name="PromoteDue">Makes due deferred rows claimable; returns how many.</param>
/// <param name="DeleteFinished">Deletes one batch of old Completed or Failed rows; returns how many.</param>
internal sealed record QueueTableOperations(
    Func<IReadOnlyList<QueueMessageOutcome>, CancellationToken, Task<IReadOnlyList<QueueMessage>>> FinalizeAndClaim,
    Func<IReadOnlyList<QueueMessageOutcome>, CancellationToken, Task> Finalize,
    Func<CancellationToken, Task<int>> PromoteDue,
    Func<QueueMessageStatus, int, CancellationToken, Task<int>> DeleteFinished);

/// <summary>
/// The shared queue loop (<see cref="LeasedQueueListener"/>) over one endpoint's table, for the four SQL endpoints (#145):
/// each passes its operations instead of declaring a listener class that forwards them. An endpoint with an idle wait of
/// its own (PostgreSQL's NOTIFY) derives from this one.
/// </summary>
internal class QueueTableListener(string endpointName, ILeasedQueueSettings settings, ILogger logger, QueueTableOperations table)
    : LeasedQueueListener(endpointName, settings, logger)
{
    protected override Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
        => table.FinalizeAndClaim(outcomes, ct);

    protected override Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct) => table.Finalize(outcomes, ct);

    protected override Task<int> PromoteDueAsync(CancellationToken ct) => table.PromoteDue(ct);

    protected override Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
        => table.DeleteFinished(status, olderThanSeconds, ct);
}

/// <summary>The connectivity probe the server-database queue endpoints share.</summary>
internal static class QueueHealth
{
    /// <summary>Opens a connection and runs <c>SELECT 1</c> through <see cref="HealthCheckResult.FromProbeAsync"/> (5 s timeout, failures logged).</summary>
    public static Task<IHealthCheckResult> SelectOneAsync(string endpointKind, string endpointName, ILogger logger,
        Func<CancellationToken, Task<DbConnection>> open, CancellationToken cancellationToken)
        => HealthCheckResult.FromProbeAsync(endpointKind, endpointName, logger, async ct =>
        {
            await using var connection = await open(ct);
            await using var command = connection.CreateCommand();
            command.CommandText = "SELECT 1";
            _ = await command.ExecuteScalarAsync(ct);
        }, cancellationToken: cancellationToken);
}
