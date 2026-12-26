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
    private volatile bool _loopEnded;
    private volatile bool _stopping;

    /// <summary><see cref="LeasedQueueListener.StopAsync"/>, after which an ended loop is what the health check expects.</summary>
    public async Task StopListeningAsync()
    {
        _stopping = true;
        try
        {
            await StopAsync();
            _loopEnded = false;
        }
        finally
        {
            _stopping = false;
        }
    }

    /// <inheritdoc/>
    protected override ValueTask OnLoopExitAsync()
    {
        _loopEnded = true;
        return ValueTask.CompletedTask;
    }

    protected override async Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
        => InQueueOrder(await table.FinalizeAndClaim(outcomes, ct));

    /// <summary>
    /// The batch by <see cref="QueueMessage.QueueId"/> (#197). The claims select rows in queue order, but
    /// <c>UPDATE … RETURNING</c> and <c>OUTPUT</c> return them in whatever order the plan produces (PostgreSQL's hash
    /// join gives the table's physical order). A batch already in order, the usual case, is returned as it is.
    /// </summary>
    private static IReadOnlyList<QueueMessage> InQueueOrder(IReadOnlyList<QueueMessage> batch)
    {
        for (var i = 1; i < batch.Count; i++)
        {
            if (batch[i - 1].QueueId > batch[i].QueueId)
            {
                var sorted = batch.ToArray();
                Array.Sort(sorted, static (a, b) => a.QueueId.CompareTo(b.QueueId));
                return sorted;
            }
        }
        return batch;
    }

    protected override Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct) => table.Finalize(outcomes, ct);

    protected override Task<int> PromoteDueAsync(CancellationToken ct) => table.PromoteDue(ct);

    protected override Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
        => table.DeleteFinished(status, olderThanSeconds, ct);

    /// <summary>
    /// Unhealthy when the listener has ended without being stopped (#257); otherwise runs <paramref name="probe"/> through
    /// <see cref="HealthCheckResult.FromProbeAsync"/> (5 s timeout, failures logged).
    /// </summary>
    public Task<IHealthCheckResult> CheckHealthAsync(string endpointKind, Func<CancellationToken, Task> probe, CancellationToken cancellationToken)
        => _loopEnded && !_stopping
            ? Task.FromResult(HealthCheckResult.Unhealthy($"{endpointKind} endpoint '{EndpointName}' listener stopped unexpectedly"))
            : HealthCheckResult.FromProbeAsync(endpointKind, EndpointName, Logger, probe, cancellationToken: cancellationToken);

    /// <summary><see cref="CheckHealthAsync"/> with a new connection and <c>SELECT 1</c>.</summary>
    public Task<IHealthCheckResult> SelectOneAsync(string endpointKind, Func<CancellationToken, Task<DbConnection>> open, CancellationToken cancellationToken)
        => CheckHealthAsync(endpointKind, async ct =>
        {
            await using var connection = await open(ct);
            await using var command = connection.CreateCommand();
            command.CommandText = "SELECT 1";
            _ = await command.ExecuteScalarAsync(ct);
        }, cancellationToken);
}
