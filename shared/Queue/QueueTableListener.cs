using System.Data.Common;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;

namespace NymBroker.Shared;

/// <summary>The data access a queue-table endpoint gives <see cref="QueueTableListener"/>: one delegate per operation.</summary>
/// <param name="FinalizeAndClaim">Writes the outcomes (may be empty) and claims the next batch, ideally in one transaction.</param>
/// <param name="Finalize">Writes the outcomes without claiming (once, when the loop stops).</param>
/// <param name="PromoteDue">Makes due deferred rows claimable; returns how many.</param>
/// <param name="DeleteFinished">Deletes one batch of old Completed or Failed rows; returns how many.</param>
/// <param name="StorePayload">Writes the message's payload over the one in its row, if this claim still holds the row.</param>
internal sealed record QueueTableOperations(
    Func<IReadOnlyList<QueueMessageOutcome>, CancellationToken, Task<IReadOnlyList<QueueMessage>>> FinalizeAndClaim,
    Func<IReadOnlyList<QueueMessageOutcome>, CancellationToken, Task> Finalize,
    Func<CancellationToken, Task<int>> PromoteDue,
    Func<QueueMessageStatus, int, CancellationToken, Task<int>> DeleteFinished,
    Func<QueueMessage, CancellationToken, Task> StorePayload);

/// <summary>
/// The shared queue loop (<see cref="LeasedQueueListener"/>) over one endpoint's table, for the four SQL endpoints (#145):
/// each passes its operations instead of declaring a listener class that forwards them. An endpoint with an idle wait of
/// its own (PostgreSQL's NOTIFY) derives from this one.
/// </summary>
internal class QueueTableListener(string endpointName, ILeasedQueueSettings settings, ILogger logger, QueueTableOperations table)
    : LeasedQueueListener(endpointName, settings, logger)
{
    private IReadOnlyList<QueueMessage> _claimed = [];   // only the loop uses it
    private volatile LoopState _state;
    private readonly Lock _startLock = new();   // makes the check of _disposed and the start one step for a dispose
    private bool _disposed;
    private readonly ListenerHandlers _handlers = new(endpointName, logger);

    private enum LoopState
    {
        /// <summary>Running, or not started: nothing to report.</summary>
        Expected,
        /// <summary>The loop ended without <see cref="StopListeningAsync"/>.</summary>
        EndedUnexpectedly,
        /// <summary><see cref="StopListeningAsync"/> is ending the loop.</summary>
        Stopping
    }

    /// <summary><see cref="LeasedQueueListener.StopAsync"/>, after which an ended loop is what the health check expects.
    /// In a handler of this endpoint it returns after 3 seconds at the latest, and the stop goes on in the background.</summary>
    public Task StopListeningAsync() => _handlers.StopAsync(StopAndWaitAsync);

    private async Task StopAndWaitAsync()
    {
        _state = LoopState.Stopping;
        try
        {
            await StopAsync();
        }
        finally
        {
            // Also when it throws: it has ended the loop by then. Only from Stopping: another stop may have finished first,
            // and a listener started since may have ended unexpectedly.
            Interlocked.CompareExchange(ref _state, LoopState.Expected, LoopState.Stopping);
        }
    }

    /// <summary><see cref="LeasedQueueListener.Start"/>, but throws once the endpoint is being disposed: nothing would stop the listener.</summary>
    /// <param name="endpoint">The endpoint, for the exception.</param>
    public Task StartListeningAsync(IEndPoint endpoint, Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        lock (_startLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, endpoint);
            Start(_handlers.Mark(handler), ct);
        }
        return Task.CompletedTask;
    }

    /// <summary>
    /// <see cref="StopListeningAsync"/> for the endpoint's <c>DisposeAsync</c>, but always waits for the handlers: the cleanup that
    /// follows closes what they use. A failure is logged as well as thrown, because one in that cleanup would replace it.
    /// </summary>
    public async Task StopForDisposeAsync()
    {
        lock (_startLock) _disposed = true;
        try
        {
            await StopAndWaitAsync();
        }
        catch (Exception ex)
        {
            Logger.LogError(ex, "Stopping endpoint '{Name}' failed while it was being disposed", EndpointName);
            throw;
        }
    }

    /// <summary>Sealed so a subclass can't leave out the state change; it overrides <see cref="ReleaseLoopResourcesAsync"/>.</summary>
    protected sealed override ValueTask OnLoopExitAsync()
    {
        // Only from Expected: a loop that ends while stopping ends as asked.
        Interlocked.CompareExchange(ref _state, LoopState.EndedUnexpectedly, LoopState.Expected);
        return ReleaseLoopResourcesAsync();
    }

    /// <summary>Called once when the loop ends: releases what only the loop used. Default: nothing.</summary>
    protected virtual ValueTask ReleaseLoopResourcesAsync() => ValueTask.CompletedTask;

    protected override async Task<IReadOnlyList<QueueMessage>> FinalizeAndClaimAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        await StoreReplacedPayloadsAsync(outcomes, ct);
        return _claimed = InQueueOrder(await table.FinalizeAndClaim(outcomes, ct));
    }

    /// <summary>
    /// Writes the payloads the listener replaced (<see cref="QueueMessageOutcome.Failed"/>: the whole of a split message
    /// instead of its last part, #254) before the outcomes. A statement of its own, so the finalize statement that every
    /// batch runs stays as it is. If it fails, for example because the message is over the server's packet size, the row
    /// is still marked Failed, with the part.
    /// </summary>
    private async Task StoreReplacedPayloadsAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        foreach (var outcome in outcomes)
        {
            if (outcome.Status != QueueMessageStatus.Failed || !IsReplaced(outcome.Message)) continue;
            try
            {
                await table.StorePayload(outcome.Message, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                Logger.LogError(ex, "The whole split message of failed message {MessageId} on endpoint '{Name}' could not be stored; the row keeps only its last part and can't be replayed",
                    outcome.Message.MessageId, EndpointName);
            }
        }
    }

    private bool IsReplaced(QueueMessage message)
        => _claimed.FirstOrDefault(m => m.QueueId == message.QueueId) is { } claimed && !ReferenceEquals(claimed.Payload, message.Payload);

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

    protected override async Task FinalizeAsync(IReadOnlyList<QueueMessageOutcome> outcomes, CancellationToken ct)
    {
        await StoreReplacedPayloadsAsync(outcomes, ct);
        await table.Finalize(outcomes, ct);
    }

    protected override Task<int> PromoteDueAsync(CancellationToken ct) => table.PromoteDue(ct);

    protected override Task<int> DeleteFinishedAsync(QueueMessageStatus status, int olderThanSeconds, CancellationToken ct)
        => table.DeleteFinished(status, olderThanSeconds, ct);

    /// <summary>
    /// Unhealthy when the listener has ended without being stopped (#257); otherwise runs <paramref name="probe"/> through
    /// <see cref="HealthCheckResult.FromProbeAsync"/> (5 s timeout, failures logged).
    /// </summary>
    public Task<IHealthCheckResult> CheckHealthAsync(string endpointKind, Func<CancellationToken, Task> probe, CancellationToken cancellationToken)
        => _state == LoopState.EndedUnexpectedly
            ? Task.FromResult(HealthCheckResult.Unhealthy($"{endpointKind} endpoint '{EndpointName}' listener stopped unexpectedly"))
            : HealthCheckResult.FromProbeAsync(endpointKind, EndpointName, Logger, probe, cancellationToken: cancellationToken);

    /// <summary>Runs an endpoint's <c>StorePayload</c> statement, which has the parameters <c>@id</c>, <c>@attempt</c> and <c>@payload</c>.</summary>
    public static async Task StorePayloadAsync(DbConnection connection, string sql, QueueMessage message, CancellationToken ct)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        AddParameter(command, "@id", message.QueueId);
        AddParameter(command, "@attempt", message.AttemptCount);
        AddParameter(command, "@payload", message.Payload);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static void AddParameter(DbCommand command, string name, object value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value;
        command.Parameters.Add(parameter);
    }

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
