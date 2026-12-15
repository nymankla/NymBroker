using System.Collections.Concurrent;
using System.Diagnostics;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using Microsoft.Extensions.Logging;

namespace NymBroker.Core.Impl;

internal sealed partial class NymBrokerImpl
{
    internal const string BrokerNotRunningMessage = "Broker is not running";

    private BrokerHealthCheckOptions _healthCheckOptions = new();

    /// <summary>Samples the queue endpoints (<c>MonitorQueues</c>, #133); null when monitoring is off.</summary>
    internal Endpoint.Queue.QueueMonitor? QueueMonitor { get; private set; }

    /// <summary>Sets the options used by <see cref="CheckHealthAsync"/> (configuration time).</summary>
    public void ConfigureHealthCheck(BrokerHealthCheckOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _healthCheckOptions = options;
    }

    /// <summary>Creates the queue monitor; its hosted service runs the samples (configuration time).</summary>
    public void EnableQueueMonitoring(Endpoint.Queue.QueueMonitoringOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        QueueMonitor = new Endpoint.Queue.QueueMonitor(options, () => _endpoints, () => _deadLetterEndpoint, _logger, timeProvider);
    }

    public async Task<BrokerHealthReport> CheckHealthAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var options = _healthCheckOptions;
        var total = Stopwatch.StartNew();
        var started = Volatile.Read(ref _started);

        var checks = StartEndpointChecks(options);
        await WaitForChecksAsync(checks, options.Timeout, ct).ConfigureAwait(false);

        var results = checks.Select(check => ApplyDeadLetterThreshold(ResultOrTimeout(check, options, total.Elapsed))).ToList();
        var endpoints = results.Select(static r => r.Health).ToList();

        var (status, summary) = Aggregate(started, endpoints);
        var report = new BrokerHealthReport(status, started, endpoints, total.Elapsed, summary);
        RecordHealthMetrics(status, results);

        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.LogDebug("Broker health check: {Status} in {Duration} ms ({Summary})",
                status.ToString(), total.Elapsed.TotalMilliseconds, summary ?? "all healthy");

        return report;
    }

    /// <summary>An endpoint's health and, only when it is unhealthy, the <c>reason</c> tag of the failure metric.</summary>
    private sealed record CheckedEndpoint(EndpointHealth Health, string? FailureReason = null);

    /// <summary>One endpoint's running check, with what is needed to report it if it doesn't finish in time.</summary>
    private sealed record EndpointCheck(string Name, EndpointMode Mode, Task<CheckedEndpoint> Task);

    // Each endpoint's latest check. A check that outlives its timeout keeps running; the next health check reports on it
    // instead of starting another, so an endpoint whose check hangs holds at most one task, not one per probe (#140).
    // Callers share a running check, so it has no caller's token: one that gives up must not fail it for the others (#160).
    private readonly ConcurrentDictionary<string, Task<CheckedEndpoint>> _runningChecks = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Starts every endpoint's check in parallel, ordered by name, so the total time is about the slowest one. Task.Run
    /// keeps a HealthCheckAsync that blocks before its first await from holding up the caller and the other checks.
    /// </summary>
    private List<EndpointCheck> StartEndpointChecks(BrokerHealthCheckOptions options)
        => _endpoints.OrderBy(kvp => kvp.Key, StringComparer.OrdinalIgnoreCase)
            .Select(kvp =>
            {
                var (name, endpoint) = (kvp.Key, kvp.Value);
                var mode = SafeMode(name, endpoint);
                return new EndpointCheck(name, mode, StartOrJoinCheck(name, endpoint, mode, options.IsCritical(name)));
            })
            .ToList();

    /// <summary>The endpoint's check still running from an earlier health check, or a new one.</summary>
    private Task<CheckedEndpoint> StartOrJoinCheck(string name, IEndPoint endpoint, EndpointMode mode, bool critical)
    {
        Task<CheckedEndpoint> Start() => Task.Run(() => CheckEndpointAsync(name, endpoint, mode, critical), CancellationToken.None);
        return _runningChecks.AddOrUpdate(name, _ => Start(), (_, running) => running.IsCompleted ? Start() : running);
    }

    /// <summary>Waits until every check has finished or the timeout has passed; only the caller's cancellation throws.</summary>
    private static async Task WaitForChecksAsync(List<EndpointCheck> checks, TimeSpan timeout, CancellationToken ct)
    {
        if (checks.Count == 0) return;

        using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var all = Task.WhenAll(checks.Select(c => c.Task));
        var delay = Task.Delay(timeout, delayCts.Token);
        await Task.WhenAny(all, delay).ConfigureAwait(false);
        await delayCts.CancelAsync().ConfigureAwait(false);   // stop the timer when the checks won
        ct.ThrowIfCancellationRequested();
    }

    /// <summary>The check's result, or Unhealthy "timed out" if it is still running (it finishes in the background; CheckEndpointAsync never throws).</summary>
    private CheckedEndpoint ResultOrTimeout(EndpointCheck check, BrokerHealthCheckOptions options, TimeSpan elapsed)
    {
        if (check.Task.IsCompletedSuccessfully)
            return check.Task.Result;

        _logger.LogWarning("Health check of endpoint '{Name}' did not answer within {Timeout}", check.Name, options.Timeout);
        return new CheckedEndpoint(new EndpointHealth(check.Name, BrokerHealthStatus.Unhealthy, $"Health check timed out after {options.Timeout}",
            check.Mode, elapsed, options.IsCritical(check.Name)), HealthFailureTimeout);
    }

    /// <summary>
    /// A reachable endpoint over its dead-letter threshold becomes Degraded: monitoring should see the backlog, but a
    /// restart can't fix it, so it never makes the broker Unhealthy.
    /// </summary>
    private CheckedEndpoint ApplyDeadLetterThreshold(CheckedEndpoint result)
        => result.Health.IsHealthy && QueueMonitor?.DeadLetterBreach(result.Health.Name) is { } breach
            ? result with { Health = result.Health with { Status = BrokerHealthStatus.Degraded, Message = breach } }
            : result;

    public Endpoint.Queue.IQueueInspector? GetQueueInspector(string endpointName)
        => RegisteredEndpoint(endpointName) as Endpoint.Queue.IQueueInspector;

    public Endpoint.Queue.IQueueReplayer? GetQueueReplayer(string endpointName)
        => RegisteredEndpoint(endpointName) is Endpoint.Queue.IQueueReplayer replayer
            ? new Endpoint.Queue.AuditedQueueReplayer(endpointName, replayer, _logger)
            : null;

    public Endpoint.Queue.IQueueFailedRemover? GetQueueFailedRemover(string endpointName)
        => RegisteredEndpoint(endpointName) is Endpoint.Queue.IQueueFailedRemover remover
            ? new Endpoint.Queue.AuditedQueueFailedRemover(endpointName, remover, _logger)
            : null;

    private IEndPoint RegisteredEndpoint(string endpointName)
    {
        ArgumentException.ThrowIfNullOrEmpty(endpointName);
        return _endpoints.TryGetValue(endpointName, out var endpoint)
            ? endpoint
            : throw new InvalidOperationException($"No endpoint registered with name '{endpointName}'.");
    }

    // Values of the "reason" tag on nymbroker.health.endpoint.failures.
    internal const string HealthFailureUnhealthy = "unhealthy";
    internal const string HealthFailureTimeout = "timeout";
    internal const string HealthFailureError = "error";

    /// <summary>Checks one endpoint; never throws.</summary>
    private async Task<CheckedEndpoint> CheckEndpointAsync(string name, IEndPoint endpoint, EndpointMode mode, bool critical)
    {
        var sw = Stopwatch.StartNew();
        CheckedEndpoint Unhealthy(string? message, string reason)
            => new(new EndpointHealth(name, BrokerHealthStatus.Unhealthy, message, mode, sw.Elapsed, critical), reason);

        try
        {
            var result = await endpoint.HealthCheckAsync(CancellationToken.None).ConfigureAwait(false);
            if (result is null) return Unhealthy("Health check returned no result", HealthFailureError);
            return result.IsHealthy
                ? new CheckedEndpoint(new EndpointHealth(name, BrokerHealthStatus.Healthy, result.Message, mode, sw.Elapsed, critical))
                : Unhealthy(result.Message, HealthFailureUnhealthy);
        }
        catch (Exception ex)
        {
            // A health check should not throw; report it instead of failing the whole check.
            _logger.LogWarning(ex, "Health check of endpoint '{Name}' threw", name);
            return Unhealthy(ex.Message, HealthFailureError);
        }
    }

    /// <summary>Records the health metrics (counters for alerting on rates, gauges for the latest state).</summary>
    private static void RecordHealthMetrics(BrokerHealthStatus status, List<CheckedEndpoint> results)
    {
        NymBrokerDiagnostics.HealthChecks.Add(1, new KeyValuePair<string, object?>("status", StatusTag(status)));
        NymBrokerDiagnostics.HealthStatus.Record((int)status);

        foreach (var (endpoint, failureReason) in results)
        {
            var endpointTag = new KeyValuePair<string, object?>("endpoint", endpoint.Name);
            var criticalTag = new KeyValuePair<string, object?>("critical", endpoint.IsCritical);

            // A Degraded endpoint (over its dead-letter threshold) is reachable: it has no failure reason and counts as healthy here.
            NymBrokerDiagnostics.HealthEndpointHealthy.Record(failureReason is null ? 1 : 0, endpointTag, criticalTag);
            if (failureReason is not null)
                NymBrokerDiagnostics.HealthEndpointFailures.Add(1, endpointTag, criticalTag,
                    new KeyValuePair<string, object?>("reason", failureReason));
        }
    }

    private static string StatusTag(BrokerHealthStatus status) => status switch
    {
        BrokerHealthStatus.Healthy => "healthy",
        BrokerHealthStatus.Degraded => "degraded",
        _ => "unhealthy"
    };

    private EndpointMode SafeMode(string name, IEndPoint endpoint)
    {
        try
        {
            return endpoint.Mode;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Reading the mode of endpoint '{Name}' threw", name);
            return EndpointMode.ReadWrite;
        }
    }

    internal static (BrokerHealthStatus Status, string? Message) Aggregate(bool brokerStarted, IReadOnlyList<EndpointHealth> endpoints)
    {
        var failedCritical = Names(endpoints, e => e.Status == BrokerHealthStatus.Unhealthy && e.IsCritical);
        var failedNonCritical = Names(endpoints, e => e.Status == BrokerHealthStatus.Unhealthy && !e.IsCritical);
        var degraded = Names(endpoints, e => e.Status == BrokerHealthStatus.Degraded);

        var parts = new[]
        {
            brokerStarted ? null : BrokerNotRunningMessage,
            Listed("Unhealthy endpoints", failedCritical),
            Listed("Unhealthy non-critical endpoints", failedNonCritical),
            Listed("Endpoints over their dead-letter threshold", degraded)
        }.OfType<string>().ToList();

        var status = !brokerStarted || failedCritical.Count > 0 ? BrokerHealthStatus.Unhealthy
            : failedNonCritical.Count + degraded.Count > 0 ? BrokerHealthStatus.Degraded
            : BrokerHealthStatus.Healthy;

        return (status, parts.Count == 0 ? null : string.Join("; ", parts));
    }

    private static List<string> Names(IReadOnlyList<EndpointHealth> endpoints, Func<EndpointHealth, bool> predicate)
        => endpoints.Where(predicate).Select(e => e.Name).ToList();

    private static string? Listed(string label, List<string> names)
        => names.Count == 0 ? null : $"{label}: {string.Join(", ", names)}";
}
