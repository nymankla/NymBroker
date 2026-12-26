using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Queue;

namespace NymBroker.Core.Impl;

/// <summary>Health checks, passed on to <see cref="BrokerHealthChecker"/>, and access to the queue endpoints' contents.</summary>
internal sealed partial class NymBrokerImpl
{
    /// <summary>Samples the queue endpoints (<c>MonitorQueues</c>, #133); null when monitoring is off.</summary>
    internal QueueMonitor? QueueMonitor => _parts.Health.QueueMonitor;

    /// <summary>Sets the options used by <see cref="CheckHealthAsync"/> (configuration time).</summary>
    public void ConfigureHealthCheck(BrokerHealthCheckOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _parts.Health.Options = options;
    }

    /// <summary>Creates the queue monitor; its hosted service runs the samples (configuration time).</summary>
    public void EnableQueueMonitoring(QueueMonitoringOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _parts.Health.EnableQueueMonitoring(options, timeProvider);
    }

    public Task<BrokerHealthReport> CheckHealthAsync(CancellationToken ct = default) => _parts.Health.CheckAsync(Volatile.Read(ref _started), ct);

    public IQueueInspector? GetQueueInspector(string endpointName)
        => RegisteredEndpoint(endpointName) as IQueueInspector;

    public IQueueReplayer? GetQueueReplayer(string endpointName)
        => RegisteredEndpoint(endpointName) is IQueueReplayer replayer
            ? new AuditedQueueReplayer(endpointName, replayer, _logger)
            : null;

    public IQueueFailedRemover? GetQueueFailedRemover(string endpointName)
        => RegisteredEndpoint(endpointName) is IQueueFailedRemover remover
            ? new AuditedQueueFailedRemover(endpointName, remover, _logger)
            : null;

    private IEndPoint RegisteredEndpoint(string endpointName)
    {
        ArgumentException.ThrowIfNullOrEmpty(endpointName);
        return _parts.Endpoints.TryGetValue(endpointName, out var endpoint)
            ? endpoint
            : throw new InvalidOperationException($"No endpoint registered with name '{endpointName}'.");
    }
}
