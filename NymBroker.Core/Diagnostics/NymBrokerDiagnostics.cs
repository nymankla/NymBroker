using System.Diagnostics.Metrics;

namespace NymBroker.Core.Diagnostics;

public static class NymBrokerDiagnostics
{
    public const string InstrumentationName = "NymBroker";

    private static readonly Meter Meter = new(InstrumentationName);

    internal static readonly Counter<long> MessagesReceived =
        Meter.CreateCounter<long>("nymbroker.messages.received", "{message}");

    internal static readonly Counter<long> MessagesFailed =
        Meter.CreateCounter<long>("nymbroker.messages.failed", "{message}");

    internal static readonly Counter<long> MessagesDeadLettered =
        Meter.CreateCounter<long>("nymbroker.messages.dead_lettered", "{message}");

    // Tags are bounded to config-time names and message types; never add message or payload identifiers.
    internal static readonly Counter<long> MessagesRouted =
        Meter.CreateCounter<long>("nymbroker.messages.routed", "{message}");

    internal static readonly Counter<long> MessagesConsumed =
        Meter.CreateCounter<long>("nymbroker.messages.consumed", "{message}");

    /// <summary>Duplicates dropped by the idempotent receiver; tag <c>source</c>.</summary>
    internal static readonly Counter<long> MessagesDuplicate =
        Meter.CreateCounter<long>("nymbroker.messages.duplicates", "{message}",
            "Duplicate messages dropped by the idempotent receiver.");

    /// <summary>Failed queue messages moved back to pending by <see cref="INymBroker.GetQueueReplayer"/>; tag <c>endpoint</c>.</summary>
    internal static readonly Counter<long> MessagesReplayed =
        Meter.CreateCounter<long>("nymbroker.messages.replayed", "{message}",
            "Failed queue messages replayed by an operator.");

    /// <summary>Failed queue messages deleted through <see cref="INymBroker.GetQueueFailedRemover"/>; tag <c>endpoint</c>.</summary>
    internal static readonly Counter<long> MessagesRemoved =
        Meter.CreateCounter<long>("nymbroker.messages.removed", "{message}",
            "Failed queue messages removed by an operator.");

    /// <summary>Copies a background wire tap dropped because its queue was full; tag <c>endpoint</c>.</summary>
    internal static readonly Counter<long> WireTapDropped =
        Meter.CreateCounter<long>("nymbroker.wiretap.dropped", "{message}",
            "Copies a background wire tap dropped because it could not keep up.");

    internal static readonly Histogram<double> ProcessingDuration =
        Meter.CreateHistogram<double>("nymbroker.message.processing.duration", "ms");

    /// <summary>Time from envelope creation to processing; tag <c>source</c>. Rises with the backlog.</summary>
    internal static readonly Histogram<double> MessageAge =
        Meter.CreateHistogram<double>("nymbroker.message.age", "s",
            "Time from envelope creation to processing.");

    // Health checks (recorded on every INymBroker.CheckHealthAsync call, e.g. each /health probe).
    // Tag values are bounded: status / reason are fixed sets, endpoint names are config-time names.

    /// <summary>One per check; tag <c>status</c> = healthy | degraded | unhealthy.</summary>
    internal static readonly Counter<long> HealthChecks =
        Meter.CreateCounter<long>("nymbroker.health.checks", "{check}",
            "Broker health checks, by aggregate status.");

    /// <summary>One per unhealthy endpoint per check; tags <c>endpoint</c>, <c>critical</c>, <c>reason</c> = unhealthy | timeout | error.</summary>
    internal static readonly Counter<long> HealthEndpointFailures =
        Meter.CreateCounter<long>("nymbroker.health.endpoint.failures", "{check}",
            "Endpoints reported unhealthy by a broker health check.");

    /// <summary>Aggregate status of the latest check: 0 = healthy, 1 = degraded, 2 = unhealthy.</summary>
    internal static readonly Gauge<int> HealthStatus =
        Meter.CreateGauge<int>("nymbroker.health.status", null,
            "Latest broker health status: 0 healthy, 1 degraded, 2 unhealthy.");

    /// <summary>Per endpoint, from the latest check: 1 = healthy, 0 = not; tags <c>endpoint</c>, <c>critical</c>.</summary>
    internal static readonly Gauge<int> HealthEndpointHealthy =
        Meter.CreateGauge<int>("nymbroker.health.endpoint.healthy", null,
            "Latest health of each endpoint: 1 healthy, 0 unhealthy.");

    // Queue gauges (#133): only with MonitorQueues, read from the last sample, never from the database at collection time.

    /// <summary>Messages per queue endpoint and state; tags <c>endpoint</c>, <c>state</c> = pending | in_progress | deferred | failed.</summary>
    internal static readonly ObservableGauge<long> QueueMessages =
        Meter.CreateObservableGauge("nymbroker.queue.messages", Endpoint.Queue.QueueMonitor.ObserveMessages, "{message}",
            "Messages in each queue endpoint, by state, from the latest MonitorQueues sample.");

    /// <summary>Age of the oldest pending (since posted) and failed (since it failed) message; tags <c>endpoint</c>, <c>state</c> = pending | failed.</summary>
    internal static readonly ObservableGauge<double> QueueOldestMessageAge =
        Meter.CreateObservableGauge("nymbroker.queue.oldest_message.age", Endpoint.Queue.QueueMonitor.ObserveOldestAge, "s",
            "Age of the oldest pending and failed message in each queue endpoint, from the latest MonitorQueues sample.");
}
