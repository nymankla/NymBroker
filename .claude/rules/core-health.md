---
paths:
  - "NymBroker.Core/Endpoint/HealthCheck/**"
  - "NymBroker.Core/Endpoint/Queue/QueueMonitor*.cs"
  - "NymBroker.Core/DI/NymBrokerHealthCheck.cs"
  - "NymBroker.Core/DI/QueueMonitorService.cs"
  - "NymBroker.Core/Impl/BrokerHealthChecker.cs"
  - "NymBroker.Core/Impl/NymBrokerImpl.HealthCheck.cs"
  - "NymBroker.Core/Factory/NymBrokerBuilder.Monitoring.cs"
  - "NymBroker.Core/Factory/BuildValidator.cs"
  - "NymBroker.Core/Factory/BrokerServices.cs"
---

## Health check (`BrokerHealthChecker`, #259; `NymBrokerImpl.HealthCheck.cs` passes calls on)

Queue monitoring (#133, `Endpoint/Queue/QueueMonitor.cs`, `DI/QueueMonitorService.cs`):
- **Sampling.** `MonitorQueues(o => …)` → `EnableQueueMonitoring` creates the internal `QueueMonitor`; `QueueMonitorService` (registered after the broker's hosted service) runs `RunAsync`. A sample is taken at once, then on a `PeriodicTimer` with the monitor's `TimeProvider`. `SampleAsync` asks every `IQueueInspector` endpoint for its counts, plus `GetMessagesAsync(state, limit: 1)` for a non-empty pending or failed state. The oldest failed message uses `FailedAt`. A failure → `LogWarning`, and that endpoint is left out of the new `FrozenDictionary` of samples.
- **Gauges.** The observable gauges in `NymBrokerDiagnostics` read every *published* monitor: `Publish()` adds it to a static `ImmutableList` until disposed, so several brokers in one process each report their own. Ages are computed when the gauge is read.
- **Health.** `ApplyDeadLetterThreshold` turns a *healthy* endpoint over its threshold (`DeadLetterBreach`) into `Degraded`; on the broker's dead-letter endpoint, dead letters are its Active + Failed messages, elsewhere its Failed ones. `Aggregate` counts Degraded endpoints like non-critical unhealthy ones (broker Degraded). The endpoint-healthy gauge records them as 1, and `health.endpoint.failures` doesn't count them.

`CheckHealthAsync` runs every endpoint's `HealthCheckAsync` in parallel (wrapped in `Task.Run`, so a `HealthCheckAsync` that blocks before its first await cannot hold up the caller), waits up to `BrokerHealthCheckOptions.Timeout` (10 s; a late endpoint → `Unhealthy` "timed out", its task left running; `_runningChecks` keeps it, and the next health check reports on it instead of starting another, #140; because callers share it, it runs without any caller's token, #160), never throws except caller cancellation. Broker not started or a critical endpoint unhealthy → `Unhealthy`; only non-critical ones → `Degraded`. `.ConfigureHealthCheck(o => o.NonCritical("Audit"))` (`Build()` throws for unknown names). `services.AddHealthChecks().AddNymBroker(...)` registers `NymBrokerHealthCheck`. `IEndPoint.HealthCheckAsync` is required (#140); the sync `HealthCheck()` is an `[Obsolete]` default that waits for it, and `FromProbe` is obsolete. Endpoints that contact a server implement `HealthCheckAsync` with `HealthCheckResult.FromProbeAsync(kind, name, logger, probe, cancellationToken: ct)` (5 s timeout; caller cancellation propagates). The built-in endpoints keep a public `[Obsolete]` `HealthCheck()` for source compatibility. Metrics: `nymbroker.health.checks`, `nymbroker.health.endpoint.failures`, gauges `nymbroker.health.status`, `nymbroker.health.endpoint.healthy`.
