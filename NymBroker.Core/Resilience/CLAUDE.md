# NymBroker.Core/Resilience

Loaded with [../CLAUDE.md](../CLAUDE.md) when working under `Resilience/`.

## Resilience (`Resilience/`)

`CircuitBreaker` (closed/open/half-open, 10-bucket rolling window, one half-open trial whose end completes a `TaskCompletionSource` that waiters await; state changes outside the lock raise the internal `StateChanged` and the metric): public `ExecuteAsync` fails fast with `BrokenCircuitException`; the broker uses the internal `WaitForPermitAsync` / `Record*`. `TokenBucket` is a GCRA reservation queue (each caller reserves the next slot under a lock and waits on `Task.Delay` with the options' `TimeProvider`; FIFO without a waiter list; a cancelled reservation is given back only when it is still the latest). Instruments of the `NymBroker.Resilience` meter are in `ResilienceDiagnostics`. `RetryPolicy(new RetryOptions { … })`, one per endpoint, `ExecuteAsync(token => …, ct)`; constant/exponential backoff with optional jitter; default `ShouldHandle` retries everything except `OperationCanceledException`; `OnRetry` should log. Meter name `RetryPolicy.InstrumentationName` stays `"NymBroker.Resilience"` for compatibility. Options: [docs/resilience.md](../../docs/resilience.md).
