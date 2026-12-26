---
name: nymbroker-resilience
description: Protect NymBroker consumers and downstream systems — consumer timeout, circuit breaker (hold messages during an outage instead of dead-lettering them), rate and concurrency limits per consumer or per destination endpoint (LimitSendsTo), RetryOnFailure, MaxConcurrentCalls, and the standalone RetryPolicy / CircuitBreaker for your own calls. Use when the user has a slow, flaky, hanging or rate-limited downstream (API, SMS/email provider, payment gateway, database), gets 429s, sees good messages dead-lettered during an outage, wants throttling, backpressure, timeouts, a circuit breaker, retries or Polly-like behaviour in a NymBroker app.
---

# Resilience for consumers and downstream calls

All options are in namespace `NymBroker.Core.Resilience` (core package, no extra dependency) and **off by default**. Don't add Polly or hand-written retry/sleep loops around consumers; use these.

Needs NymBroker 0.27.0 or later (timeout, breaker, limits). Docs: https://github.com/nymankla/NymBroker/blob/master/docs/resilience.md · sample: https://github.com/nymankla/NymBroker/tree/master/samples/NymBroker.ResilienceSample

## 1. Match the problem to the tool

| Symptom | Use |
|---|---|
| A consumer call sometimes hangs and blocks the queue | `ConsumerOptions.Timeout` |
| A downstream outage dead-letters good messages (retries used up in minutes) | `ConsumerOptions.CircuitBreaker` — holds messages while open |
| Downstream answers 429 / has a quota (N calls per second) | `RateLimit` on the consumer, or `LimitSendsTo(endpoint)` for sends |
| Downstream copes with only a few parallel calls | `ConcurrencyLimit` |
| Failures that can never succeed (validation, business rule) waste retries | `AddConsumer<T>(o => o.RetryOnFailure = false)` → dead-lettered at once |
| SQL queue throughput too low for I/O-bound consumers | Endpoint `MaxConcurrentCalls` (with `BatchSize`) |
| Your own call to an API inside a consumer needs retry/breaker | `RetryPolicy` / `CircuitBreaker` directly |
| You know *when* downstream is free again | `PostDeferredAsync` instead of waiting |

Read the consumer, its endpoint registration and its transport before choosing; ask the user for the downstream's limits (calls per second, max parallel calls, typical latency) if they aren't in the code.

## 2. Consumer options

```csharp
using NymBroker.Core.Resilience;

builder.Services.AddNymBroker()
    .AddSqlServerEndPoint("Payments", paymentsSettings)
    .AddConsumer<ChargeCardConsumer>(o =>
    {
        o.Timeout = TimeSpan.FromSeconds(30);              // per call; at most 1 day
        o.CircuitBreaker = new CircuitBreakerOptions
        {
            FailureRatio      = 0.5,                       // defaults shown
            MinimumThroughput = 10,
            SamplingDuration  = TimeSpan.FromSeconds(30),
            BreakDuration     = TimeSpan.FromSeconds(30),
            ShouldHandle      = ex => ex is HttpRequestException or TimeoutException   // default: every exception
        };
        o.RateLimit = new RateLimitOptions { PermitsPerPeriod = 5, Period = TimeSpan.FromSeconds(1) };   // Burst defaults to PermitsPerPeriod
        o.ConcurrencyLimit = 2;
    })
    .Build();
```

The options apply to every message type of the consumer. Registering the same consumer twice with different options throws. Checks run in this order: circuit breaker → concurrency → rate → the call within its timeout.

**Timeout.** The consumer's token is cancelled and the broker stops waiting; the message fails like any exception (retried, or dead-lettered with reason `ConsumerTimedOut`). The consumer keeps running in the background if it ignores the token, so **pass `ct` to every call** and make the consumer idempotent — it may finish after the retry started. When the broker stops, a consumer with a timeout gets 5 seconds after its token is cancelled to finish or clean up, then is abandoned and its message may be redelivered (newer than 0.34.0; before, the stop waited for the timeout).

**Circuit breaker.** When open, the broker **holds** the message (the listener waits) instead of failing it, so nothing is dead-lettered or counted against the transport's retries. After `BreakDuration` one trial message decides. Consequences to tell the user:

- Other message types on the same endpoint wait too. Give a fragile consumer its own endpoint/queue if that matters.
- A held message is still leased/locked: keep `BreakDuration` **below** half of the SQL `LeaseTimeout` (5 min), Service Bus lock, SQS visibility timeout or RabbitMQ `consumer_timeout`, and below the idempotency store's claim lease.
- An open circuit does **not** make the health check unhealthy (by design). Watch the metric or `Describe()` / the dashboard instead.

**Rate and concurrency limits.** Over the limit a message **waits, never fails**. They are per process: 3 instances × 50/s = 150/s, so divide by the instance count. The messages must get through the limit within the lease:

| Transport | Keep roughly |
|---|---|
| SQL queue tables | `MaxConcurrentCalls` / rate < half of `LeaseTimeout` (5 min); messages not started by then go back to the queue |
| RabbitMQ | `PrefetchCount` / rate < `consumer_timeout` (30 min) |
| Azure Service Bus | `MaxConcurrentCalls` / rate < `MaxAutoLockRenewalDuration`; keep `PrefetchCount` low |
| Amazon SQS | `MaxNumberOfMessages` / rate < visibility timeout |

Lower `BatchSize` / `PrefetchCount` when the rate is low.

## 3. Limit what the broker sends to an endpoint

For a destination (typically an HTTP endpoint) — covers posts, batches, routes, topics, wire taps, dead letters, deferred and outbox sends:

```csharp
.AddHttpEndPoint("PartnerApi", httpSettings)
.LimitSendsTo("PartnerApi", o =>
{
    o.RateLimit = new RateLimitOptions { PermitsPerPeriod = 50, Burst = 10 };
    o.ConcurrencyLimit = 4;
})
```

Once per endpoint; `Build()` throws if the endpoint isn't registered. `PostAsync` returns later instead of failing; a routed message holds its source message. Endpoint sends have no timeout or breaker — put a consumer in front if you need those.

## 4. Your own calls

```csharp
private static readonly RetryPolicy Retry = new(new RetryOptions
{
    MaxRetryAttempts = 3, Delay = TimeSpan.FromMilliseconds(200),
    BackoffType = RetryBackoffType.Exponential, UseJitter = true,
    ShouldHandle = ex => ex is HttpRequestException
});
private static readonly CircuitBreaker Breaker = new(new CircuitBreakerOptions { MinimumThroughput = 5 });

// The delegates return ValueTask / ValueTask<T>: wrap a Task-returning call in an async lambda.
var rate = await Retry.ExecuteAsync(token => Breaker.ExecuteAsync(async t => await rates.GetAsync(currency, t), token), ct);
```

Call the breaker inside the retry so each attempt is counted. Build them once and reuse (thread-safe). A standalone breaker **fails fast** with `BrokenCircuitException` while open (unlike the consumer option, which holds). Prefer the consumer options when the whole consumer depends on the downstream: a thrown exception from an inner retry still counts as a consumer failure.

## 5. Observe

Meter `NymBroker.Resilience`: `nymbroker.consumer.timeouts`, `nymbroker.circuit_breaker.state_changes` / `.held` / `.rejected`, `nymbroker.throttle.waits`, `nymbroker.throttle.wait.duration`, `nymbroker.retries`. Breaker state changes are logged (opened at `Warning`). `INymBroker.Describe()` and the dashboard show circuit state and limits. Wire metrics up with **nymbroker-observability**.

## 6. Finish

`dotnet build`. For tests, pass a fake `TimeProvider` (`CircuitBreakerOptions.TimeProvider`, `RetryOptions.TimeProvider`) or `Delay = TimeSpan.Zero` instead of waiting real time. Tell the user the chosen values, the per-process caveat for limits, and the lease constraint for their transport.
