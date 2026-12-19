# Benchmarks

[← Samples](samples.md) · [User guide](user-guide.md)

[`samples/NymBroker.Benchmarks`](../samples/NymBroker.Benchmarks) is a console app that measures end-to-end throughput and allocations for each endpoint and for the broker features that cost something per message: routing, wire tap, filters, transformers, message expiry, tracing, payload protection, send limits, consumer timeout / circuit breaker / rate and concurrency limits, publish/subscribe, idempotency on every store, the transactional outbox on every store and the inbox, dead-lettering, deferred posts, batching, splitting and compression. Features that do not run per message (scheduled actions, health checks, queue inspection and replay, the configuration readers) are not measured. Use it to compare transports, to see what a feature costs, and to check a change for performance regressions.

It is a throughput harness, not a BenchmarkDotNet micro-benchmark: scenarios use a fixed message count, so expect some variation between runs. The fast in-process scenarios are measured five times and report the median run; the others run once.

## Running it

From the repository root, in Release:

```bash
dotnet run -c Release --project samples/NymBroker.Benchmarks
dotnet run -c Release --project samples/NymBroker.Benchmarks -- --filter idempotent   # only scenarios containing this text
```

The scenarios that need no service always run. The Postgres, SQL Server, MySQL, Azure Service Bus, RabbitMQ and SQS scenarios run only when that service is reachable on localhost, and are reported as `skipped` otherwise. Start the ones you want first (Docker Desktop required, see [Local infrastructure](samples.md#local-infrastructure)):

```powershell
./scripts/setup-postgres.ps1
./scripts/setup-sqlserver.ps1
./scripts/setup-mysql.ps1
./scripts/setup-servicebus.ps1    # uses the queue nymbroker.bench from scripts/servicebus/Config.json
./scripts/setup-rabbitmq.ps1
./scripts/setup-sqs.ps1           # ElasticMQ; the benchmark creates its queue nymbroker-bench
```

The benchmark drops and recreates its own tables (`nymbroker_bench`, `nymbroker_bench_idempotency` and `nymbroker_bench_outbox` in PostgreSQL and MySQL, the same names under `dbo.` in SQL Server) and drains or purges its own queues (`nymbroker.bench`, `nymbroker-bench`) before each scenario, so it does not touch the samples' data.

## How a scenario is measured

For every scenario the runner:

1. Builds a fresh broker from [`benchmarksettings.json`](../samples/NymBroker.Benchmarks/benchmarksettings.json) (the Memory and File endpoints) plus the scenario's own endpoints, routes or topics, and starts it. Logging is set to `Error`, so log output does not skew the result.
2. Forces a full garbage collection and records the GC counts and the total allocated bytes.
3. Starts a stopwatch, posts (or publishes) all messages, and waits until a consumer or subscriber has signalled each one (`CompletionTracker`), with a 30 s limit — a scenario that misses it prints `[TIMEOUT]` and how many messages arrived.
4. Stops the stopwatch, reads the GC counters again and stops the broker.

So the time covers the whole round trip: serialize, send to the transport, receive, deserialize, route and dispatch to the consumer. The consumer itself does nothing but count, so the numbers show the broker's and the transport's overhead. A `drain backlog` scenario is the exception: it posts first, and the time covers only starting the broker and handling the messages.

The fast in-process scenarios finish in a few hundred milliseconds, so warm-up matters:

- Before any scenario, a full Memory scenario runs unmeasured. With only a short warm-up, the first scenarios measured ran up to twice as slow as the same scenario later in the process: GC budgets, the thread pool and the JIT-compiled broker code were still settling. The order of the Memory rows then decided which looked fastest.
- Each of them first sends unmeasured messages through its own broker (so its route, topic or transformer code is compiled), waits half a second for the optimized code, then does steps 2–4 five times and reports the median run (`InProcessWarmup` and `InProcessRuns` at the top of `Program.cs`).

The other scenarios, the transports among them, run once, but first send one unmeasured message, or one batch in a batch scenario, and wait for it. Each scenario's broker and its connections are new, and the first send opens connections and loads the transport client's types. Without it, `Postgres – batch/100`, which posts only ten batches, spent about 500 ms of its 640 ms on the first batch, and the row moved between about 1 500 and 5 000 msg/s depending on which scenarios had run before it in the process. A `drain backlog` scenario gets no warm-up, since it starts the broker inside the measurement; its backlog is posted before the stopwatch, which opens the posting connections.

## Scenarios

| Scenario | Messages | What it measures |
|---|---|---|
| Memory – direct | 50 000 | `PostAsync` to a Memory endpoint → consumer: the broker's own pipeline cost, and the row to compare the others with |
| Memory – + dashboard | 50 000 | `Memory – direct` with the [dashboard](dashboard.md)'s metric collector listening: what having the dashboard costs per message |
| Memory – 8 producers | 50 000 | The same, posted from eight tasks at once: contention |
| Memory – batch/100 | 50 000 | `PostBatchAsync` in batches of 100, without a transport that gains from it: the batch code path |
| Memory – 64 KB | 5 000 | A 64 KB message instead of a small one: how serialization scales with size |
| Memory – routed | 50 000 | A route that forwards every message to a second Memory endpoint |
| Memory – 20 routes | 50 000 | 19 routes that read the message and do not match, then one that does: the cost of evaluating conditions |
| Memory – wire tap | 50 000 | A copy of every message to a send-only endpoint with no transport |
| Memory – 2 wire taps | 50 000 | A copy to two such endpoints, sent at the same time |
| Memory – background tap | 50 000 | The copy queued and sent in the background (`SendInBackground`) |
| Input transformer | 50 000 | `PostRawAsync` of bare JSON turned into a message by an `IInputTransformer`. It skips serializing an envelope, so it can beat direct |
| Output transformer | 50 000 | A route to a send-only endpoint with an `IOutputTransformer` |
| Memory – logging filter | 50 000 | `AddMessageLoggingFilter`: the filter stage, with its Debug log switched off as in production |
| Memory – TTL check | 50 000 | `DiscardMessagesOlderThan` on every message (none is expired) |
| Memory – tracing | 50 000 | An `ActivityListener` that records every NymBroker activity, as a tracing exporter would: what tracing costs per message |
| Memory – AES-GCM | 50 000 | `ProtectPayloads` with `AesGcmPayloadProtector` on the endpoint: every payload is encrypted when posted and decrypted when received |
| Memory – send limit | 50 000 | `LimitSendsTo` with a rate and a concurrency limit far above the rate reached: the cost of the check, not of waiting |
| Consumer – timeout+breaker | 50 000 | A consumer with `Timeout` and a `CircuitBreaker` (it never fails, so the circuit stays closed) |
| Consumer – rate+concurrency | 50 000 | A consumer with `RateLimit` and `ConcurrencyLimit` far above the rate reached |
| PubSub – 3 subs | 50 000 | `PublishAsync` to a topic with three subscribers (every message is handled three times) |
| PubSub – batch/100 | 50 000 | The same with `PublishBatchAsync` in batches of 100 |
| PubSub – endpoint | 50 000 | A topic that forwards to an endpoint, consumed there |
| Idempotent – memory | 50 000 | The default in-memory duplicate check on each message |
| Idempotent – SQLite / Postgres / SqlServer / MySQL | 1 000 (MySQL 500) | A durable duplicate check on a Memory endpoint: all the time above direct is the store |
| Outbox – SQLite / Postgres / SqlServer / MySQL | 1 000 | Each message written through `IOutbox` in its own committed transaction, then sent by the dispatcher (`PollInterval` 10 ms) to a Memory endpoint and consumed: insert, commit, claim, send and delete. The SQLite outbox uses a database file (`bench-outbox.db`), since it cannot use an in-memory database |
| Inbox – SQLite | 1 000 | The SQLite idempotency store on a database file (`bench-inbox.db`), and a consumer that records each message through `IInbox` in a transaction of its own |
| Consumer fails → DLQ | 10 000 | Every consumer call throws and the message goes to the dead-letter endpoint: what a run of poison messages costs |
| Deferred – in broker | 20 000 | Deferred one second on an endpoint that cannot defer. Msg/sec mostly shows that wait; read Alloc/msg, the cost of holding a message |
| Split+Compress – direct | 200 | ~270 KB compressible messages split at 16 KB, compressed first with the default Zstandard |
| Split – no compress | 200 | The same messages split without compression |
| Split+Compress – random | 200 | ~270 KB of Base64 random data, compressed first: what `compress` costs when it gains little |
| Split+Compress – brotli, Split+brotli – random | 200 | The two compressed rows above with `BrotliCompressor` instead of the default Zstandard |
| File – direct | 100 | File endpoint: one file written and picked up per message |
| HTTP – no network | 10 000 | HTTP endpoint with a handler that answers at once: what the endpoint and `HttpClient` add per request, without a server |
| SQLite – direct / batch/100 | 1 000 | SQLite queue table (in-memory database, `BatchSize = 100`), single posts and batches of 100 |
| SQLite / Postgres / SqlServer / MySQL – 5 ms consumer, … ×8 | 400 | A consumer that waits 5 ms per message, as one doing I/O would, with `MaxConcurrentCalls` 1 and then 8 (`BatchSize` 100 on SQLite, 50 on the others), draining a backlog like the `drain backlog` rows (posting one by one would feed the queue more slowly than eight handlers empty it). Shows what parallel handling gains when the consumer, not the transport, is the limit. `Task.Delay(5)` waits about 15 ms on Windows, so read the ratio between the two rows, not the absolute numbers |
| \<SQL endpoint\> – deferred | 1 000 | `PostDeferredAsync` with a time in the past: each message goes through the deferred table and is moved to the queue. The move runs about four times a second, so short SQLite runs show that interval |
| Postgres – direct / batch/100 | 1 000 | PostgreSQL queue table with single `PostAsync`, then `PostBatchAsync` in batches of 100 |
| SqlServer – direct / batch/100 | 1 000 | SQL Server queue table, single posts and batches of 100 |
| MySQL – direct / batch/100 | 1 000 | MySQL queue table (`BatchSize = 50`), single posts and batches of 100 |
| SQS – direct / batch/100 | 1 000 | Amazon SQS API on ElasticMQ (queue `nymbroker-bench`), single posts and batches of 100 |
| RabbitMQ – direct / batch/100 | 1 000 | RabbitMQ queue with the default durable publish, single posts, then `PostBatchAsync` in batches of 100 with `BatchAckSize = 100` |
| RabbitMQ – not durable | 1 000 | Single posts with `DurablePublish = false`: what durability costs |
| \<transport\> – drain backlog | 5 000 | SQLite, Postgres, SQL Server, MySQL, RabbitMQ and SQS: the backlog is posted first, then only handling it is measured. This is the receive side, without the send side limiting it |
| ServiceBus – direct | 200 | Azure Service Bus emulator queue (`PrefetchCount = 100`). The emulator limits throughput, so this only shows that the endpoint works and what it allocates |

The database scenarios use `PollInterval = TimeSpan.Zero`, so they show drain speed rather than polling delay. The message counts are constants at the top of `Program.cs`; raise them for steadier numbers on fast transports.

## Reading the results

The run ends with a table like this (the numbers depend entirely on your machine and Docker setup):

```
Scenario                        Msg/sec     Elapsed   Gen0   Gen1   Gen2     Alloc/msg
──────────────────────────────────────────────────────────────────────────────────────
Memory – direct                 ...         ... ms    ...    ...    ...      ... KB/msg
...
```

| Column | Meaning |
|---|---|
| Msg/sec | Messages divided by elapsed time. For `PubSub – 3 subs` it counts messages published, not deliveries |
| Elapsed | Wall-clock time from the first post until the last message was handled |
| Gen0 / Gen1 / Gen2 | Garbage collections of each generation during the scenario. Gen2 collections are the expensive ones |
| Alloc/msg | Bytes allocated by the whole process per message (broker, transport client and benchmark) |

Things to keep in mind when comparing:

- **In-process scenarios** show the broker's ceiling. The difference from `Memory – direct` is the cost of that feature. A route costs more than most, because every message goes through two Memory endpoints and is deserialized twice. Apart from `Input transformer`, if a feature looks *faster* than direct, the run was noisy, so run it again with fewer background processes.
- **Database and broker scenarios** are bound by the transport — durable commits and network round trips — not by NymBroker. Docker Desktop adds latency, so a native or production server is usually faster. The `batch/100` rows show what `PostBatchAsync` gains over one `PostAsync` per message; see [Sending messages](sending-messages.md). A `direct` row is usually limited by sending: compare it with `drain backlog` to see how fast the transport can be read.
- **Split scenarios** compare compression on and off, and Brotli with Zstandard. On a compressible payload, compression usually means fewer parts and fewer bytes on the wire, at some CPU cost. On random data it costs far more time and gains little, so pass `compress: false` for data that is already compressed or encrypted.
- Compare runs on the same machine, in Release, with the same services running. Close other heavy processes.

### Example run on .NET 11

One full run of the benchmark at release 0.34.0 (December 2026), on mains power: a laptop with an Intel Core Ultra 7 165H (22 logical cores, 64 GB RAM) on Windows 11 Enterprise, .NET SDK 11.0.101, with every service in Docker Desktop (engine 29.4.3) on the same machine. Use it to see the order of magnitude and the relations between rows, not as a target for your own hardware. A single run of a transport scenario can differ from the next by tens of percent; the in-process rows, the median of five runs, vary less.

```
Scenario                        Msg/sec     Elapsed   Gen0   Gen1   Gen2     Alloc/msg
──────────────────────────────────────────────────────────────────────────────────────
Memory – direct                 400 000      125 ms     12     11      0    3,0 KB/msg
Memory – + dashboard            396 825      126 ms     12     11      0    3,0 KB/msg
Memory – 8 producers            287 356      174 ms     12      6      0    3,2 KB/msg
Memory – batch/100              396 825      126 ms     11      6      0    2,8 KB/msg
Memory – 64 KB                   14 534      344 ms     80     54     24  258,9 KB/msg
Memory – routed                 267 379      187 ms     22     11      0    5,3 KB/msg
Memory – 20 routes              236 966      211 ms     22     11      0    5,3 KB/msg
Memory – wire tap               352 112      142 ms     12     11      0    3,0 KB/msg
Memory – 2 wire taps            370 370      135 ms     12     11      0    3,1 KB/msg
Memory – background tap         233 644      214 ms     12     11      0    3,0 KB/msg
Input transformer               454 545      110 ms      8      1      0    2,1 KB/msg
Output transformer              185 185      270 ms     17     16      0    4,3 KB/msg
Memory – logging filter         362 318      138 ms     12     11      0    3,0 KB/msg
Memory – TTL check              349 650      143 ms     12     11      0    2,9 KB/msg
Memory – tracing                251 256      199 ms     20     18      0    4,9 KB/msg
Memory – AES-GCM                263 157      190 ms     45      3      0   10,0 KB/msg
Memory – send limit             349 650      143 ms     12     11      0    3,0 KB/msg
Consumer – timeout+breaker      301 204      166 ms     13     12      0    3,3 KB/msg
Consumer – rate+concurrency     260 416      192 ms     11     10      0    2,9 KB/msg
PubSub – 3 subs                 378 787      132 ms      8      0      0    2,2 KB/msg
PubSub – batch/100              373 134      134 ms      8      0      0    2,2 KB/msg
PubSub – endpoint               304 878      164 ms     17      3      0    4,4 KB/msg
Idempotent – memory             240 384      208 ms     13      2      0    3,2 KB/msg
Idempotent – SQLite              25 641       39 ms      0      0      0    6,3 KB/msg
Consumer fails → DLQ             46 296      216 ms     11      5      0   14,3 KB/msg
Deferred – in broker             17 021    1 175 ms      7      4      1    4,3 KB/msg
Outbox – SQLite                     607    1 645 ms      0      0      0    9,0 KB/msg
Inbox – SQLite                      602    1 660 ms      0      0      0    8,9 KB/msg
Split+Compress – direct           2 272       88 ms     82     82     82    3,2 MB/msg
Split – no compress                 461      433 ms     94     64     48    4,8 MB/msg
Split+Compress – random             228      874 ms    123     80     59    8,1 MB/msg
Split+Compress – brotli           1 036      193 ms     35     35     35    3,2 MB/msg
Split+brotli – random               183    1 091 ms    108     60     42    8,0 MB/msg
File   – direct                   1 666       60 ms      0      0      0   15,1 KB/msg
HTTP – no network               144 927       69 ms      2      0      0    3,3 KB/msg
SQLite – direct                  62 500       16 ms      0      0      0    4,1 KB/msg
SQLite – batch/100               83 333       12 ms      0      0      0    4,0 KB/msg
SQLite – drain backlog          119 047       42 ms      1      0      0    3,1 KB/msg
SQLite – deferred                43 478       23 ms      0      0      0    4,2 KB/msg
SQLite – 5 ms consumer               64    6 239 ms      0      0      0    4,8 KB/msg
SQLite – 5 ms consumer ×8           490      816 ms      0      0      0    5,1 KB/msg
Postgres – direct                   666    1 501 ms      1      0      0   13,0 KB/msg
Postgres – batch/100             13 513       74 ms      0      0      0    3,4 KB/msg
Postgres – drain backlog         16 949      295 ms      1      0      0    2,8 KB/msg
Postgres – deferred                 597    1 674 ms      0      0      0    7,4 KB/msg
Postgres – 5 ms consumer             63    6 294 ms      0      0      0    4,6 KB/msg
Postgres – 5 ms consumer ×8         419      953 ms      0      0      0    4,9 KB/msg
Idempotent – Postgres               369    2 708 ms      0      0      0   10,8 KB/msg
Outbox – Postgres                   475    2 104 ms      0      0      0   10,1 KB/msg
SqlServer – direct                  284    3 512 ms      1      0      0   14,5 KB/msg
SqlServer – batch/100             7 142      140 ms      0      0      0    4,7 KB/msg
SqlServer – drain backlog         8 849      565 ms      1      0      0    3,7 KB/msg
SqlServer – deferred                398    2 511 ms      0      0      0   10,5 KB/msg
SqlServer – 5 ms consumer            63    6 331 ms      0      0      0    5,5 KB/msg
SqlServer – 5 ms consumer ×8         404      989 ms      0      0      0    5,8 KB/msg
Idempotent – SqlServer              202    4 944 ms      1      0      0   13,3 KB/msg
Outbox – SqlServer                  235    4 242 ms      1      0      0   13,9 KB/msg
MySQL – direct                      227    4 405 ms      1      0      0   20,0 KB/msg
MySQL – batch/100                 3 144      318 ms      0      0      0    4,7 KB/msg
MySQL – drain backlog             5 995      834 ms      1      0      0    3,2 KB/msg
MySQL – deferred                    250    3 985 ms      1      0      0   13,3 KB/msg
MySQL – 5 ms consumer                63    6 347 ms      0      0      0    5,1 KB/msg
MySQL – 5 ms consumer ×8            433      923 ms      0      0      0    5,6 KB/msg
Idempotent – MySQL                  140    3 567 ms      0      0      0   18,1 KB/msg
Outbox – MySQL                      155    6 432 ms      1      0      0   20,0 KB/msg
ServiceBus – direct                  60    3 292 ms      0      0      0   21,7 KB/msg
RabbitMQ – direct                   744    1 344 ms      0      0      0    5,2 KB/msg
RabbitMQ – batch/100             25 000       40 ms      0      0      0    4,6 KB/msg
RabbitMQ – not durable           30 303       33 ms      0      0      0    4,1 KB/msg
RabbitMQ – drain backlog         36 496      137 ms      1      0      0    3,3 KB/msg
SQS – direct                        662    1 509 ms      4      0      0   49,5 KB/msg
SQS – batch/100                   2 624      381 ms      1      0      0   12,4 KB/msg
SQS – drain backlog               3 322    1 505 ms      3      0      0    8,6 KB/msg
```

What it shows:

- **The broker's own cost** is a few microseconds and about 3 KB per message (`Memory – direct`); a route adds a second endpoint hop and deserialization (5.3 KB).
- **Zstandard** (`ZstandardCompressor`, the default since 0.26) handled split ~270 KB messages about twice as fast as Brotli (2 272 against 1 036 msg/s), at the same allocation but with more garbage collections. On random data the gain is smaller (228 against 183), and `compress: false` is still the better choice there. See [Large messages](sending-messages.md#large-messages-split-and-compress).
- **`MaxConcurrentCalls = 8`** multiplied the throughput of a consumer that waits 5 ms per message by about 7 (SQLite 64 → 490, PostgreSQL 63 → 419 msg/s, and the same on SQL Server and MySQL).
- **Transports** are limited by the server, not by NymBroker: batching (`batch/100`) is 14–34 times faster than one durable post per message on PostgreSQL, SQL Server, MySQL and RabbitMQ, and about 4 times on SQS, whose batch call takes at most 10 messages. Reading a backlog (`drain backlog`) is faster still. The Service Bus emulator caps its row.
- **The outbox** costs a committed transaction per message, plus the dispatcher's claim, send and delete: on PostgreSQL, SQL Server and MySQL its row is about 70–85 % of that database's `direct` row (475 against 666 msg/s on PostgreSQL). On SQLite the commit to a file dominates, and the outbox and inbox rows (about 600 msg/s) are far below the in-memory `SQLite – direct`.

### Latency and failures (`--latency`)

```bash
dotnet run -c Release --project samples/NymBroker.Benchmarks -- --latency
```

This adds a second table built from the broker's own [metrics](observability.md#metrics). A `MeterListener` on the `NymBroker` and `NymBroker.Resilience` meters is active only during the measured runs, so warm-up is left out. For the in-process scenarios the figures come from the median run:

| Column | From | Meaning |
|---|---|---|
| Proc p50 / p99 | `nymbroker.message.processing.duration` | Time the broker spends on one message after the transport delivered it: decode, filters, routing and the consumer. It does not include the transport |
| Age p99 | `nymbroker.message.age` | Time from posting to the start of processing, which is how long messages waited in the transport. A high age next to a low processing time means the receive side of the transport is the bottleneck, not the broker |
| Failed / Retries | `nymbroker.messages.failed`, `nymbroker.retries` | Should be 0; if not, the run's throughput is not meaningful |

The listener runs a callback for every measurement, so `Msg/sec` is lower with `--latency`. Compare throughput only between runs without it. With `PublishAsync`, subscribers are called inline, so the PubSub rows show an age close to zero.

## Adding a scenario

Add a call to `RunAsync` in `Program.cs`. Its optional parameters cover most cases: `configureBuilder` to register endpoints, topics or routes (`b => b.AddRoute<T>(r => r.To("X"))`), `usePubSub` with `signalsPerMessage`, `messageFactory` for a different payload, `splitThresholdBytes` / `compress`, `postBatchSize` to post with `PostBatchAsync`, `producers` for several posting tasks, `bareInput` to post raw JSON, `consumerFails` to make the consumer throw, `deferBy` to post deferred, `drainBacklog` to measure only the receive side, `consumerDelay` for a consumer that waits per message, `consumerOptions` for the consumer's `ConsumerOptions` (timeout, circuit breaker, limits), `consumerWork` for work the consumer does per message (the inbox scenario), `post` to send each message another way (the outbox scenarios, through `RunOutboxAsync`), `tracing` to record activities, `dashboard` to run the dashboard's collector, and `runs` / `warmup` for a median of several runs after a warm-up (use them for fast in-process scenarios). `AddSink` adds a send-only endpoint with no transport, which can signal the tracker. Messages are handled by `BenchmarkConsumer` (or the `BenchmarkSubscriber*` classes for topics), which signal the tracker. Hosted services the scenario registers (the dashboard's collector, the outbox dispatcher) are started after the broker and stopped before it, as the host would. For an external service, add an availability check and a cleanup step like the existing Postgres, SQL Server, MySQL, Service Bus, RabbitMQ and SQS helpers, so the scenario is skipped when the service is not running.
