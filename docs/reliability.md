# Reliability

[← User guide](user-guide.md)

This page explains what happens when handling fails, where failed messages end up, and the tools for expiry, auditing and duplicates. Which endpoints can redeliver at all, when each one settles a message, and what a crash or shutdown means for it are in [Delivery guarantees](delivery-guarantees.md).

## The processing pipeline

```mermaid
flowchart LR
    A["Received bytes"] --> C["Deserialize<br/>(or input transformer)"]
    C --> B["Wire taps<br/>(original bytes)"]
    B --> D["Expiry check<br/>(TTL)"]
    D --> E["Filters"]
    E --> S["Reassemble split<br/>messages"]
    S --> I["Duplicate check<br/>(idempotent receiver)"]
    I --> F["Routes · topics · consumer"]
    F --> G["Result to the endpoint:<br/>Completed · Retry · DeadLetter"]
```

Deserialization happens first to recover trace context, but the wire tap receives the original bytes before a decode failure or input-transformer result is acted on. Subsequent steps can end processing early: an undecodable or expired message is dead-lettered, a filter can drop a message, and a failing consumer can cause a retry.

## Success, retry, dead letter

After processing, the broker gives the source endpoint one of three results, and the endpoint settles the message with its transport:

| Result | When | What the transport does |
|---|---|---|
| **Completed** | handled successfully, or intentionally dropped (filtered, duplicate, no consumer) | ack / complete / mark the row Completed |
| **Retry** | for example, a consumer, route destination or topic failure on a native-dead-letter source, or a failed post to the dead-letter endpoint | redeliver if the transport supports it; apply its retry limit |
| **DeadLetter** | for example, undecodable or expired bytes on a native-dead-letter source, or a consumer registered with `RetryOnFailure = false` throwing there | dead-letter immediately, with the reason |

```mermaid
flowchart TD
    F["Consumer threw"] --> N{"Does the source endpoint<br/>have its own dead-letter queue?<br/>(UseNativeDeadLetter)"}
    N -- "yes: RabbitMQ, Service Bus,<br/>SQLite, PostgreSQL, SQL Server, MySQL" --> R["Retry → transport redelivers"]
    R --> L{"retry limit<br/>reached?"}
    L -- no --> AGAIN["processed again"]
    L -- yes --> NDL["transport's dead-letter queue<br/>(DLX, Service Bus DLQ, Failed row)"]
    N -- "no: Memory, File, Amazon SQS,<br/>or UseNativeDeadLetter = false" --> BDL["broker posts it to the<br/>WithDeadLetterEndpoint endpoint<br/>and completes the original"]
```

### Per endpoint

| Endpoint | Retry | Dead letter | Retry limit |
|---|---|---|---|
| SQLite, PostgreSQL, SQL Server, MySQL | row back to `Pending` | row `Failed`, reason in the error column | `MaxRetryCount` (default 5) |
| RabbitMQ | nack with requeue | nack without requeue → the queue's dead-letter exchange, if configured | one redelivery (`RejectRedeliveredFailures`) |
| Azure Service Bus | abandon | the queue's / subscription's dead-letter queue, with reason and description | the entity's `MaxDeliveryCount` |
| Amazon SQS | visible again after `RetryDelay` (when the broker returns Retry, for example because the dead-letter post failed; consumer, route and topic failures go to the dead-letter endpoint) | broker dead-letter endpoint; messages redelivered too often go to the queue's redrive dead-letter queue | the redrive policy's `maxReceiveCount` ([SQS notes](endpoints-and-configuration.md#amazon-sqs-notes)) |
| Memory, File | — (cannot redeliver) | broker dead-letter endpoint | none: failures go straight to the dead-letter endpoint |

Set `UseNativeDeadLetter = false` on a RabbitMQ, Service Bus or SQL endpoint to send consumer, route and topic failures to the broker's dead-letter endpoint instead of retrying them through the transport. This does not disable every retry: a failed dead-letter post or a filter that throws, for example, still returns `Retry` to the source transport.

If the post to the dead-letter endpoint itself fails, the broker returns **Retry** instead of completing the message, so a transport that can redeliver keeps it. Memory and File cannot redeliver, so they log the loss. A type-based `PublishAsync` throws to the caller.

### A message with several destinations

Every route's and topic's condition is checked before the first copy is sent. If one throws, nothing is sent and the message is dead-lettered with reason `RouteConditionFailed`: **DeadLetter** on a native-dead-letter source, otherwise a copy to the dead-letter endpoint. A retry would only throw again. The same goes for a payload that can't be read as the type a matching topic's subscribers take, with reason `PayloadDeserializationFailed`.

Then the matching routes are sent one after the other, in the order they were added, and the matching topics after them. A destination that fails doesn't stop the others: every route, and every endpoint and subscriber of a topic, gets its copy. Once all were tried, the message is settled once, by the first failure, as a consumer failure is:

- On a native-dead-letter source the result is **Retry**. The redelivery sends to every matching route and topic again, so a destination that already received the message receives it again.
- On any other source, one copy goes to the dead-letter endpoint, with reason `RouteDeliveryFailed` or `TopicDeliveryFailed`, however many destinations failed.

Before 0.36 the first failed route stopped the message: the remaining routes, the topics and the consumer were skipped, and every source got **Retry**, which Memory and File can't redeliver. Each failed topic also posted its own dead-letter copy. Up to 0.36.0 a topic endpoint that failed stopped that topic's later endpoints and its subscribers.

Either way delivery is at least once, so destinations that can receive a message more than once should deduplicate on the message id, for example with an [idempotent receiver](#duplicate-detection).

### No retry for one consumer

Some failures are not worth retrying: invalid data, a business rule that rejects the message. Register that consumer with `RetryOnFailure = false` and a message whose consumer throws is dead-lettered at once (reason `ConsumerFailed`), without redelivery:

```csharp
services.AddNymBroker()
    .AddSqlServerEndPoint("Orders", ordersSettings)
    .AddConsumer<OrderConsumer>(o => o.RetryOnFailure = false)
    .Build();
```

- From an endpoint with its own dead-letter queue the broker returns **DeadLetter** instead of **Retry**: a `Failed` row, the dead-letter exchange, the Service Bus dead-letter queue.
- From Memory, File, Amazon SQS or an endpoint with `UseNativeDeadLetter = false` nothing changes: those failures already go straight to the broker's dead-letter endpoint.
- The option applies to every message type the consumer handles, and only to the consumer. Route and topic failures follow the source endpoint's normal settlement policy.
- Unlike `UseNativeDeadLetter = false`, which changes settlement for consumer, route and topic failures from that endpoint, this is per consumer, and the message stays in the transport's own dead-letter queue.

### Timeout and circuit breaker for one consumer

`AddConsumer<T>(o => { o.Timeout = …; o.CircuitBreaker = new CircuitBreakerOptions { … }; })` limits how long one call may take and stops calling a consumer whose downstream keeps failing. A timeout is settled like a consumer failure above, with reason `ConsumerTimedOut`. While the circuit is open the broker holds messages for that consumer instead of failing them, so they don't use up their delivery count. Details: [Resilience](resilience.md#consumer-timeout-and-circuit-breaker). [Rate and concurrency limits](resilience.md#rate-and-concurrency-limits) work the same way: over the limit a message waits and is never failed.

## The broker's dead-letter endpoint

Messages from endpoints without their own dead-letter queue (and failures of a type-based `PublishAsync`) go to the endpoint named by `WithDeadLetterEndpoint`:

```csharp
services.AddNymBroker()
    .AddMemoryEndPoint("Orders")
    .AddFileEndPoint("DeadLetters", new FileSettings { PostPath = "dead-letters" }, EndpointMode.WriteOnly)
    .WithDeadLetterEndpoint("DeadLetters")
    .AddConsumer<OrderConsumer>()
    .Build();
```

- Make it **`WriteOnly`** unless you deliberately consume from it in the same broker. A listening dead-letter endpoint feeds its messages straight back into processing, and a consumer that keeps failing would loop.
- Without a dead-letter endpoint, such failures are logged and the message is dropped, with a warning that says so (`A message from … is dropped, because no dead-letter endpoint is configured`).
- Every dead-lettering is logged at `Warning` with its reason and counted in the `nymbroker.messages.dead_lettered` metric.

## Why a message was dead-lettered

A message posted to the broker's dead-letter endpoint carries the reason inside its envelope, in a `deadLetter` block:

```json
{
  "id": "…", "messageType": "order.created", "message": { … },
  "deadLetter": {
    "reason": "ConsumerFailed",
    "description": "Stock not available for ORD-1",
    "exceptionType": "System.InvalidOperationException",
    "sourceEndpoint": "Orders",
    "deadLetteredAt": "2026-10-06T08:15:00Z",
    "deliveryCount": null
  }
}
```

Read it from a consumer as `context.DeadLetter` (`DeadLetterInfo`). Reasons are the constants in `DeadLetterReasons`: `ConsumerFailed`, `ConsumerTimedOut` (the consumer passed its [timeout](resilience.md#timeout)), `TopicDeliveryFailed`, `RouteDeliveryFailed` (a route's destination failed), `RouteConditionFailed` (a route's or topic's condition threw, so the message was sent nowhere; the description names the route or topic), `DeserializationFailed` (the envelope could not be read), `PayloadDeserializationFailed` (the envelope was read, but its payload doesn't fit the type of the consumer or topic subscriber, or is `null`), `Expired`, `UnknownCompression`, `MessageTooLarge` (a split message over `LimitSplitMessageSize` after decompression), `DecompressionFailed` (a split message whose reassembled bytes are corrupt; the description names its correlation id and number of parts), `PayloadUnprotectFailed` and `PayloadNotProtected` ([payload protection](security.md#payload-protection)) — plus transport reasons such as Service Bus's `MaxDeliveryCountExceeded`.

Bytes that were not even JSON are wrapped in an envelope of type `nymbroker.undecodable` (`UndecodableMessage`, with `PayloadBase64` and, for valid UTF-8, `PayloadText`), so they can be inspected with `IConsume<UndecodableMessage>`.

### Inspecting and replaying

**Broker dead-letter endpoint** — consume it with a separate broker (or endpoint in `ReadWrite` mode on purpose) and re-post what can be fixed:

```csharp
public sealed class ReplayConsumer(INymBroker broker) : IConsume<OrderCreated>
{
    public async Task ConsumeAsync(OrderCreated message, IMessageContext context, CancellationToken ct = default)
    {
        if (context.DeadLetter?.Reason == DeadLetterReasons.ConsumerFailed)
            await broker.PostAsync("Orders", message, ct);   // a fresh envelope; failing again dead-letters it again
    }
}
```

**Azure Service Bus** — add a second endpoint on the same queue with `ReadDeadLetterQueue = true`. Its messages carry the same `deadLetter` block, filled from Service Bus's dead-letter reason and description. A consumer that returns normally removes the message from the dead-letter queue. When the consumer fails, the message stays in the dead-letter queue and is delivered again when its lock expires (the entity's `LockDuration`, 1 minute by default), not at once. Service Bus can't dead-letter it a second time, so after 10 failed attempts by this endpoint it is removed and logged as an Error. The count is kept in memory, so a restart starts it again.

**SQL endpoints** — failed rows stay in the queue table with `status = 3` and the reason in `last_error` (`LastError` in SQLite), for 90 days by default ([`FailedRetention`](endpoints-and-configuration.md#removing-old-rows)). To retry them after fixing the cause, list them with the [queue inspector](observability.md#queue-inspection) and pass the ones to retry to `INymBroker.GetQueueReplayer`:

```csharp
var inspector = broker.GetQueueInspector("Orders")!;
var replayer = broker.GetQueueReplayer("Orders")!;   // null for transports without replay

string? cursor = null;
do
{
    var page = await inspector.GetMessagesAsync(QueueInspectionState.Failed, limit: 100, cursor);
    var retry = page.Messages.Where(m => m.LastError?.StartsWith(DeadLetterReasons.ConsumerFailed) == true).ToList();
    if (retry.Count > 0)
    {
        QueueReplayResult result = await replayer.ReplayFailedAsync(retry);
        // result.Replayed: now pending again; result.Skipped: no longer failed as listed
    }
    cursor = page.NextCursor;
} while (cursor is not null);
```

What a replay does:

- **Only the messages you pass.** There is no "replay everything": select them from the inspector's list (filter on `LastError`, `FailedAt`, the payload, …). Up to 1 000 per call.
- **Each row moves back to pending, with its attempt count reset to 0**, so the message gets all of `MaxRetryCount` again. The row is updated in place: the envelope keeps its id and payload (so [duplicate detection](#duplicate-detection) still recognises it), and it keeps its place in the queue. Because the queue is handled oldest first, replayed messages are picked up **before newer pending messages**. `last_error` stays visible on the pending row until a listener claims it.
- **A message is replayed only if it is still failed with the listed `FailedAt`.** Otherwise it is reported in `Skipped`: another operator replayed it already, it failed again since, or retention deleted it. The failure time works as a version number, so replaying a stale list never replays a message twice. SQLite stores failure times in whole seconds, so on SQLite a message that failed again within the same second still matches.
- **One call is atomic**: if it throws (database unreachable, timeout), nothing was replayed, and calling again with the same list is safe.
- **It runs side effects again.** A replayed message is handled like a new delivery: whatever the consumer did before it failed (a row written, an e-mail sent, an API called) happens again unless the consumer is idempotent. Replay only failures whose cause is fixed — usually `ConsumerFailed`, `ConsumerTimedOut`, `RouteDeliveryFailed` or `TopicDeliveryFailed`; `PayloadUnprotectFailed` once the missing key is in the key ring; `RouteConditionFailed` once a release with the fixed condition is running. `DeserializationFailed`, `Expired` and `PayloadNotProtected` fail again.
- **It is audited.** Each call is logged at `Warning` with the endpoint and the replayed and skipped ids, and counted in `nymbroker.messages.replayed`. Who may call it is up to the application: put it behind the same authorization as other operator actions ([security](security.md#replaying-and-removing-failed-messages)). Add the operator's name with a logging scope if the log should show who replayed.

The replayer is also available on the endpoint itself (`SqliteEndPoint`, `PostgresEndPoint`, `SqlServerEndPoint` and `MySqlEndPoint` implement `IQueueReplayer`), but only the one from `GetQueueReplayer` logs and counts. For a one-off fix the SQL still works; it has none of these guards:

```sql
-- PostgreSQL / SQL Server / MySQL (SQLite: Status, AttemptCount, FailedAtUtc)
UPDATE orders_queue
SET status = 0, attempt_count = 0, failed_at_utc = NULL
WHERE status = 3 AND last_error LIKE 'ConsumerFailed%';
```

**Removing failed messages.** A failure that needs nothing more (reviewed, handled by hand, or a test message) can be deleted with `INymBroker.GetQueueFailedRemover`, the counterpart of the replayer, instead of waiting for `FailedRetention`:

```csharp
var remover = broker.GetQueueFailedRemover("Orders")!;   // null for transports without it
QueueRemoveResult result = await remover.RemoveFailedAsync(reviewed);
// result.Removed: deleted; result.Skipped: no longer failed as listed
```

It follows the replayer's rules: only the messages you pass (up to 1 000 per call, no "remove all"), only while each is still failed with the listed `FailedAt` (a message replayed, failed again or already deleted by retention is skipped), one atomic call, logged at `Warning` with the ids and counted in `nymbroker.messages.removed`. It never touches pending, in-progress or deferred messages. **A removed message is gone**: keep a copy of the payload (`QueueMessageInfo.Payload`) first if you might need it. The endpoints implement `IQueueFailedRemover` too; only the one from `GetQueueFailedRemover` logs and counts.

**RabbitMQ** — dead-lettered messages are in whatever queue is bound to the queue's dead-letter exchange; RabbitMQ records the reason `rejected` in the `x-death` header (the broker's reason is logged).

## Duplicate detection

At-least-once delivery means a message can occasionally be processed twice — after a crash, a lost lock, or a retried batch post. Either make consumers idempotent, or let the broker drop repeats of the same message id:

```csharp
services.AddNymBroker()
    .AddIdempotentReceiver(TimeSpan.FromHours(2))   // default: 24 hours
    …
```

With `AddIdempotentReceiver(ttl)` the ids are remembered **in memory, per process**: it protects against redelivery to the same instance within the window, not across several instances or restarts. For that, use a database store, which every instance shares through one table:

```csharp
// dotnet add package NymBroker.Idempotency.SqlServer
services.AddNymBroker()
    .AddSqlServerIdempotency(new SqlServerIdempotencySettings
    {
        ConnectionString = "...",
        TableName        = "dbo.nymbroker_idempotency",   // created automatically (AutoCreateTable = true)
        Ttl              = TimeSpan.FromHours(24),        // how long a processed id is remembered
        LeaseTimeout     = TimeSpan.FromMinutes(5),       // how long a claim survives a crashed process
        CleanupInterval  = TimeSpan.FromMinutes(10)       // a hosted service deletes expired rows; Zero disables it
    })
    …
```

For PostgreSQL, reference `NymBroker.Idempotency.Postgres` and use `.AddPostgresIdempotency(new PostgresIdempotencySettings { ConnectionString = "...", TableName = "nymbroker_idempotency" })`. For MySQL 8.0+ / MariaDB 10.6+, reference `NymBroker.Idempotency.MySql` and use `.AddMySqlIdempotency(new MySqlIdempotencySettings { ConnectionString = "...", TableName = "nymbroker_idempotency" })`. For SQLite, reference `NymBroker.Idempotency.Sqlite` and use `.AddSqliteIdempotency(new SqliteIdempotencySettings { ConnectionString = "Data Source=idempotency.db" })`. SQLite gives restart-safe deduplication on **one host** (processes on the same machine may share the file); it is not meant for several instances on different machines — use SQL Server, PostgreSQL or MySQL for that. The store switches a file database to WAL; set `UseWal = false` when an endpoint on the same file uses another `JournalMode`. All database stores support `Ttl`, `LeaseTimeout`, automatic schema creation, and a hosted cleanup service; set `CleanupInterval = TimeSpan.Zero` to disable cleanup. Any other store: implement `IIdempotencyStore` and register it with `AddIdempotentReceiver(store)` or `AddIdempotentReceiver<TStore>()`.

SQL Server and PostgreSQL coordinate automatic idempotency schema creation across instances, including qualified and unqualified references to the same table. SQL Server serializes idempotency schema initialization across the database, so startup may wait for another store's initialization.

### How it works

The broker claims the message id after decoding (and after reassembling a split message — its parts are not claimed), before routes, topics and consumers run:

| Claim | What happens |
|---|---|
| new | The message is processed. If processing ends in `Completed`, the claim is **completed**, and the id is remembered for the TTL. If it ends in `Retry`, throws, or the message is dead-lettered (by the endpoint, or by the broker posting it to its dead-letter endpoint), the claim is **released**, so a redelivery, a [replay](#inspecting-and-replaying) or a re-post of the dead-lettered copy is processed. |
| already processed within the TTL | Dropped as a duplicate: `Completed`, counted in `nymbroker.messages.duplicates`. |
| claimed by another delivery that is still running | `Retry`: the transport redelivers it later, when the other delivery has finished. |
| the store fails | `Retry`, logged as an error. The broker never processes a message without the duplicate check. |

A claim is a lease (`LeaseTimeout`): if the process dies after claiming, the claim expires and the message can be processed again. A store that fails to complete or release a claim is logged; the lease then expires — worst case, one extra delivery.

Before [#55](https://github.com/nymankla/NymBroker/issues/55) the id was recorded *before* processing, so a message whose consumer failed and was redelivered by the transport was then dropped as a duplicate and lost.

**Limits.** This is duplicate detection for at-least-once delivery, not exactly-once processing. By default the consumer's side effects are not in the store's transaction: if the process dies after the consumer succeeded but before the claim is completed, the message is processed again once the lease expires. When the consumer's writes are in the same database as a `NymBroker.Idempotency.*` table, close that window with [`IInbox`](transactional-outbox.md#inbox), which records the message in the consumer's own transaction. Messages without an id (`Guid.Empty`, e.g. from an input transformer) are not checked.

## Message expiry (TTL)

Drop messages that are too old to be useful:

```csharp
services.AddNymBroker()
    .DiscardMessagesOlderThan(TimeSpan.FromMinutes(15))
    …
```

The age is measured from the envelope's `created` time. Expired messages are dead-lettered with reason `Expired` (natively, or to the broker's dead-letter endpoint) before filters, routes or consumers see them. A message without `created` (from another producer, or an input transformer that doesn't set `Created`) has no known age: it is never discarded as expired, and it doesn't match `WhenMessageIsOlderThan`.

## Wire tap

Copy every raw message, before any processing, to one or more audit endpoints:

```csharp
services.AddNymBroker()
    .AddFileEndPoint("Audit", new FileSettings { PostPath = "audit" }, EndpointMode.WriteOnly)
    .AddWireTap("Audit")
    …
```

Taps see everything, including messages that are later filtered, expired or dead-lettered. A failing tap is logged and does not affect processing. A [split message](sending-messages.md) reaches the tap as the parts that arrived, each once; the reassembled message is not copied again.

By default each copy is sent before the message is processed, so a tap has every message before anything else happens to it. Copies to several taps are sent at the same time, and the message waits for the slowest one. A slow tap (an HTTP audit service, a remote queue) therefore slows processing down. To keep it out of the way, send its copies in the background:

```csharp
    .AddWireTap("Audit", o => o.SendInBackground = true)          // BackgroundCapacity = 10 000 by default
```

Copies then wait in a queue of `BackgroundCapacity` and are sent on their own loop. The tap may lag behind, and when the queue is full a copy is dropped: it is counted in `nymbroker.wiretap.dropped` {`endpoint`}, and a warning is logged once while it keeps happening. When the broker stops, the queued copies are sent for up to 10 seconds; then the running send is cancelled and the rest are logged as not sent. A send that ignores the cancellation is given 5 more seconds, then the stop goes on without it and logs a warning. Before the broker has started and while it stops (a direct `ProcessAsync` call), a background tap sends inline.
