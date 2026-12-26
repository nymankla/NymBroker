---
name: nymbroker-dead-letters
description: Find, inspect and replay failed (dead-lettered) NymBroker messages for each transport — broker dead-letter endpoint, SQL Failed rows, Azure Service Bus dead-letter queue, RabbitMQ dead-letter exchange — and build a replay consumer or admin tool using IMessageContext.DeadLetter. Use when the user asks where failed messages went, how to see why a message failed, how to retry, resubmit, replay or purge dead letters / poison messages, or wants a dead-letter handling process.
---

# NymBroker dead letters: inspect and replay

A message is dead-lettered when it can never succeed (undecodable, expired, unknown compression) when its consumer kept failing until the transport's retry limit, or at once when a consumer registered with `RetryOnFailure = false` threw (reason `ConsumerFailed`). Where it ends up depends on the **source endpoint**:

| Source endpoint | Retries | Dead letters go to | Reason stored in |
|---|---|---|---|
| SQLite / PostgreSQL / SQL Server / MySQL | `MaxRetryCount` (default 5) | same table, `status = 3` (Failed) | `last_error` / `LastError` |
| Azure Service Bus | entity `MaxDeliveryCount` | the queue's / subscription's dead-letter queue | Service Bus reason + description |
| RabbitMQ | one redelivery | the queue's dead-letter exchange — **dropped if none is configured** | `x-death` header (reason `rejected`); NymBroker's reason only in logs |
| Memory / File / Amazon SQS, or `UseNativeDeadLetter = false` | none for a failing consumer, route or topic (SQS retries when the broker returns Retry, for example when the dead-letter post fails, then uses the queue's redrive policy) | the broker's `WithDeadLetterEndpoint` endpoint — **only logged if none is set** | `deadLetter` block in the envelope |

If the post to the dead-letter endpoint itself fails, the broker returns Retry instead of completing the message: a transport that can redeliver keeps it, so its consumer may run again, while Memory and File log the loss.

Every dead-lettering is logged at `Warning` with its reason and counted in `nymbroker.messages.dead_lettered` (tags `reason`, `source`, `mode`).

Docs: https://github.com/nymankla/NymBroker/blob/master/docs/reliability.md

## 1. Clarify

From the registration code: which endpoints receive, their transports, whether `WithDeadLetterEndpoint` / `UseNativeDeadLetter` are set. Ask the user whether they want to **look** (one-off inspection), **replay** (one-off or a tool), or **set up** a durable dead-letter process. Replaying causes side effects again — confirm before running anything against production data.

## 2. Reasons

`DeadLetterReasons` (namespace `NymBroker.Core.Endpoint`): `ConsumerFailed`, `ConsumerTimedOut` (newer than 0.26.0: a consumer passed its `ConsumerOptions.Timeout`), `TopicDeliveryFailed`, `DeserializationFailed`, `PayloadDeserializationFailed` (newer than 0.36.0: the payload doesn't fit the consumer's or subscriber's type, or is `null`; up to 0.36.0 such a message was retried, and lost on Memory and File), `Expired`, `UnknownCompression`, `MessageTooLarge` (newer than 0.31.0: a split message over `LimitSplitMessageSize`, 64 MiB by default, after decompression; raise the limit on the receiver if it is a real message), `DecompressionFailed` (newer than 0.32.0: a split message whose reassembled bytes don't decompress; the description names the correlation id and part count, and the other parts were already completed, so the sender has to send it again), `PayloadUnprotectFailed` / `PayloadNotProtected` (newer than 0.27.0, payload protection: a key missing from the receiver's key ring, a wrong key, tampering, or plaintext on an endpoint that requires protection); plus transport reasons such as Service Bus `MaxDeliveryCountExceeded`. Only `ConsumerFailed` / `ConsumerTimedOut` / `TopicDeliveryFailed` / `MaxDeliveryCountExceeded` are usually worth replaying after a fix. `PayloadUnprotectFailed` can be replayed once the missing key is in the key ring (the dead-lettered copy is still encrypted). The others need the data or the sender fixed.

To be told when dead letters pile up (SQL queue tables, newer than 0.27.0): `.MonitorQueues(o => o.DeadLetterThreshold("Orders", maxCount: 0, maxAge: TimeSpan.FromHours(4)))` gives gauges for the failed count and the oldest failed age, and makes the health check Degraded over the threshold: https://github.com/nymankla/NymBroker/blob/master/docs/observability.md#queue-monitoring

## 3. Per transport

### Broker dead-letter endpoint (Memory, File, opt-out)

Make sure one exists and is `WriteOnly` in the main app (otherwise failures loop):

```csharp
.AddFileEndPoint("DeadLetters", new FileSettings { PostPath = "dead-letters" }, EndpointMode.WriteOnly)
.WithDeadLetterEndpoint("DeadLetters")
```

Each dead letter is the original envelope plus a `deadLetter` block (`reason`, `description`, `exceptionType`, `sourceEndpoint`, `deadLetteredAt`, `deliveryCount`). For a File endpoint, inspect the JSON files directly. Bytes that weren't JSON arrive as type `nymbroker.undecodable` (`UndecodableMessage` with `PayloadBase64` / `PayloadText`).

To replay, read them with a **separate** process or broker that registers the same endpoint as readable (for File: `ReadPath = "dead-letters"`) and a replay consumer (section 4).

### SQL endpoints

```sql
-- PostgreSQL / SQL Server / MySQL (default table nymbroker_messages / dbo.nymbroker_messages)
SELECT queue_id, attempt_count, last_error, failed_at_utc FROM nymbroker_messages WHERE status = 3;

-- replay after fixing the cause: back to Pending (or use GetQueueReplayer from code, below)
UPDATE nymbroker_messages
SET status = 0, attempt_count = 0, last_error = NULL, failed_at_utc = NULL
WHERE status = 3 AND last_error LIKE 'ConsumerFailed%';

-- SQLite (default table NymBrokerMessages)
UPDATE NymBrokerMessages SET Status = 0, AttemptCount = 0, LastError = NULL, FailedAtUtc = NULL WHERE Status = 3;
```

From code (an admin page or tool), list them without SQL: `broker.GetQueueInspector("Orders")` returns an `IQueueInspector` for every SQL endpoint; `GetMessagesAsync(QueueInspectionState.Failed, limit, cursor, failedSince)` pages through failed messages with id, attempts, failure time, last error and payload (https://github.com/nymankla/NymBroker/blob/master/docs/observability.md#queue-inspection).

Replay from code (newer than 0.27.0) — prefer this to the `UPDATE` above:

```csharp
var replayer = broker.GetQueueReplayer("Orders")!;   // null for non-SQL transports
var page = await broker.GetQueueInspector("Orders")!.GetMessagesAsync(QueueInspectionState.Failed, limit: 100);
var selected = page.Messages.Where(m => m.LastError?.StartsWith(DeadLetterReasons.ConsumerFailed) == true).ToList();
QueueReplayResult result = await replayer.ReplayFailedAsync(selected);   // result.Replayed / result.Skipped (ids)
```

A failed split message is stored and replayed whole (newer than 0.36.0; up to 0.36.0 the row holds only its last part, and replaying it loses the message). It replays only the messages passed (up to 1 000 per call), resets the attempt count, keeps the envelope id and the queue position (replayed messages go before newer ones), and skips a message that is no longer failed with the listed `FailedAt` (replayed already, failed again, or deleted by retention). One call is atomic; each is logged at Warning and counted in `nymbroker.messages.replayed`. Gate it behind the app's admin authorization: it runs consumer side effects again. With duplicate detection on, a replay is processed because a dead-lettered message releases its claim (newer than 0.32.0; up to 0.32.0 a message dead-lettered without a retry, for example with `RetryOnFailure = false`, was dropped as a duplicate within the TTL). Page through all failed messages with the cursor for a bulk replay. Docs: https://github.com/nymankla/NymBroker/blob/master/docs/reliability.md#inspecting-and-replaying

To delete reviewed failures instead of waiting for `FailedRetention` (newer than 0.28.0): `broker.GetQueueFailedRemover("Orders")!.RemoveFailedAsync(selected)` returns `QueueRemoveResult` (`Removed` / `Skipped` ids), with the same rules (listed failed messages only, skipped if no longer failed with that `FailedAt`, atomic, logged and counted in `nymbroker.messages.removed`). A removed message is gone — keep the payload first if it may be needed. Don't write your own `DELETE`.

`last_error` starts with the reason for dead-lettered rows (`"{Reason}: {Description}"`); for retry exhaustion it holds the last exception. A listener deletes old rows by itself: `FailedRetention` (default 90 days) and `CompletedRetention` (default 30 days) on the endpoint's settings, `TimeSpan.Zero` keeps them forever. Replay failed rows within that time, and don't write your own cleanup `DELETE`.

### Azure Service Bus

Add a second endpoint on the same queue (or topic + subscription) that reads the dead-letter queue, with a consumer:

```csharp
.AddAzureServiceBusEndPoint("OrdersDlq", new AzureServiceBusSettings
{
    ConnectionString = cs, QueueName = "orders", ReadDeadLetterQueue = true
})
```

Its messages carry `context.DeadLetter` filled from Service Bus's reason and description. Returning normally **removes** the message from the DLQ. Throwing leaves it there: it is delivered again when its lock expires (`LockDuration`, 1 minute by default), and after 10 failed attempts by this endpoint it is removed with an Error log, since Service Bus can't dead-letter it again. Run this endpoint only when replaying, or in a separate admin process, unless an automatic policy is intended. Service Bus Explorer in the Azure portal also shows and resubmits DLQ messages.

### RabbitMQ

Messages posted with `splitThresholdBytes`: the exchange gets only the last part, which can't be replayed. Also set `WithDeadLetterEndpoint`: a split message that must not be retried is posted there whole (newer than 0.36.0).

Check the queue has `x-dead-letter-exchange` set; dead letters are in the queue bound to that exchange. Read them with a separate `RabbitMqEndPoint` (`ReadQueueName` = the dead-letter queue, `EndpointMode.ReadOnly`) and a replay consumer, or shovel them back in the management UI.

## 4. Replay consumer

```csharp
using NymBroker.Core.Consume;
using NymBroker.Core.Endpoint;
using NymBroker.Core;
using NymBroker.Core.Message;

public sealed class OrderCreatedReplay(INymBroker broker, ILogger<OrderCreatedReplay> logger) : IConsume<OrderCreated>
{
    public async Task ConsumeAsync(OrderCreated message, IMessageContext context, CancellationToken ct = default)
    {
        var dl = context.DeadLetter;
        if (dl?.Reason is DeadLetterReasons.ConsumerFailed or DeadLetterReasons.ConsumerTimedOut or DeadLetterReasons.TopicDeliveryFailed or "MaxDeliveryCountExceeded")
        {
            await broker.PostAsync("Orders", message, ct);   // a fresh envelope; failing again dead-letters it again
            logger.LogInformation("Replayed {MessageId} ({Reason}: {Description})", context.Id, dl.Reason, dl.Description);
        }
        else
        {
            logger.LogWarning("Not replaying {MessageId}: {Reason} {Description}", context.Id, dl?.Reason, dl?.Description);
        }
    }
}
```

- One consumer per message type per broker — that's why replay usually runs in its own process (or a separate broker instance) next to the normal consumers.
- Replay posts a **new** envelope (new id), so duplicate detection won't block it; make sure the consumer is idempotent.
- Add a guard (count, `deadLetteredAt` age, dry-run flag) so a still-broken consumer doesn't ping-pong forever.

## 5. Finish

Tell the user where dead letters for each of their endpoints end up, how to see them, and how to replay; point out any gap (no dead-letter endpoint for Memory/File, no DLX in RabbitMQ, unbounded Completed/Failed rows).
