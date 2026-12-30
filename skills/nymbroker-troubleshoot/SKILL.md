---
name: nymbroker-troubleshoot
description: Diagnose NymBroker problems in an application — messages not consumed, "No endpoint registered", unknown message type, consumer never called, messages processed repeatedly or looping, rows stuck InProgress or Failed, growing backlog, startup exceptions, duplicate consumers, health check unhealthy. Use when the user reports that NymBroker, a queue, a consumer or message delivery is not working, slow, stuck, duplicated or throwing.
---

# Troubleshoot NymBroker

Work from evidence: read the registration code, the logs and the transport's state before changing anything. Explain the cause to the user, then fix it.

Docs: https://github.com/nymankla/NymBroker/blob/master/docs/user-guide.md

## 1. Collect facts

1. **Registration**: find the `AddNymBroker()` chain. Note every endpoint (name, transport, `EndpointMode`), consumers, topics, routes (`AddRoute`), filters (`AddFilter`), `WithDeadLetterEndpoint`, idempotency and scheduled actions — since 0.14 all of these are on the builder. Check `.Build()` is called once. At runtime, `INymBroker.Describe()` (NymBroker newer than 0.25.0, namespace `NymBroker.Core.Description`) returns what the broker actually registered — endpoints with transport and mode, routes with their conditions as text, topics, consumers with their circuit state and limits — so log or dump it when the code and the running app may differ (configuration files, environment-specific registration). The dashboard (**nymbroker-dashboard**) shows the same.
2. **Logs**: ask for or find them (console, Application Insights, Seq…). Useful lines:
   - `Endpoint 'X' registered (ReadWrite)` / `Started listening on endpoint 'X'` (Information) — the endpoint exists and listens.
   - Each processed message has a log scope with `MessageId`, `CorrelationId`, `MessageType`, `SourceEndpoint` — enable scopes (`"IncludeScopes": true` for the console logger) to correlate.
   - For a closer look, add `.AddMessageLoggingFilter()` on the builder and set `NymBroker` to `Debug`: every received message is logged with its payload. Remove it afterwards (it logs payloads).
3. **Transport state**: SQL queue table rows by status (queries in section 3), RabbitMQ management UI, Service Bus Explorer, the File endpoint's folders.
4. **Versions**: all `NymBroker*` packages must have the same version (`dotnet list package`).

## 2. Symptoms

| Symptom / message | Likely cause | Fix |
|---|---|---|
| `No endpoint registered with name 'X'` | Typo in the name, or the endpoint is not registered | Register it, or fix the name |
| `The configuration declares endpoint(s) that nothing registered` (from `Build()`) | A config entry whose `With…()` is missing (`WithSqlite`, `WithPostgres`, `WithSqlServer`, `WithMySql`, `WithRabbitMq`, `WithAzureServiceBus`, `WithAwsSqs`, `WithHttp`) or whose `Type` is misspelt | Add the `With…()` call after `LoadConfiguration`, fix the `Type`, or remove the entry |
| `The configured topic 'X' has the unknown message type 'Y'` (when the broker is created) | A config topic's `MessageType` is misspelt, or no consumer, route or topic in code uses the type. Up to 0.30 such a topic silently got every message | Correct the name (the type's `[MessageName]`), or register the type; leave `MessageType` out for a topic that gets everything |
| `… endpoint 'X': ConnectionString is required` or `ConnectionString is required.` (at registration) | A SQL endpoint or store without a connection string; there is no default (earlier versions silently fell back to a local development server) | Set `ConnectionString`, e.g. from `GetConnectionString(...)`; in `queuesettings.json` set `"connectionString"` in the entry's `Config` |
| `No topic registered with name 'X'` | `PublishAsync` or `PublishBatchAsync` with a misspelled or unregistered topic name (before NymBroker 0.20 this only logged a warning and dropped the message) | Register the topic with `AddTopic`, or fix the name |
| `Endpoint 'X' is read-only and cannot receive posted messages` | Posting to a `ReadOnly` endpoint | Use `ReadWrite` or `WriteOnly` |
| Startup fails: `Route target 'X' is read-only` / `Topic '…' target 'X' is read-only` / `Dead letter endpoint 'X' is read-only` / `Wire tap endpoint 'X' is read-only` | A destination is registered `ReadOnly` | Make destinations `WriteOnly` (or `ReadWrite`) |
| Startup fails: `… 'X' is not a registered endpoint.` | A route, topic, `WithDeadLetterEndpoint` or wire tap names an endpoint that does not exist (typo, or its `With…()` / `Add…EndPoint` call is missing) | Fix the name or register the endpoint |
| Warning `No consumer registered for message type 'T'` | No `AddConsumer<…>()` for that type in this process | Register the consumer (nymbroker-consumer) |
| Warning `No consumer or route for unresolved message type 'name'` | The envelope's `messageType` doesn't match any type known here: `[MessageName]` differs between sender and receiver, missing on one side (full type names differ across assemblies), or the type is only used for sending here | Same `[MessageName("…")]` on both sides (shared contracts); register a consumer/route for it |
| Consumer never called, no warnings | A route or topic matched first (they take precedence over consumers); a filter returned `null`; duplicate detection dropped it (`nymbroker.messages.duplicates`); the endpoint is `WriteOnly`; the host/broker is not started | Check routes/topics/filters; use `ReadWrite`; make sure the host runs |
| `InvalidOperationException` at `AddConsumer` naming two consumers | Two consumers for one message type (one per type allowed), or two consumer classes with the same class name | Merge them, or use a topic with `ISubscribe<T>` subscribers; rename the class |
| `Subscribers … have the same class name`, or on 0.37.0 and older: one `ISubscribe<T>` subscriber is called twice and another never, or `InvalidCastException` when publishing to a topic | Two subscriber classes with the same class name in different namespaces | Rename one of the classes |
| `NymBrokerBuilder.Build() can only be called once.` | `Build()` called twice / `AddNymBroker()` registered twice | One chain, one `Build()` |
| Same message processed over and over, CPU high | Routing loop: a route/topic sends to an endpoint this broker also listens on | Destination `WriteOnly`, or guard with `WhenFrom`/`WhenNotFrom` (nymbroker-routing) |
| Consumer runs several times for one message | Consumer threw → transport retried (expected), or at-least-once redelivery after crash/lease expiry | Make the consumer idempotent; enable `AddIdempotentReceiver` or a durable store; find the exception in the logs |
| SQL rows stuck `InProgress` (status 1) | Process died mid-message; they return after `LeaseTimeout` (default 5 min). A handler slower than the lease causes overlapping deliveries | Wait, or raise `LeaseTimeout` to at least twice the slowest handler (the log has a Warning `longer than its lease`) |
| SQL rows `Failed` (status 3) | Consumer threw `MaxRetryCount` times (default 5), or dead-lettered (undecodable, expired) — reason in `last_error` / `LastError` | Fix the cause, then replay (nymbroker-dead-letters) |
| Backlog grows | Consumer too slow or failing; one instance only; `PollInterval`/`BatchSize` too small; `MaxConcurrentCalls = 1` (default) with a consumer that waits on I/O | Check `nymbroker.message.age`, `nymbroker.message.processing.duration` and failures; scale out (PostgreSQL/SQL Server/RabbitMQ/Service Bus), raise `BatchSize` / `MaxConcurrentCalls` (gives up ordering) |
| Messages lost after restart (Memory / File) | Memory is in-process; Memory/File never redeliver once taken | Use a durable transport; add `WithDeadLetterEndpoint` for failures |
| Failures disappear (Memory / File / SQS) | No dead-letter endpoint → the message is dropped (log: `A message from … is dropped, because no dead-letter endpoint is configured`) | `WithDeadLetterEndpoint("DeadLetters")` with a `WriteOnly` endpoint |
| Consumer runs again although a dead-letter endpoint is set; `Failed to post message to dead letter endpoint` in the log | The dead-letter endpoint is down, so the broker returns Retry and keeps the message (Memory and File cannot redeliver, so they log the loss) | Fix the dead-letter endpoint; make the consumer idempotent |
| Posting to RabbitMQ is slow | `DurablePublish` (default) waits for a confirm on each `PostAsync` | Use `PostBatchAsync`; only if losing a message is acceptable, `DurablePublish = false` |
| Warning `cannot defer messages itself`, or `PostDeferredAsync holds` … `in this process's memory` | The transport cannot hold this message back (RabbitMQ, HTTP, custom endpoints, SQS FIFO, SQS over 15 minutes), so the broker does. Logged for each such endpoint when it is added, also if you never defer | Harmless if you don't defer to it. If you do, a waiting message is lost on a stop or crash: use a SQL endpoint or Service Bus when that matters |
| Warning `A deferred message for … was dropped` | The broker or Memory endpoint stopped while the message waited | As above |
| `InvalidOperationException`: `The broker has stopped, so it cannot hold a deferred message` | `PostDeferredAsync` during shutdown on an endpoint that cannot defer | Expected for a consumer: it fails and its message is redelivered |
| Warning: `StopAsync was called by the handler of a message` or `… by the scheduled action` | A consumer or scheduled action awaits `broker.StopAsync()`, which can't wait for the code that called it; the broker stops once that has returned | Call `IHostApplicationLifetime.StopApplication()` there instead. To restart the broker, await `StopAsync` and then `StartAsync` as the last thing the code does; the warning is then expected |
| Warning: `StopListeningAsync of endpoint '…' was called by the handler of one of its messages` | A consumer awaits the stop of the endpoint that delivered its message; the endpoint stops once the consumer has returned | Expected if the endpoint should stop. Start it again only after the consumer has returned: `StartListeningAsync` throws until then |
| `InvalidOperationException`: `The broker was asked to stop from outside a message handler or scheduled action` | A consumer or scheduled action called `broker.StartAsync()` while the application shuts down | Expected during a shutdown. It counts as a failure of the consumer, so the message is retried or dead-lettered as usual; catch the exception to complete the message instead. For a scheduled action it is only logged |
| `StopAsync` takes up to 30 s more than before | Memory handles what is queued and File finishes the running file before stop returns; after 30 s the handler is cancelled | Make handlers honour their `CancellationToken` |
| Warning `… was still working … after the cancellation; the stop no longer waits for it` (newer than 0.34.0) | A Memory or File handler, or a background wire tap's send, ignored its cancelled token, so the stop went on without it; its message is not delivered again | Pass the `CancellationToken` to every call in the handler (or tap endpoint) |
| RabbitMQ failures vanish | Rejected messages are dropped unless the queue has a dead-letter exchange | Configure a DLX on the queue |
| Split (large) messages never processed | Parts went to different instances (reassembly is in memory, per instance) or are incomplete (discarded after 2 h, with the warning `Discarded … split message(s)`) | Don't split with competing consumers; keep messages under the transport limit |
| Health check `Unhealthy` | Broker not started, or an endpoint can't reach its server (`report.Endpoints[*].Message`) | Fix connectivity; mark optional endpoints `ConfigureHealthCheck(o => o.NonCritical("X"))` |
| SQLite `database is locked` / slow with several machines | SQLite is for one host | PostgreSQL, SQL Server or MySQL for multi-instance |

## 3. Inspect SQL queue tables

Status: `0` Pending, `1` InProgress, `2` Completed, `3` Failed. Default tables: SQLite `NymBrokerMessages`, PostgreSQL `nymbroker_messages`, SQL Server `dbo.nymbroker_messages`, MySQL `nymbroker_messages` (or the configured `TableName`).

```sql
-- PostgreSQL / SQL Server / MySQL
SELECT status, COUNT(*) FROM nymbroker_messages GROUP BY status;
SELECT queue_id, attempt_count, last_error, failed_at_utc FROM nymbroker_messages WHERE status = 3 ORDER BY queue_id DESC;
-- payload as text: PostgreSQL convert_from(payload, 'UTF8'); SQL Server CAST(payload AS VARCHAR(MAX)); MySQL CONVERT(payload USING utf8mb4)

-- SQLite
SELECT Status, COUNT(*) FROM NymBrokerMessages GROUP BY Status;
SELECT QueueId, AttemptCount, LastError, CAST(Payload AS TEXT) FROM NymBrokerMessages WHERE Status = 3;
```

The payload is the JSON envelope; compare its `messageType` with the receiver's `[MessageName]`.

## 4. Report

Tell the user: the cause (with the log line or row that proves it), the fix you made or propose, and how to verify (a log line, a status count, a test). If the evidence doesn't explain it, say what is missing and how to get it (more logging, `AddMessageLoggingFilter`, a reproduction with Memory endpoints).
