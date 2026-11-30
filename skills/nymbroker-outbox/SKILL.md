---
name: nymbroker-outbox
description: Send NymBroker messages in the same database transaction as the application's own writes with the transactional outbox (IOutbox, packages NymBroker.Outbox.SqlServer / .Postgres / .MySql / .Sqlite), and record a consumed message as handled in the consumer's transaction with the inbox (IInbox). Covers EF Core and ADO.NET, the background dispatcher, failed outbox rows, and what is and is not guaranteed. Use when the user wants to save to the database and publish an event atomically, avoid lost or phantom events, "dual write" problems, the outbox pattern, exactly-once-like processing, or a consumer that must not apply the same message twice after a crash.
---

# Transactional outbox and inbox

Writing to the database and posting a message separately leaves a gap either way: post-then-commit can send an event for a change that rolled back; commit-then-post loses the event if the process stops in between. The **outbox** writes the message to a table **in the caller's transaction**; a background dispatcher sends it after the commit. The **inbox** records a consumed message as handled **in the consumer's transaction**, so a crash right after the commit cannot apply it twice.

Needs NymBroker 0.23.0 or later. Docs: https://github.com/nymankla/NymBroker/blob/master/docs/transactional-outbox.md · sample: https://github.com/nymankla/NymBroker/tree/master/samples/NymBroker.EfCoreTransactionSample

## 1. Decide

Settle from the code (ask only what is unclear):

- **Is it really needed?** Only when a database write and a message must both happen or neither. A producer that only posts (no own write) just uses `broker.PostAsync`. A message that must merely survive a crash can be posted to a durable queue.
- **Which database** the application's transactions are on. The outbox table must be in **that** database: SQL Server, PostgreSQL, MySQL 8.0+ / MariaDB 10.6+, or SQLite (one host only, file database — in-memory is rejected).
- **Data access**: EF Core (`DbContext`) or plain ADO.NET. Both work through a `DbTransaction`.
- **Receiving side too?** If a consumer writes to the same database, add the inbox (section 4).

## 2. Register the outbox

| Database | Package | Builder method | Settings |
|---|---|---|---|
| SQL Server | `NymBroker.Outbox.SqlServer` | `AddSqlServerOutbox` | `SqlServerOutboxSettings` |
| PostgreSQL | `NymBroker.Outbox.Postgres` | `AddPostgresOutbox` | `PostgresOutboxSettings` |
| MySQL / MariaDB | `NymBroker.Outbox.MySql` | `AddMySqlOutbox` | `MySqlOutboxSettings` |
| SQLite (one host) | `NymBroker.Outbox.Sqlite` | `AddSqliteOutbox` | `SqliteOutboxSettings` |

Namespace = package id. Install the package at the same version as the other NymBroker packages.

```csharp
using NymBroker.Outbox.SqlServer;

builder.Services.AddNymBroker()
    .AddRabbitMqEndPoint("OrderEvents", rabbitSettings, EndpointMode.WriteOnly)   // where the messages go
    .AddSqlServerOutbox(new SqlServerOutboxSettings
    {
        ConnectionString = builder.Configuration.GetConnectionString("Orders")!,   // the app's own database
        TableName        = "dbo.nymbroker_outbox"                                   // created on first use
    }, o =>
    {
        o.PollInterval = TimeSpan.FromSeconds(1);   // latency after commit (default 1 s)
        o.MaxAttempts  = 10;                         // then the row stays as failed
    })
    .Build();
```

This registers `IOutbox` (namespace `NymBroker.Core.Outbox`) and a hosted dispatcher. Other `OutboxOptions`: `BatchSize` (100), `LeaseTimeout` (1 min), `RetryDelay` (1 s, doubled per failure), `MaxRetryDelay` (5 min).

In production create the table in a migration and set `AutoCreateTable = false`; the DDL is in the package's `*OutboxSql.CreateSchema`. The app's identity needs `SELECT, INSERT, UPDATE, DELETE` on it.

## 3. Post in the transaction

EF Core:

```csharp
using Microsoft.EntityFrameworkCore.Storage;   // GetDbTransaction()
using NymBroker.Core.Outbox;

public sealed class OrderService(OrdersDbContext db, IOutbox outbox)
{
    public async Task PlaceAsync(Order order, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        db.Orders.Add(order);
        await db.SaveChangesAsync(ct);

        await outbox.PostAsync("OrderEvents", new OrderPlaced(order.Id), tx.GetDbTransaction(), ct);

        await tx.CommitAsync(ct);   // the order and the event, or neither
    }
}
```

ADO.NET: pass the `SqlTransaction` / `NpgsqlTransaction` / `MySqlTransaction` / `SqliteTransaction` itself.

| `IOutbox` method | Notes |
|---|---|
| `PostAsync<T>(endpoint, message, transaction, ct)` | Like `INymBroker.PostAsync` |
| `PostDeferredAsync<T>(endpoint, message, deliverAt, transaction, ct)` | Waits durably **in the outbox table** until due — works for every endpoint, also those that cannot defer |
| `PostRawAsync(endpoint, bytes, transaction, ct)` | Pre-serialized envelope or raw bytes |

Rules:

- **Always inside an explicit transaction**, and commit after the post. Without `BeginTransaction` there is nothing to join.
- The endpoint must be registered and not `ReadOnly`; an unknown endpoint throws at once, before anything is written.
- Splitting (`splitThresholdBytes`) is not available; keep outbox messages small (ids, not documents).
- Output transformers, payload protection and `LimitSendsTo` apply when the dispatcher **sends**, not when the row is written.
- Don't mix in `broker.PostAsync` for the same logical event — it is outside the transaction.

## 4. Inbox in a consumer

Needs a durable idempotency store (`NymBroker.Idempotency.*`) **in the same database** as the consumer's writes. The in-memory `AddIdempotentReceiver` cannot join a transaction (`MarkHandledAsync` throws).

```csharp
builder.Services.AddNymBroker()
    .AddSqlServerIdempotency(new SqlServerIdempotencySettings { ConnectionString = cs, TableName = "dbo.nymbroker_idempotency" })
    .AddSqlServerOutbox(new SqlServerOutboxSettings { ConnectionString = cs, TableName = "dbo.nymbroker_outbox" })
    .AddConsumer<PlaceOrderConsumer>()
    .Build();

public sealed class PlaceOrderConsumer(OrdersDbContext db, IOutbox outbox, IInbox inbox) : IConsume<PlaceOrder>
{
    public async Task ConsumeAsync(PlaceOrder message, IMessageContext context, CancellationToken ct = default)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        // … the consumer's writes, SaveChangesAsync …
        await outbox.PostAsync("OrderEvents", new OrderAccepted(message.OrderId), tx.GetDbTransaction(), ct);
        await inbox.MarkHandledAsync(context, tx.GetDbTransaction(), ct);   // namespace NymBroker.Core.Idempotency
        await tx.CommitAsync(ct);
    }
}
```

If the transaction rolls back, the "handled" record does too and the message is retried normally.

## 5. Explain the guarantees to the user

- **At least once, not exactly once.** A dispatcher that stops after a send and before deleting the row sends the message again **with the same envelope id**. Give the receiver an idempotent receiver (it drops the repeat by id).
- The inbox only covers writes **in the same database**. Side effects elsewhere (HTTP calls, email) can still repeat — make them idempotent.
- **Ordering** is usually insert order from one instance but not guaranteed (retries, several instances, commit order).
- Several instances share the table safely: rows are leased (`READPAST` / `SKIP LOCKED`).
- **SQLite**: one writer at a time; the dispatcher waits while an application transaction is open.

## 6. Failed rows

After `MaxAttempts` failed sends (or for an endpoint no longer registered) the row stays with `status = 2` and `last_error`, and an error is logged. Sent rows are deleted, so the table holds only pending and failed messages. Suggest an alert on that log, and to resend after fixing the cause:

```sql
UPDATE dbo.nymbroker_outbox SET status = 1, attempts = 0, available_at_utc = SYSUTCDATETIME() WHERE status = 2;
```

(SQLite stores times as Unix milliseconds.)

## 7. Finish

`dotnet build`. Test with SQLite (a temporary **file** database) or the real database: commit → message arrives; roll back → nothing arrives. Wait on a completion signal, not `Task.Delay` (see **nymbroker-testing**). Tell the user where failed rows end up and that receivers must be idempotent.
