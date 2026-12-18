---
name: nymbroker-setup
description: Add NymBroker (a .NET 11 message-processing framework) to an application — install the NuGet packages, choose transports (Memory, File, SQLite, PostgreSQL, SQL Server, MySQL, RabbitMQ, Azure Service Bus, Amazon SQS, HTTP), register endpoints, dead-lettering, duplicate detection, health checks and telemetry in DI. Asks the user which options they want before changing anything. Use when the user wants to set up, install, add, configure or wire up NymBroker, a message broker, a message queue or messaging in their .NET app.
---

# Set up NymBroker in an application

NymBroker posts typed messages to named **endpoints** (queues on some transport), receives them there and hands each one to a **consumer** (`IConsume<T>`), a **route** (forward to another endpoint) or a **topic** (several subscribers). Results go back to the transport, so failed messages are retried and dead-lettered.

Docs: https://github.com/nymankla/NymBroker/blob/master/docs/user-guide.md · Package: https://www.nuget.org/packages/NymBroker/

## 1. Look before asking

Inspect the project first so you only ask what the code doesn't answer:

- The target framework must be **net11.0** or later. If it's older, stop and tell the user NymBroker requires .NET 11. An app that must stay on net10.0 can use NymBroker 0.24.x, the last release for .NET 10 (pin `Version="0.24.*"`); the APIs these skills describe may not all exist there.
- Host type: `WebApplication.CreateBuilder` (ASP.NET Core), `Host.CreateApplicationBuilder` / `Host.CreateDefaultBuilder` (worker / console), or no host.
- Whether NymBroker is already referenced (`dotnet list package`), and any existing `AddNymBroker()` call — extend it instead of adding a second one.
- Databases or brokers the app already uses (connection strings in `appsettings*.json`, packages such as Npgsql, Microsoft.Data.SqlClient, RabbitMQ.Client, Azure.Messaging.ServiceBus) — a good hint for the transport.

## 2. Ask the user (required)

**Do not install packages or edit code until the user has answered.** Ask with the question tool if you have one (one round, up to four questions, offer the options below and recommend one based on step 1); otherwise ask in plain text and wait.

1. **Transport** — where do messages live?
   - Memory — in-process only, lost on restart (tests, in-process decoupling)
   - SQLite — durable, one machine, no server needed
   - PostgreSQL / SQL Server / MySQL — durable, several app instances share one queue table
   - RabbitMQ — an existing RabbitMQ broker
   - Azure Service Bus — managed queues/topics in Azure
   - Amazon SQS — managed queues in AWS (standard or FIFO)
   - HTTP (send only) — call another system's REST API or webhook; combine with a durable queue (outbox) above
   - File — files in a folder (file drops, simple integration)
2. **Role of this app** — produces messages, consumes them, or both? (A producer-only process uses `EndpointMode.WriteOnly` so no listener starts.)
3. **Configuration** — endpoints in code (default) or from `appsettings.json` (lets ops change connections without a rebuild)?
4. **Extras** (multi-select):
   - Dead-letter endpoint for failures (recommended for Memory and File, which cannot retry)
   - Duplicate detection (idempotent receiver): in memory, or durable in SQLite / PostgreSQL / SQL Server / MySQL
   - Transactional outbox: messages written in the app's own database transaction and sent after the commit (SQLite / PostgreSQL / SQL Server / MySQL)
   - ASP.NET Core health check
   - OpenTelemetry metrics and tracing
   - Drop messages older than a given age (TTL)

Also confirm the **endpoint names** (e.g. `Orders`) and, for a database transport, the **table name** and where the **connection string** comes from. Never invent credentials — use a placeholder in `appsettings.Development.json` or user secrets and tell the user to fill it in.

## 3. Install packages

All NymBroker packages share one version — keep them equal.

```bash
dotnet add package NymBroker                             # always: broker, Memory, File
dotnet add package Microsoft.Extensions.Hosting          # only for a console app without a host
```

| Choice | Package | Builder method (namespace) |
|---|---|---|
| SQLite | `NymBroker.Endpoint.Sqlite` | `AddSqliteEndPoint`, config `WithSqlite()` (`NymBroker.Endpoint.Sqlite`) |
| PostgreSQL | `NymBroker.Endpoint.Postgres` | `AddPostgresEndPoint`, `WithPostgres()` (`NymBroker.Endpoint.Postgres`); endpoints and stores on one connection string share one pool (automatic statement preparation on; behind PgBouncer in transaction mode add `Max Auto Prepare=0`), or pass the app's own: `AddPostgresEndPoint(name, settings, sp => sp.GetRequiredService<NpgsqlDataSource>())` |
| SQL Server | `NymBroker.Endpoint.SqlServer` | `AddSqlServerEndPoint`, `WithSqlServer()` (`NymBroker.Endpoint.SqlServer`) |
| MySQL / MariaDB | `NymBroker.Endpoint.MySql` | `AddMySqlEndPoint`, `WithMySql()` (`NymBroker.Endpoint.MySql`) |
| RabbitMQ | `NymBroker.Endpoint.RabbitMq` | `AddRabbitMqEndPoint`, `WithRabbitMq()` (`NymBroker.Endpoint.RabbitMq`) |
| Azure Service Bus | `NymBroker.Endpoint.AzureServiceBus` | `AddAzureServiceBusEndPoint`, `WithAzureServiceBus()` (`NymBroker.Endpoint.AzureServiceBus`) |
| Amazon SQS | `NymBroker.Endpoint.AwsSqs` | `AddAwsSqsEndPoint`, `WithAwsSqs()` (`NymBroker.Endpoint.AwsSqs`) |
| HTTP (send) | `NymBroker.Endpoint.Http` | `AddHttpEndPoint`, `WithHttp()` (`NymBroker.Endpoint.Http`) |
| Durable dedup, one host | `NymBroker.Idempotency.Sqlite` | `AddSqliteIdempotency` (`NymBroker.Idempotency.Sqlite`); the SQLite stores switch the file to WAL, so set `UseWal = false` when an endpoint on the same file uses another `JournalMode` |
| Durable dedup, shared | `NymBroker.Idempotency.Postgres` / `.SqlServer` / `.MySql` | `AddPostgresIdempotency` / `AddSqlServerIdempotency` / `AddMySqlIdempotency` |
| Transactional outbox | `NymBroker.Outbox.Sqlite` (one host) / `.Postgres` / `.SqlServer` / `.MySql` | `AddSqliteOutbox` / `AddPostgresOutbox` / `AddSqlServerOutbox` / `AddMySqlOutbox`; inject `IOutbox` (`NymBroker.Core.Outbox`) and call `PostAsync(endpoint, message, dbTransaction)` before the commit. Database = the one the app's transactions are on. Docs: `docs/transactional-outbox.md` |
| Scheduled jobs once per cluster / catch up missed runs | `NymBroker.Scheduling.Sqlite` (one host) / `.Postgres` / `.SqlServer` / `.MySql` | `AddSqliteScheduleStore` / `AddPostgresScheduleStore` / `AddSqlServerScheduleStore` / `AddMySqlScheduleStore` + named `AddScheduledAction` (**nymbroker-scheduled-recovery** skill) |

## 4. Register the broker

Core namespaces: `NymBroker.Core.DI` (`AddNymBroker`), `NymBroker.Core.Endpoint` (`EndpointMode`), `NymBroker.Core.Endpoint.File` (`FileSettings`), `NymBroker.Core` (`INymBroker`).

`AddNymBroker()` returns a builder; finish with **`.Build()`**, which registers `INymBroker` as a singleton plus a hosted service that starts and stops the broker with the host.

```csharp
builder.Services.AddNymBroker()
    .AddSqliteEndPoint("Orders", new SqliteSettings
    {
        ConnectionString = builder.Configuration.GetConnectionString("Queue")
            ?? throw new InvalidOperationException("Connection string 'Queue' is missing."),
        TableName        = "orders_queue",
        AutoCreateTable  = true
    })
    .AddConsumer<OrderCreatedConsumer>()      // add consumers with the nymbroker-consumer skill
    .Build();
```

Settings per transport (only set what differs from the defaults):

| Transport | Settings | Typical values |
|---|---|---|
| Memory | `AddMemoryEndPoint(name, capacity: 1000)` | — |
| File | `FileSettings { ReadPath, PostPath }` | folders to watch / write to |
| SQLite | `SqliteSettings { ConnectionString, TableName, AutoCreateTable, BatchSize, PollInterval, LeaseTimeout, MaxRetryCount, MaxConcurrentCalls, CompletedRetention, FailedRetention }` | `Data Source=queue.db` |
| PostgreSQL | `PostgresSettings { ConnectionString, TableName, AutoCreateTable, UseNotifications, … }` | same SQL options as SQLite |
| SQL Server | `SqlServerSettings { ConnectionString, TableName = "dbo.x", AutoCreateTable, … }` | same SQL options |
| MySQL | `MySqlSettings { ConnectionString, TableName, AutoCreateTable, … }` | same SQL options; MySQL 8.0+ / MariaDB 10.6+ |
| RabbitMQ | `RabbitMqSettings { HostName, ReadQueueName, WriteQueueName, UseTls, Port, DurablePublish }` | each name the endpoint's mode uses is required (else it throws at startup): a producer is `EndpointMode.WriteOnly` without `ReadQueueName`, a consumer `EndpointMode.ReadOnly` without `WriteQueueName`; production: `UseTls = true`, `Port = 5671`. `DurablePublish` (default true) makes messages persistent and waits for confirms; prefer `PostBatchAsync` for volume |
| Service Bus | `AzureServiceBusSettings { ConnectionString or FullyQualifiedNamespace + Credential, QueueName or TopicName (+ SubscriptionName), MaxConcurrentCalls, PrefetchCount }` | `Credential` (e.g. `DefaultAzureCredential`) needs code, not JSON |
| Amazon SQS | `AwsSqsSettings { QueueName or QueueUrl, Region, VisibilityTimeout, RetryDelay, MessageGroupId (FIFO) }` | credentials from the AWS default chain (IAM role); needs a dead-letter endpoint and a redrive policy on the queue; local: `ServiceUrl = "http://localhost:9324"` (ElasticMQ) |

The SQL endpoints and the idempotency, schedule and outbox stores have **no default connection string**: without one, registration throws `ArgumentException` ("ConnectionString is required"). Always read it from configuration.

**Role:** producer-only → pass `EndpointMode.WriteOnly` as the last argument (`AddSqliteEndPoint("Orders", settings, EndpointMode.WriteOnly)`). Consumer or both → default `ReadWrite`.

### From appsettings.json instead

```json
{
  "NymBroker": {
    "Endpoints": [
      { "Name": "Orders", "Type": "Sqlite", "Config": { "connectionString": "Data Source=queue.db", "tableName": "orders_queue", "autoCreateTable": true } }
    ]
  }
}
```

```csharp
using NymBroker.Core.Factory.Configuration;

builder.Services.AddNymBroker()
    .ApplyConfiguration(BrokerConfigurationReader.Read(builder.Configuration))   // section "NymBroker"
    .WithSqlite()                    // one With…() per add-on transport; Memory and File need none
    .AddConsumer<OrderCreatedConsumer>()
    .Build();
```

`Type` values: `Memory`, `File`, `Sqlite` (earlier name `Sql`, still accepted), `Postgres`, `SqlServer`, `MySql`, `RabbitMq`, `AzureServiceBus`, `AwsSqs`, `Http`. An entry whose `With…()` is missing, or whose `Type` is misspelt, makes `Build()` throw `InvalidOperationException` ("The configuration declares endpoint(s) that nothing registered"); remove entries the app does not use. `"Mode": "WriteOnly"` sets the mode. Consumers, routes and topics always stay in code.

## 5. Extras

```csharp
// Dead-letter endpoint — always WriteOnly, or failures loop back into processing
.AddFileEndPoint("DeadLetters", new FileSettings { PostPath = "dead-letters" }, EndpointMode.WriteOnly)
.WithDeadLetterEndpoint("DeadLetters")

// Duplicate detection — in memory, per process
.AddIdempotentReceiver(TimeSpan.FromHours(24))
// … or durable (pick one store per broker)
.AddSqlServerIdempotency(new SqlServerIdempotencySettings { ConnectionString = cs, TableName = "dbo.nymbroker_idempotency" })
.AddPostgresIdempotency(new PostgresIdempotencySettings { ConnectionString = cs, TableName = "nymbroker_idempotency" })
.AddSqliteIdempotency(new SqliteIdempotencySettings { ConnectionString = "Data Source=idempotency.db" })
.AddMySqlIdempotency(new MySqlIdempotencySettings { ConnectionString = cs, TableName = "nymbroker_idempotency" })

// TTL
.DiscardMessagesOlderThan(TimeSpan.FromMinutes(15))
```

- Dead-letter endpoint: transports with their own dead-letter handling (SQL tables, RabbitMQ, Service Bus) retry and dead-letter natively; the dead-letter endpoint catches Memory, File and SQS consumer failures. Without it those failures are only logged. If it is down, the broker returns Retry, so a transport that can redeliver keeps the message.
- Health check (ASP.NET Core): `builder.Services.AddHealthChecks().AddNymBroker(name: "nymbroker", tags: ["ready"]);` then `app.MapHealthChecks("/health");`. Mark optional endpoints with `.ConfigureHealthCheck(o => o.NonCritical("Audit"))`.
- OpenTelemetry: `.WithMetrics(m => m.AddMeter("NymBroker", "NymBroker.Resilience"))` and `.WithTracing(t => t.AddSource("NymBroker"))`.

## 6. Sending

Inject `INymBroker` and post to an endpoint by name:

```csharp
await broker.PostAsync("Orders", new OrderCreated("ORD-1", 49.90m), ct);
await broker.PostBatchAsync("Orders", orders, ct);   // many messages, one round trip where supported
```

In a console app without DI-driven startup, call `await host.StartAsync()` before relying on consumers; posting before start is fine — messages wait in the transport.

## 6b. Production security

For anything beyond local development (https://github.com/nymankla/NymBroker/blob/master/docs/security.md):

- Never rely on the default connection settings — they are the local Docker containers' (`sa` / `TrustServerCertificate=True` for SQL Server, `postgres/postgres`, RabbitMQ `guest` without TLS).
- SQL Server: `Encrypt=Mandatory` or `Strict`, `TrustServerCertificate=False`; Azure SQL with `Authentication=Active Directory Managed Identity` needs the `Microsoft.Data.SqlClient.Extensions.Azure` package. PostgreSQL: `SSL Mode=VerifyFull`. MySQL: `SslMode=VerifyFull` (the default `Preferred` doesn't verify). RabbitMQ: `UseTls = true`, `Port = 5671`. Service Bus: `FullyQualifiedNamespace` + a managed-identity `Credential`. SQS: an IAM role with only the `sqs:` actions the endpoint uses; no access keys in config.
- Secrets from user secrets / environment variables / a secret store via `ApplyConfiguration(BrokerConfigurationReader.Read(builder.Configuration))`, never in `queuesettings.json`.
- Payloads that rest in a broker, table or dead-letter queue others can read (newer than 0.27.0): `.ProtectPayloads(sp => new AesGcmPayloadProtector(new AesGcmPayloadProtectorOptions { CurrentKeyId = "k1" }.AddKeyFromBase64("k1", <secret>)), o => o.ForEndpoints("Out").RequireOnReceive("In"))` (namespace `NymBroker.Core.Protection`). It encrypts only the `message` field, decrypts on every endpoint, and dead-letters `PayloadUnprotectFailed` / `PayloadNotProtected`. It can't be combined with an output transformer on the same endpoint. Keys come from a secret store; for rotation, add the new key everywhere before making it current. See https://github.com/nymankla/NymBroker/blob/master/docs/security.md#payload-protection and the **nymbroker-payload-protection** skill
- Create queue tables in a deployment step and run with `AutoCreateTable = false` and only `SELECT, INSERT, UPDATE, DELETE` rights. Also create `<table>_deferred` and grant `SELECT, INSERT, DELETE` on it: see https://github.com/nymankla/NymBroker/blob/master/docs/endpoints-and-configuration.md#deferred-messages-table. Create the cleanup indexes too; listeners delete old rows by default (`CompletedRetention` 30 days, `FailedRetention` 90 days): see https://github.com/nymankla/NymBroker/blob/master/docs/endpoints-and-configuration.md#removing-old-rows

## 7. Finish

1. Create at least one message type and consumer with the **nymbroker-message** and **nymbroker-consumer** skills (or tell the user to). For the extras chosen, continue with the matching skill: transactional outbox → **nymbroker-outbox**, HTTP → **nymbroker-webhooks**, payload protection → **nymbroker-payload-protection**, a slow or rate-limited downstream → **nymbroker-resilience**, Native AOT → **nymbroker-aot**.
2. `dotnet build` and fix errors.
3. Summarize for the user: packages added, endpoints and their modes, where the connection string must be set, and anything left to configure (for example the RabbitMQ dead-letter exchange or the Service Bus queue, which NymBroker does not create).

## Pitfalls

- **Routing loops**: routing or topic-forwarding a message to an endpoint this broker also listens on re-processes it. Guard with `.WhenFrom("Source")` / `.WhenNotFrom("Dest")` or make the destination `WriteOnly`.
- **One consumer per message type.** Several handlers → a topic with `ISubscribe<T>` subscribers.
- Memory and File cannot redeliver: a crash mid-message loses it. Use a database or broker transport when that matters.
- SQLite is for one machine; use PostgreSQL, SQL Server or MySQL for several instances.
- Call `AddNymBroker()` once per service collection.
