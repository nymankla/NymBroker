# Endpoints and configuration

[← User guide](user-guide.md)

An **endpoint** is a named connection to a transport. You post to endpoints by name, and the broker listens on every endpoint that can receive. One broker can use any mix of endpoints.

## Choosing an endpoint

| Endpoint | Package | Durable | Receives by | Failed messages | Batch send | Best for |
|---|---|---|---|---|---|---|
| **Memory** | `NymBroker` | no (process memory) | in-process channel | broker dead-letter endpoint | one by one | tests, in-process decoupling |
| **File** | `NymBroker` | yes (files) | file watcher + periodic scan | broker dead-letter endpoint | one by one | file drops, simple integration |
| **SQLite** | `NymBroker.Endpoint.Sqlite` | yes | polling a table | retried, then `Failed` row | one transaction | single-process apps, edge devices |
| **PostgreSQL** | `NymBroker.Endpoint.Postgres` | yes | polling + `LISTEN/NOTIFY` | retried, then `Failed` row | one statement | multi-instance apps already on Postgres |
| **SQL Server** | `NymBroker.Endpoint.SqlServer` | yes | polling a table | retried, then `Failed` row | one statement | multi-instance apps already on SQL Server |
| **MySQL** | `NymBroker.Endpoint.MySql` | yes | polling a table | retried, then `Failed` row | one statement per 4 MiB or 1 000 messages, all in one transaction | multi-instance apps already on MySQL 8.0+ / MariaDB 10.6+ |
| **RabbitMQ** | `NymBroker.Endpoint.RabbitMq` | yes | push (consumer) | requeued, then the queue's dead-letter exchange | published together, then all confirms awaited (not atomic) | a message broker you already run |
| **Azure Service Bus** | `NymBroker.Endpoint.AzureServiceBus` | yes | push (processor) | abandoned, then the queue's dead-letter queue | Service Bus batches | Azure, managed queues and topics |
| **HTTP** | `NymBroker.Endpoint.Http` | — (send only) | — (receive in your web app, see below) | the source retries; see [HTTP notes](#http-notes) | one request per message | REST APIs and webhooks of other systems |
| **Amazon SQS** | `NymBroker.Endpoint.AwsSqs` | yes | long polling | retried, then the queue's redrive dead-letter queue; messages that can never succeed go to the broker dead-letter endpoint | batches of 10 (not atomic) | AWS, managed queues (standard and FIFO) |

"Failed messages" is explained in [Reliability](reliability.md). PostgreSQL, SQL Server and MySQL let several application instances poll the same table safely; SQLite is meant for a single machine.

For the full durability, multi-node, dead-letter and crash/restart comparison, see [Delivery guarantees](delivery-guarantees.md).

## Registering endpoints in code

Every endpoint has an `Add…EndPoint(name, settings, mode)` method on the builder.

```csharp
services.AddNymBroker()
    // Core
    .AddMemoryEndPoint("Work", capacity: 1000)
    .AddFileEndPoint("Drop", new FileSettings { ReadPath = "in", PostPath = "out" })

    // NymBroker.Endpoint.Sqlite (namespace NymBroker.Endpoint.Sqlite)
    .AddSqliteEndPoint("Local", new SqliteSettings { ConnectionString = "Data Source=messages.db" })

    // NymBroker.Endpoint.Postgres
    .AddPostgresEndPoint("Pg", new PostgresSettings
    {
        ConnectionString = "Host=localhost;Database=app;Username=app;Password=…",
        TableName = "orders_queue"
    })

    // NymBroker.Endpoint.SqlServer
    .AddSqlServerEndPoint("Mssql", new SqlServerSettings
    {
        ConnectionString = "Server=…;Database=app;…",
        TableName = "dbo.orders_queue"
    })

    // NymBroker.Endpoint.MySql
    .AddMySqlEndPoint("My", new MySqlSettings
    {
        ConnectionString = "Server=…;Database=app;User ID=…;Password=…;SslMode=VerifyFull",
        TableName = "orders_queue"
    })

    // NymBroker.Endpoint.RabbitMq
    .AddRabbitMqEndPoint("Rabbit", new RabbitMqSettings
    {
        HostName = "localhost", ReadQueueName = "orders.in", WriteQueueName = "orders.in"
    })

    // NymBroker.Endpoint.AzureServiceBus
    .AddAzureServiceBusEndPoint("Bus", new AzureServiceBusSettings
    {
        ConnectionString = "<namespace connection string>",   // or FullyQualifiedNamespace + Credential
        QueueName = "orders"                                  // or TopicName (+ SubscriptionName to receive)
    })

    // NymBroker.Endpoint.Http (send only)
    .AddHttpEndPoint("PartnerHook", new HttpSettings
    {
        Url           = "https://partner.example.com/hooks/orders",
        SigningSecret = "<from a secret store>",   // adds an HMAC-SHA256 X-NymBroker-Signature header
        Headers       = { ["X-Api-Key"] = "<from a secret store>" }
    })

    // NymBroker.Endpoint.AwsSqs
    .AddAwsSqsEndPoint("Sqs", new AwsSqsSettings
    {
        QueueName = "orders",          // or QueueUrl; a name ending in .fifo is a FIFO queue
        Region    = "eu-north-1"       // credentials: the AWS SDK's default chain, or Credentials in code
    })
    .AddConsumer<OrderConsumer>()
    .Build();
```

Each endpoint's settings type defines its available options and defaults. SQL Server and PostgreSQL coordinate automatic queue schema creation between broker instances using database transaction locks; an instance may wait while another creates the tables and indexes. SQL Server serializes queue schema initialization across the database, including for different tables. SQLite takes a write transaction before checking or migrating a queue schema, so other writers may wait during initialization. With `AutoCreateTable = false`, deploy the schema beforehand instead.

The most important shared settings are:

| Setting | Endpoints | Meaning |
|---|---|---|
| `ConnectionString`, `TableName`, `AutoCreateTable` | SQLite, PostgreSQL, SQL Server, MySQL | where the queue table lives; it is created (and migrated) on first use when `AutoCreateTable` is true. On PostgreSQL, `TableName` is at most 47 bytes, a schema and its dot included, because the index names derived from it must fit PostgreSQL's 63-byte limit |
| `BatchSize`, `PollInterval` | SQL endpoints | rows claimed per poll (at least 1; default 10); how long to wait after a poll that found nothing |
| `JournalMode`, `Synchronous` | SQLite | the file's journal mode (default `Wal`) and how often it syncs (default `Normal`). The journal mode belongs to the file: the SQLite idempotency, outbox and schedule stores switch it to WAL when they open it, so on a file shared with an endpoint whose `JournalMode` is not `Wal`, set `UseWal = false` on those stores |
| `LeaseTimeout`, `MaxRetryCount` | SQL endpoints | how long a claimed row is locked (default 5 minutes; keep it at least twice the time one message takes, see [Slow batches](delivery-guarantees.md#slow-batches-on-the-sql-endpoints)); attempts before a row becomes `Failed` |
| `MaxConcurrentCalls` | SQL endpoints | messages of a claimed batch handled at the same time, default 1, which handles them one at a time in queue order. Above 1 they finish in any order and a consumer's shared state must be thread-safe (each message still gets its own DI scope). At most `BatchSize` run at once, so raise `BatchSize` with it. The next batch is claimed when the whole batch is done, or when half of `LeaseTimeout` has passed. Gains most for consumers that wait on I/O |
| `CompletedRetention`, `FailedRetention`, `CleanupInterval`, `CleanupBatchSize` | SQL endpoints | when finished rows are deleted (default after 30 and 90 days, checked every 10 minutes) — see [Removing old rows](#removing-old-rows) |
| `UseNotifications` | PostgreSQL | wake idle listeners with `NOTIFY` instead of waiting out `PollInterval` |
| `ReadQueueName`, `WriteQueueName` | RabbitMQ | queue to consume from / publish to; each one the endpoint's mode uses is required (`ReadQueueName` unless `WriteOnly`, `WriteQueueName` unless `ReadOnly`) |
| `PrefetchCount` | RabbitMQ | unacknowledged messages delivered at a time, default 100, 0 = no limit. A higher value gives more throughput with very fast handlers; a lower one shares a backlog better between instances. Where the server applies a consumer timeout (30 minutes by default; older servers and quorum queues), keep `PrefetchCount` × handler time below it |
| `DurablePublish` | RabbitMQ | persistent messages and publisher confirms, default `true`. Each `PostAsync` waits for a confirm, so post in batches if volume matters. `false` is much faster, but a posted message can be lost without the caller knowing |
| `UseTls`, `TlsServerName`, `ClientCertificatePath` | RabbitMQ | TLS with verified server certificate, optional client certificate — see [Production security](security.md#rabbitmq) |
| `MaxConcurrentCalls`, `PrefetchCount` | Azure Service Bus | parallel handlers (above 1 gives up ordering); messages fetched ahead |
| `ReadDeadLetterQueue` | Azure Service Bus | read the entity's dead-letter queue instead (repair / replay) |
| `WaitTimeSeconds`, `MaxNumberOfMessages`, `VisibilityTimeout` | Amazon SQS | long-poll wait (default 20 s); messages per receive (1–10); invisibility while a receive batch is handled (must cover the whole batch) |
| `MaxConcurrentCalls` | Amazon SQS | messages of a receive batch handled at the same time, default 1. Above 1 they finish in any order; the batch is settled when all are done, so `VisibilityTimeout` must cover about `MaxNumberOfMessages` × handler time / `MaxConcurrentCalls` |
| `RetryDelay`, `MessageGroupId` | Amazon SQS | how long a failed message stays invisible before redelivery (default 0); FIFO group (default: the envelope's correlation id) |
| `Url`, `Method`, `Headers`, `Timeout` | HTTP | where and how each message is sent; extra headers (never logged); timeout per attempt |
| `BodyFormat`, `SigningSecret` | HTTP | `Envelope` (default) or only the `Payload`; HMAC signature for the receiver to verify |
| `MaxRetryAttempts`, `RetryDelay`, `HealthCheckUrl` | HTTP | retries for transient failures (default 3, from 1 s, exponential); URL the health check GETs (unset: no probe) |
| `MaxRedirects` | HTTP | redirects followed per attempt, keeping the method and body (default 0: a 3xx is a failure) |
| `UseNativeDeadLetter` | RabbitMQ, Service Bus, SQL endpoints | let the transport retry and dead-letter (default `true`) — see [Reliability](reliability.md) |

The SQL endpoints and stores have no default connection string: set `ConnectionString`, or registration throws an `ArgumentException` that names the endpoint (with the application's own `NpgsqlDataSource`, the PostgreSQL connection string is not used). The connection strings in the samples, and RabbitMQ's default settings, match the local Docker containers — plaintext RabbitMQ, `TrustServerCertificate=True` for SQL Server, well-known passwords. For production, see [Production security](security.md).

Local Docker containers for every transport: [Local infrastructure](samples.md#local-infrastructure).

### Connections and pools

The endpoints and stores the builder registers share their connections (#138):

- **PostgreSQL.** One `NpgsqlDataSource` (one connection pool, up to `Maximum Pool Size` connections, 100 by default) per connection string, shared by every PostgreSQL endpoint, idempotency store, outbox store and schedule store. Size `Maximum Pool Size` against the server's `max_connections` for all application instances together. NymBroker turns on Npgsql's automatic statement preparation (`Max Auto Prepare=32`, `Auto Prepare Min Usages=2`) unless the connection string sets these itself; behind PgBouncer in transaction-pooling mode, add `Max Auto Prepare=0`. To use the application's own data source, and so its pool, pass it to the overload: `.AddPostgresEndPoint("Orders", settings, sp => sp.GetRequiredService<NpgsqlDataSource>())`, and likewise `AddPostgresIdempotency`, `AddPostgresOutbox` and `AddPostgresScheduleStore`; the connection string in the settings is then not used, and NymBroker does not dispose the data source.
- **RabbitMQ.** One publishing and one consuming connection per broker (named `NymBroker publish` and `NymBroker consume` in the management UI), with a channel per endpoint on them. Separate connections keep a publisher that RabbitMQ throttles from stalling the consumers.
- **Azure Service Bus.** One `ServiceBusClient` (one AMQP connection) per connection string, or per namespace and `TokenCredential` instance; each endpoint has its own senders and processors on it.
- **SQL Server and MySQL** drivers pool connections per connection string by themselves; SQLite keeps one connection per endpoint or store. SQS and HTTP share their clients already.

An endpoint or store constructed directly (`new PostgresEndPoint(...)`) keeps a connection or pool of its own.

### File notes

- **Writing files for a File endpoint.** Another program should write a file under a name that doesn't match `SearchPattern` (default `*.json`), such as `order.json.part`, and rename it when it is complete. The rename must stay within one file system. On Linux, the endpoint may otherwise read a file that is still being written: it handles the first part and never sees the rest. On Windows, a file that is still open can't be taken, so the endpoint waits for it. Up to 0.36.0, a file renamed within the folder was found only by the periodic scan (`PollInterval`, default 5 s).
- **Files the endpoint writes** get their final name only when they are complete. Until then the name ends in `.nymbroker-tmp`. A process that is killed during a write can leave such a file behind; it can be deleted.
- **Names it never reads.** A handled file is renamed to `.processed`. Files that end in `.processed` or `.nymbroker-tmp` are skipped, whatever `SearchPattern` is.

### Amazon SQS notes

- **Sample:** [NymBroker.AwsSqsSample](../samples/NymBroker.AwsSqsSample) shows a failed queue and a FIFO queue.
- **Failures.** SQS has no call to dead-letter a message on request. A failed message (`Retry`) becomes visible again after `RetryDelay`; give the queue a **redrive policy** (`maxReceiveCount` + a dead-letter queue), or it is retried until it succeeds or expires. Messages that can never succeed (undecodable, expired) and consumer failures go to the broker's `WithDeadLetterEndpoint`, so configure one.
- **Visibility.** Messages are deleted (one `DeleteMessageBatch`) when the whole receive batch has been handled. Set the queue's visibility timeout, or `VisibilityTimeout`, longer than handling `MaxNumberOfMessages` messages takes; otherwise a message can be delivered twice.
- **Bytes.** NymBroker envelopes are sent as text. Bytes posted with `PostRawAsync` that SQS cannot carry as text (not UTF-8, or control characters) are sent as Base64 with the message attribute `nymbroker-encoding` and decoded on receive.
- **FIFO queues** (`.fifo`): the message group is `MessageGroupId`, or else the envelope's `correlationId`; the deduplication id is the envelope's `id`, so posting the same envelope twice within SQS's deduplication window delivers it once.
- **Size.** Check the queue's maximum message size and post larger messages with `splitThresholdBytes`. `PostBatchAsync` sends up to 10 messages and 256 KB per request and is not atomic: a failed entry throws, and the messages before it stay sent.

### HTTP notes

The HTTP endpoint only **sends**: each message posted or routed to it becomes one request (`POST` by default).

- **Body and headers.** `BodyFormat = Envelope` (default) sends the NymBroker envelope as-is — right for another NymBroker instance. `Payload` sends only the envelope's `message`, for a third-party API with its own JSON. Bytes that are not an envelope (`PostRawAsync`) are sent unchanged. Every envelope also travels as headers: `X-NymBroker-Message-Id`, `-Message-Type`, `-Correlation-Id`, and `Idempotency-Key` = the message id, so the receiver can drop repeats. The broker's value replaces a configured `Headers` entry with the same name, including `X-NymBroker-Signature`.
- **Failures.** A 2xx response is success. By default redirects are not followed, so a 3xx is a failure. Point `Url` at the final address, or set `MaxRedirects` to follow up to that many 301, 302, 307 and 308 redirects per attempt. Each one is sent again with the same method, body and broker headers, and a 301 or 308 logs a Warning to update `Url`. A redirect from `https` to `http`, a 303 and a redirect past the limit are failures with that 3xx status, and are not retried. `Headers` are sent only to the scheme, host and port of `Url`, since they can hold an API key. Timeouts, network errors, 408, 429 and 5xx are retried `MaxRetryAttempts` times with exponential backoff (a `Retry-After` header is honoured, up to 60 s); then — and at once for any other status, such as 400 or 401 — `PostAsync` throws an `HttpRequestException` with the `StatusCode`. A failed route or topic destination follows the source's native or broker dead-letter settlement policy. A source that can redeliver may retry even a permanent failure like 400 until its retry limit (for example `MaxRetryCount` of a SQL queue).
- **Reliable sending (outbox).** Posting straight to the HTTP endpoint from a web request ties the request to the remote server. To survive outages, post to a durable queue and route it to the HTTP endpoint; a failed call is then retried by the queue:

  ```csharp
  .AddSqliteEndPoint("Outbox", new SqliteSettings { ConnectionString = "Data Source=outbox.db" })
  .AddHttpEndPoint("PartnerHook", new HttpSettings { Url = "https://partner.example.com/hooks/orders" })
  .AddRoute<OrderCreated>(r => r.To("PartnerHook").WhenFrom("Outbox"))
  …
  await broker.PostAsync("Outbox", order);   // durable at once; delivered (and retried) by the queue
  ```

  If the order is also written to your database, use the [transactional outbox](transactional-outbox.md) instead: `outbox.PostAsync("PartnerHook", order, transaction)` records the call in the same transaction. After commit, the dispatcher sends it and retries failures; exhausted rows remain failed for attention.

- **HttpClient.** `AddHttpEndPoint` registers a named client (`"NymBroker.Http." + name`) with `IHttpClientFactory`. Its last parameter configures it, e.g. `client => client.AddHttpMessageHandler<MyAuthHandler>()` for OAuth tokens or a proxy.
- **Receiving webhooks** belongs in your ASP.NET Core app: verify the request (signature or API key), `await broker.PostRawAsync("Inbox", body)` to a **durable** queue, and return `202 Accepted`. Never run the consumer inside the request — the response would then depend on the consumer and its retries. Use an [input transformer](pipeline-extensions.md#input-transformers) for another system's JSON. [NymBroker.WebhookSample](../samples/NymBroker.WebhookSample) shows both directions, including signature verification with replay protection.

### Limiting what an endpoint receives or sends

The settings above limit how much an endpoint *takes in* at a time. To limit the *pace* of a downstream system, use a consumer's `RateLimit` / `ConcurrencyLimit` (shared across the endpoints that feed it) or `.LimitSendsTo("PartnerApi", o => …)` for everything the broker sends to an endpoint, an HTTP endpoint for example. Over the limit the message waits instead of failing, and it is still leased or locked while it waits, so keep `BatchSize` (SQL), `PrefetchCount` (RabbitMQ, Service Bus) or `MaxNumberOfMessages` (SQS) small enough to get through the limit within the lease. The table per transport is in [Resilience](resilience.md#rate-and-concurrency-limits).

## Endpoint modes

Every `Add…EndPoint` takes an optional `EndpointMode`:

| Mode | Sends | Receives | Use for |
|---|---|---|---|
| `ReadWrite` (default) | ✓ | ✓ | most endpoints |
| `WriteOnly` | ✓ | — | producer processes that post and exit; dead-letter and audit endpoints; any destination you don't want processed again |
| `ReadOnly` | — | ✓ | inputs you must never post to |

```csharp
.AddSqliteEndPoint("Queue", settings, EndpointMode.WriteOnly)   // producer: no poll loop, exits promptly
```

`StartAsync` fails fast if a route, topic, dead-letter endpoint or wire tap targets a `ReadOnly` endpoint.

```mermaid
flowchart LR
    subgraph producer["Producer process"]
        P["PostAsync"] --> W["'Queue' (WriteOnly)"]
    end
    W --> DB[("orders table")]
    DB --> R
    subgraph consumer["Consumer process (one or more instances)"]
        R["'Queue' (ReadWrite)"] --> C["OrderConsumer"]
    end
```

## Configuring endpoints from a file

Endpoints (and simple topics) can come from JSON, while consumers, subscribers and routes stay in code.

**`queuesettings.json`**

```json
{
  "NymBroker": {
    "Endpoints": [
      { "Name": "Work",  "Type": "Memory" },
      { "Name": "Drop",  "Type": "File", "Config": { "readPath": "in", "postPath": "out" } },
      { "Name": "Mssql", "Type": "SqlServer", "Config": { "connectionString": "…", "tableName": "dbo.orders_queue" } },
      { "Name": "Bus",   "Type": "AzureServiceBus", "Config": { "connectionString": "…", "queueName": "orders" } },
      { "Name": "Out",   "Type": "Memory", "Mode": "WriteOnly" }
    ],
    "Topics": [
      { "TopicName": "orders.events", "MessageType": "order.created", "SubscriberEndpoints": [ "Drop" ] }
    ]
  }
}
```

```csharp
services.AddNymBroker()
    .LoadConfiguration("queuesettings.json")   // also registers File and Memory entries
    .WithSqlServer()                           // each add-on registers its own entries
    .WithAzureServiceBus()
    .WithAwsSqs()
    .WithMySql()
    .WithHttp()
    .AddConsumer<OrderConsumer>()
    .Build();
```

- `Type` is matched case-insensitively. Core loads `Memory` and `File`; the endpoint packages define `Sqlite`, `Postgres`, `SqlServer`, `MySql`, `RabbitMq`, `AzureServiceBus`, `AwsSqs` and `Http` (each in its `<X>EndPointType` class). `Sql` is the earlier name of `Sqlite` and still works; `WithSqlite()` reads both. An entry is only registered by the matching `With…()` call. If an entry is left unregistered (its `With…()` is missing, or its `Type` is misspelt), `Build()` throws an `InvalidOperationException` that names it. Remove entries this application does not use from its configuration.
- `Config` holds the endpoint's settings in camelCase.
- A topic's `MessageType` is the type's name on the wire (its `[MessageName]`, or the full CLR name) and must belong to a type registered in code by a consumer, route or topic. An unknown name throws `InvalidOperationException` when the broker is created. Without `MessageType` the topic gets every message.
- `Mode` is a name, case-insensitive (`"ReadWrite"`, `"ReadOnly"`, `"WriteOnly"`), or a number (`0`, `1`, `2`). Omitted means `ReadWrite`. An unknown value makes the configuration fail to load with a `JsonException`.
- Secrets such as a Service Bus `TokenCredential` cannot come from the file; register those endpoints in code.
- To read from `appsettings.json` / `IConfiguration` instead of a file: `.ApplyConfiguration(BrokerConfigurationReader.Read(configuration))`. `IConfiguration` holds every value as text; each one is converted to the type of the setting it binds to, so a password `123456` or a queue named `00123` stays text, and `"5"` for a number setting or `"true"` for a bool setting still works. In a JSON file, a number for a text setting (`"password": 123456`) is read as its text too.

## Deferred messages table

Each SQL queue has a second table, `<table>_deferred`, for messages posted with [`PostDeferredAsync`](sending-messages.md#deferring-a-message). A listener checks it about four times a second. With `AutoCreateTable = true` it is created on first use. With `AutoCreateTable = false`, create it in your deployment step: without it, ordinary messages still work, but the listener logs an error every few seconds and deferred posts fail. The table for each database:

```sql
-- PostgreSQL
CREATE TABLE orders_queue_deferred (
    deferred_id    BIGSERIAL PRIMARY KEY,
    deliver_at_utc TIMESTAMPTZ NOT NULL,
    message_id     UUID        NOT NULL,
    payload        BYTEA       NOT NULL);
CREATE INDEX ix_orders_queue_deferred_due ON orders_queue_deferred (deliver_at_utc, deferred_id);

-- SQL Server
CREATE TABLE dbo.orders_queue_deferred (
    deferred_id    BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dbo_orders_queue_deferred PRIMARY KEY CLUSTERED,
    deliver_at_utc DATETIME2(7)     NOT NULL,
    message_id     UNIQUEIDENTIFIER NOT NULL,
    payload        VARBINARY(MAX)   NOT NULL);
CREATE INDEX ix_dbo_orders_queue_deferred_due ON dbo.orders_queue_deferred (deliver_at_utc);

-- MySQL
CREATE TABLE orders_queue_deferred (
    deferred_id    BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    deliver_at_utc DATETIME(6) NOT NULL,
    message_id     BINARY(16)  NOT NULL,
    payload        LONGBLOB    NOT NULL,
    INDEX ix_due (deliver_at_utc, deferred_id)) ENGINE = InnoDB;

-- SQLite (DeliverAtUtc is in Unix milliseconds)
CREATE TABLE orders_queue_deferred (
    DeferredId   INTEGER NOT NULL PRIMARY KEY,
    DeliverAtUtc INTEGER NOT NULL,
    MessageId    BLOB    NOT NULL,
    Payload      BLOB    NOT NULL);
CREATE INDEX IX_orders_queue_deferred_Due ON orders_queue_deferred (DeliverAtUtc, DeferredId);
```

Listeners need `SELECT, DELETE` on this table, and whoever posts deferred messages needs `INSERT`. During a rolling upgrade, instances on an older version ignore the table, so they never deliver a deferred message early.

## Removing old rows

A SQL queue keeps a row after its message is handled. So that the table doesn't grow forever, a listener deletes old rows in the background:

```csharp
new SqliteSettings
{
    CompletedRetention = TimeSpan.FromDays(30),     // default
    FailedRetention    = TimeSpan.FromDays(90),     // default; how long failed rows can be inspected or replayed
    CleanupInterval    = TimeSpan.FromMinutes(10),  // default
    CleanupBatchSize   = 1000                       // default; rows per DELETE
};
```

In `queuesettings.json`, write the times as `"completedRetention": "30.00:00:00"`.

- A row's age counts from when it became `Completed` or `Failed`, by the database's clock. `Pending` and `InProgress` rows, and rows in `<table>_deferred`, are never deleted.
- `CompletedRetention` or `FailedRetention` set to `TimeSpan.Zero` keeps those rows forever. `CleanupInterval` set to `TimeSpan.Zero` turns the cleanup off.
- The first cleanup runs one `CleanupInterval` after the listener starts. Only listening endpoints clean up, so a `WriteOnly` endpoint never does. Several instances on one table are safe.
- Rows are deleted in batches, each in its own transaction, so a large backlog doesn't hold a long lock. Messages keep moving during a cleanup.
- If a cleanup fails, an error is logged and it tries again at the next interval. Messages are not affected.
- Nothing in NymBroker needs finished rows: duplicate detection has its own table. If you use these rows for reporting or auditing, keep them longer or copy them out first.
- The database doesn't always give the space back to the operating system. A SQLite file stops growing, because new rows reuse the freed pages, but it only shrinks with `VACUUM`.

With `AutoCreateTable = true` the indexes the cleanup uses are created on first use. With `AutoCreateTable = false`, create them in your deployment step. Without them the cleanup still works, but reads the whole table each time, and on SQLite holds the write lock while it does. The listener's identity also needs `DELETE` on the queue table ([Production security](security.md)). For a table named `orders_queue`:

```sql
-- PostgreSQL
CREATE INDEX ix_orders_queue_completed ON orders_queue (completed_at_utc) WHERE status = 2;
CREATE INDEX ix_orders_queue_failed    ON orders_queue (failed_at_utc)    WHERE status = 3;

-- SQL Server
CREATE INDEX ix_dbo_orders_queue_completed ON dbo.orders_queue (completed_at_utc) WHERE status = 2;
CREATE INDEX ix_dbo_orders_queue_failed    ON dbo.orders_queue (failed_at_utc)    WHERE status = 3;

-- MySQL (failed rows use the existing status index)
ALTER TABLE orders_queue ADD INDEX ix_completed_at (completed_at_utc);

-- SQLite
CREATE INDEX IX_orders_queue_Completed ON orders_queue (CompletedAtUtc) WHERE Status = 2;
CREATE INDEX IX_orders_queue_Failed    ON orders_queue (FailedAtUtc)    WHERE Status = 3;
```

To add them to a large PostgreSQL table without blocking writes, use `CREATE INDEX CONCURRENTLY` before upgrading; `AutoCreateTable` then finds them and does nothing.
