# Samples

[← User guide](user-guide.md)

Runnable sample applications live in [`samples/`](../samples). Each one is a small console or web app that references the NymBroker projects in this repository directly, so you can run it from a clone without installing packages. In your own application, install the matching [NuGet packages](getting-started.md#requirements-and-packages) instead.

Run any sample from the repository root:

```bash
dotnet run --project samples/<SampleName>
```

## Overview

| Sample | Shows | Packages used | Needs |
|---|---|---|---|
| [NymBroker.AotSample](../samples/NymBroker.AotSample) | Native AOT publish-and-run check for generated message metadata, explicit consumer dispatch and topic subscribers | `NymBroker` | Native AOT-capable .NET SDK and C++ toolchain |
| [NymBroker.Sample](../samples/NymBroker.Sample) | Memory + File endpoints, a consumer for two message types, a content-based route, interval and cron scheduled actions | `NymBroker` | — |
| [NymBroker.TracingSample](../samples/NymBroker.TracingSample/README.md) | W3C distributed trace context propagated from a producer to a consumer in separate processes through a SQLite queue | `NymBroker`, `NymBroker.Endpoint.Sqlite` | Local temporary SQLite file; no setup |
| [NymBroker.ConfigSample](../samples/NymBroker.ConfigSample) | Endpoints loaded from `queuesettings.json` with `LoadConfiguration`; routes and consumers in code | `NymBroker` | — |
| [NymBroker.CsvSample](../samples/NymBroker.CsvSample) | An input transformer that turns CSV lines into typed messages (invalid lines are dropped), and an output transformer that writes them as XML | `NymBroker` | — |
| [NymBroker.RoutingSample](../samples/NymBroker.RoutingSample) | Routing from an inbox to VIP / Standard queues, a topic with two subscribers and an endpoint subscription, source guards against routing loops | `NymBroker`, `NymBroker.Endpoint.Sqlite` | — (in-memory SQLite) |
| [NymBroker.SqlSample](../samples/NymBroker.SqlSample) | SQLite queue table: messages posted before start are claimed and dispatched once the broker starts | `NymBroker`, `NymBroker.Endpoint.Sqlite` | — (file `sqlsample.db`) |
| [NymBroker.MediatRSample](../samples/NymBroker.MediatRSample/README.md) | MediatR patterns (command, notification, query, pipeline behavior) with NymBroker in a CQRS order API; self-checking `--demo`, `--sqlite` for a durable command queue — see [MediatR patterns](mediatr-comparison.md) | `NymBroker`, `NymBroker.Endpoint.Sqlite` | — |
| [NymBroker.WebSample](../samples/NymBroker.WebSample) | ASP.NET Core minimal API that posts orders to a SQLite queue, with the [dashboard](dashboard.md) at `/nymbroker/`; `POST /orders/demo` sends a burst of orders, some of which fail on purpose; OpenAPI + Scalar UI at `/scalar/v1` | `NymBroker`, `NymBroker.Endpoint.Sqlite`, `NymBroker.Dashboard` | — |
| [NymBroker.PostgresSample](../samples/NymBroker.PostgresSample) | Same flow as the SQLite sample on a PostgreSQL queue table | `NymBroker`, `NymBroker.Endpoint.Postgres` | `./scripts/setup-postgres.ps1` |
| [NymBroker.SqlServerSample](../samples/NymBroker.SqlServerSample) | Same flow on a SQL Server queue table | `NymBroker`, `NymBroker.Endpoint.SqlServer` | `./scripts/setup-sqlserver.ps1` |
| [NymBroker.EfCoreTransactionSample](../samples/NymBroker.EfCoreTransactionSample/README.md) | A consumer writing three tables (order, lines, stock) with EF Core in one database transaction, with the SQL Server idempotency store dropping redeliveries, and the order events sent through the transactional outbox and the message recorded through the inbox in the same transaction; self-checking (normal, duplicate, an out-of-stock order rejected in the same transaction without retries) | `NymBroker`, `NymBroker.Endpoint.SqlServer`, `NymBroker.Idempotency.SqlServer`, `NymBroker.Outbox.SqlServer`, EF Core | `./scripts/setup-sqlserver.ps1` |
| [NymBroker.RabbitSample](../samples/NymBroker.RabbitSample) | RabbitMQ producer and consumer in one process, or either role alone (`--mode producer\|consumer`, `--count N`) | `NymBroker`, `NymBroker.Endpoint.RabbitMq` | `./scripts/setup-rabbitmq.ps1` |
| [NymBroker.RabbitSqlServerSample](../samples/NymBroker.RabbitSqlServerSample/README.md) | Workers sharing a RabbitMQ queue, with duplicate detection and a named schedule in SQL Server: each occurrence runs on one worker, a missed run is caught up, and a duplicate is handled once, also after a restart; self-checking `--demo` | `NymBroker`, `NymBroker.Endpoint.RabbitMq`, `NymBroker.Idempotency.SqlServer`, `NymBroker.Scheduling.SqlServer` | `./scripts/setup-rabbitmq.ps1`, `./scripts/setup-sqlserver.ps1` |
| [NymBroker.WebhookSample](../samples/NymBroker.WebhookSample) | Webhooks both ways in one ASP.NET Core app: a signed HTTP endpoint sends orders; the receiver verifies the HMAC signature (and rejects replays), stores the body in a SQLite queue and answers 202; a duplicate is dropped by message id; another system's JSON goes through an input transformer; self-checking `--demo` | `NymBroker`, `NymBroker.Endpoint.Http`, `NymBroker.Endpoint.Sqlite` | — |
| [NymBroker.ResilienceSample](../samples/NymBroker.ResilienceSample) | A consumer [timeout](resilience.md#timeout) ends a hung report call and the queue retries it; a [circuit breaker](resilience.md#circuit-breaker) holds payments while the gateway is down, so none uses up its `MaxRetryCount` or is dead-lettered; a consumer [rate limit](resilience.md#rate-and-concurrency-limits) paces SMS notifications and `LimitSendsTo` paces posts to a partner API; self-checking | `NymBroker`, `NymBroker.Endpoint.Sqlite` | — (temporary SQLite file) |
| [NymBroker.PayloadProtectionSample](../samples/NymBroker.PayloadProtectionSample) | [Payload protection](security.md#payload-protection) on a SQLite queue shared by a sender and a receiver: the table holds only ciphertext; a key rotation (the receiver reads both keys); plaintext from a legacy sender, an unknown key and a payload edited in the table are dead-lettered with their reasons and stay encrypted; self-checking | `NymBroker`, `NymBroker.Endpoint.Sqlite` | — (temporary SQLite file) |
| [NymBroker.AwsSqsSample](../samples/NymBroker.AwsSqsSample) | A failing order is dead-lettered by the broker to a second SQS queue with its reason and read back for repair; a FIFO queue keeps one customer's orders in order and delivers a duplicate post once; self-checking | `NymBroker`, `NymBroker.Endpoint.AwsSqs` | `./scripts/setup-sqs.ps1` |
| [NymBroker.AzureServiceBusSample](../samples/NymBroker.AzureServiceBusSample) | A failing order is retried, dead-lettered by Service Bus, and read back from the dead-letter queue with its reason | `NymBroker`, `NymBroker.Endpoint.AzureServiceBus` | `./scripts/setup-servicebus.ps1` |
| [NymBroker.ProducerSample](../samples/NymBroker.ProducerSample/README.md) / [NymBroker.ConsumerSample](../samples/NymBroker.ConsumerSample/README.md) | Two separate processes sharing one queue: a `WriteOnly` producer that exits after posting, and a long-running worker (`--transport sqlite\|postgres\|rabbit`) | `NymBroker`, `NymBroker.Endpoint.Sqlite`, `.Postgres`, `.RabbitMq` | SQLite: — ; others: their setup script |
| [NymBroker.Benchmarks](../samples/NymBroker.Benchmarks) | Throughput and allocations per transport and per broker feature that runs per message, including batching, idempotency, the outbox and inbox, payload protection, tracing, resilience limits, dead-lettering and large-message splitting — see [Benchmarks](benchmarks.md) | all endpoint, idempotency and outbox packages, `NymBroker.Dashboard` | Memory, File, SQLite always; Postgres, SQL Server, MySQL, Service Bus, RabbitMQ, SQS when reachable on localhost |

## Local infrastructure

The samples that need a database or a message broker use Docker containers defined in [`scripts/docker-compose.yml`](../scripts/docker-compose.yml) (Docker Desktop required). Each setup script starts its service and waits until it is healthy; `-Stop` stops it and `-Logs` tails its log.

| Script | Service | Connection used by the samples |
|---|---|---|
| `./scripts/setup-postgres.ps1` | PostgreSQL | `Host=localhost;Database=nymbroker;Username=postgres;Password=postgres` |
| `./scripts/setup-mysql.ps1` | MySQL 8.4 | `Server=localhost;Port=3306;Database=nymbroker;User ID=root;Password=NymBroker!Dev123` |
| `./scripts/setup-sqlserver.ps1` | SQL Server 2022 | `Server=localhost,1433;Database=nymbroker;User Id=sa;Password=NymBroker!Dev123;TrustServerCertificate=True` |
| `./scripts/setup-rabbitmq.ps1` | RabbitMQ | `localhost:5672`, management UI on `http://localhost:15672` |
| `./scripts/setup-servicebus.ps1` | Azure Service Bus emulator | AMQP on `localhost:5673`; queues from `scripts/servicebus/Config.json` |
| `./scripts/setup-sqs.ps1` | ElasticMQ (Amazon SQS API) | `ServiceUrl = "http://localhost:9324"`, any access key; queues are created by the code that uses them |

These credentials are for local development only.

## Where to start

- New to NymBroker: **NymBroker.Sample**, then **NymBroker.RoutingSample**.
- Choosing a durable queue: **NymBroker.SqlSample** (no setup), then the PostgreSQL, SQL Server, RabbitMQ, Service Bus or SQS sample for your transport.
- Separate producer and worker processes: **NymBroker.ProducerSample** with **NymBroker.ConsumerSample**.
- Calling or receiving webhooks: **NymBroker.WebhookSample**.
- Distributed traces across producer and consumer processes: **NymBroker.TracingSample**, and [Observability](observability.md#traces).
- Dead-lettering and retries: **NymBroker.AzureServiceBusSample** (native dead-letter queue), **NymBroker.AwsSqsSample** (broker dead-letter endpoint on a queue), and [Reliability](reliability.md).
- A slow, failing or rate-limited downstream (timeout, circuit breaker, rate and concurrency limits): **NymBroker.ResilienceSample**, and [Resilience](resilience.md#consumer-timeout-and-circuit-breaker).
- Encrypting payloads at rest in a queue, and rotating keys: **NymBroker.PayloadProtectionSample**, and [Production security](security.md#payload-protection).
- Non-JSON input or output (CSV in, XML out): **NymBroker.CsvSample**, and [Pipeline extensions](pipeline-extensions.md).
- Interval and cron jobs: **NymBroker.Sample**, and [Scheduling](scheduling.md).
- Coming from MediatR, or building CQRS: **NymBroker.MediatRSample**, explained in [MediatR patterns with NymBroker](mediatr-comparison.md).
- Several workers with duplicate detection and a shared schedule: **NymBroker.RabbitSqlServerSample**, and [Reliability](reliability.md).
- Comparing transport and feature performance: **NymBroker.Benchmarks**, explained in [Benchmarks](benchmarks.md).
