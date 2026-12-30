# Getting started

[← User guide](user-guide.md)

## Requirements and packages

- .NET 11. NymBroker 0.24.x is the last release for .NET 10; stay on it if your app cannot move to .NET 11 yet.
- The core package, [`NymBroker`](https://www.nuget.org/packages/NymBroker/) (project `NymBroker.Core`), contains the broker plus the **Memory** and **File** endpoints. Each other transport is a separate add-on so you only take the dependencies you use:

| Package | Adds | Builder methods |
|---|---|---|
| `NymBroker` | Broker, Memory and File endpoints | `AddNymBroker()`, `AddMemoryEndPoint`, `AddFileEndPoint` |
| `NymBroker.Endpoint.Sqlite` | SQLite queue table | `AddSqliteEndPoint`, `WithSqlite` |
| `NymBroker.Endpoint.Postgres` | PostgreSQL queue table | `AddPostgresEndPoint`, `WithPostgres` |
| `NymBroker.Endpoint.SqlServer` | SQL Server queue table | `AddSqlServerEndPoint`, `WithSqlServer` |
| `NymBroker.Endpoint.MySql` | MySQL 8.0+ / MariaDB 10.6+ queue table | `AddMySqlEndPoint`, `WithMySql` |
| `NymBroker.Endpoint.RabbitMq` | RabbitMQ queues | `AddRabbitMqEndPoint`, `WithRabbitMq` |
| `NymBroker.Endpoint.AzureServiceBus` | Azure Service Bus queues and topics | `AddAzureServiceBusEndPoint`, `WithAzureServiceBus` |
| `NymBroker.Endpoint.AwsSqs` | Amazon SQS standard and FIFO queues | `AddAwsSqsEndPoint`, `WithAwsSqs` |
| `NymBroker.Endpoint.Http` | Send messages to a URL (REST API, webhook) | `AddHttpEndPoint`, `WithHttp` |
| `NymBroker.Idempotency.SqlServer` | Durable duplicate detection shared by all instances | `AddSqlServerIdempotency` |
| `NymBroker.Idempotency.MySql` | Durable duplicate detection shared by all instances | `AddMySqlIdempotency` |
| `NymBroker.Idempotency.Postgres` | Durable duplicate detection shared by all instances | `AddPostgresIdempotency` |
| `NymBroker.Idempotency.Sqlite` | Restart-safe duplicate detection on one host | `AddSqliteIdempotency` |
| `NymBroker.Outbox.SqlServer` | Transactional outbox: record messages with your transaction for later dispatch | `AddSqlServerOutbox` |
| `NymBroker.Outbox.MySql` | Transactional outbox | `AddMySqlOutbox` |
| `NymBroker.Outbox.Postgres` | Transactional outbox | `AddPostgresOutbox` |
| `NymBroker.Outbox.Sqlite` | Transactional outbox, one host | `AddSqliteOutbox` |
| `NymBroker.Scheduling.SqlServer` | Named scheduled actions run once across instances and catch up missed runs | `AddSqlServerScheduleStore` |
| `NymBroker.Scheduling.MySql` | Named scheduled actions run once across instances and catch up missed runs | `AddMySqlScheduleStore` |
| `NymBroker.Scheduling.Postgres` | Named scheduled actions run once across instances and catch up missed runs | `AddPostgresScheduleStore` |
| `NymBroker.Scheduling.Sqlite` | Named scheduled actions catch up missed runs, one host | `AddSqliteScheduleStore` |
| `NymBroker.Dashboard` | A live [dashboard](dashboard.md) in your ASP.NET Core app | `AddNymBrokerDashboard`, `MapNymBrokerDashboard` |

All packages are published on nuget.org — start with [NymBroker](https://www.nuget.org/packages/NymBroker/). They share one version number, so keep them on the same version.

## Installing from NuGet

Create an app and add the core package plus the generic host:

```bash
dotnet new console --framework net11.0 --name Quickstart
cd Quickstart
dotnet add package NymBroker
dotnet add package Microsoft.Extensions.Hosting
```

Then add only the packages from the table above for the transports, idempotency stores and [schedule stores](scheduling.md#named-actions-run-once-across-instances-catch-up-missed-runs) you use, for example:

```bash
dotnet add package NymBroker.Endpoint.Sqlite
```

Or in the project file:

```xml
<ItemGroup>
  <PackageReference Include="NymBroker" Version="0.*" />
  <PackageReference Include="NymBroker.Endpoint.Sqlite" Version="0.*" />
  <PackageReference Include="Microsoft.Extensions.Hosting" Version="11.0.*" />
</ItemGroup>
```

NymBroker targets `net11.0` and references the 11.0 `Microsoft.Extensions.*` packages. Use the same major version for your own `Microsoft.Extensions.*` references.

Each optional package adds its builder methods (see the table above) to `AddNymBroker()`, in its own namespace — for example `using NymBroker.Endpoint.Sqlite;` for `AddSqliteEndPoint`.

### Using an AI coding agent?

Download the [NymBroker skills](https://github.com/nymankla/NymBroker/releases/latest/download/nymbroker-skills.zip) and extract them into your project's `.claude/skills/` folder. The agent can then set NymBroker up for you (it asks which transport and options you want first), create messages, consumers and routes, write tests, add monitoring, and troubleshoot. See [skills/README.md](../skills/README.md) for install commands.

**Working inside this repository**, reference the projects instead (as the [samples](samples.md) do); `scripts/pack.ps1` builds the packages into `artifacts/nupkg`:

```bash
dotnet add Quickstart reference NymBroker.Core/NymBroker.Core.csproj
```

## A first broker

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core;
using NymBroker.Core.Message;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((_, services) =>
    {
        services.AddNymBroker()                 // 1. start the builder
            .AddMemoryEndPoint("Orders")        // 2. an endpoint to send to and receive from
            .AddConsumer<OrderConsumer>()       // 3. who handles Order messages
            .Build();                           // 4. register everything in DI
    })
    .Build();

await host.StartAsync();                                         // starts listening on "Orders"
var broker = host.Services.GetRequiredService<INymBroker>();
await broker.PostAsync("Orders", new Order("ORD-1", 49.90m));    // 5. send

await host.WaitForShutdownAsync();                               // Ctrl+C stops the broker cleanly

[MessageName("order.created")]
public sealed record Order(string Id, decimal Amount);

public sealed class OrderConsumer : IConsume<Order>
{
    public Task ConsumeAsync(Order message, IMessageContext context, CancellationToken ct = default)
    {
        Console.WriteLine($"Order {message.Id}: {message.Amount}");
        return Task.CompletedTask;
    }
}
```

What happens:

```mermaid
sequenceDiagram
    participant App as Your code
    participant B as INymBroker
    participant E as Endpoint "Orders"
    participant C as OrderConsumer

    App->>B: PostAsync("Orders", order)
    B->>E: PostAsync(envelope bytes)
    Note over E: queued in the transport
    E->>B: ProcessAsync(envelope)   (listener)
    B->>B: deserialize, filter, route?
    B->>C: ConsumeAsync(order, context)
    C-->>B: done
    B-->>E: ProcessResult.Completed → ack / delete
```

## The broker's lifetime

- `Build()` registers `INymBroker` as a singleton and a hosted service that calls `StartAsync` / `StopAsync` with the host. In a plain console app without a host you can call `broker.StartAsync()` and `broker.StopAsync()` yourself.
- `StartAsync` validates the configuration (a route, topic, dead-letter or wire-tap target that is not a registered endpoint, or is read-only, throws), starts [scheduled actions](scheduling.md), and starts listening on every endpoint that can receive.
- `StopAsync` stops the listeners. Endpoints finish the message they are handling and record its result before returning, so stopping does not cause duplicates. The exception is a consumer with a [`Timeout`](resilience.md#timeout) that is still running 5 seconds after its token was cancelled: the broker stops waiting for it, and its message can be redelivered. Memory and File endpoints let the running handler go on for 30 seconds before they cancel its token; if it ignores that too, they stop waiting 10 seconds later, log a warning, and its message is not delivered again. A RabbitMQ, Service Bus, SQS or SQL endpoint waits for a handler without a `Timeout` as long as it runs, so pass the `CancellationToken` on. It always stops, even if its token is already cancelled (for example when the host's shutdown timeout has passed); the token does not abort stopping. If an endpoint fails to stop, the error is logged, the other endpoints are still stopped and the broker counts as stopped; then `StopAsync` rethrows the error (several as one `AggregateException`).
- To stop the application from a consumer, call `IHostApplicationLifetime.StopApplication()`: it returns at once, and the host then stops the broker, which waits for the consumer as usual. `StopAsync` called from a consumer can't wait for that consumer's own message, so it returns after 3 seconds at the latest, logs a warning, and the broker finishes stopping once the consumer has returned. Do all other work before that call: afterwards the consumer's `ct` may be cancelled and endpoints may have stopped. An endpoint's own `StopListeningAsync`, awaited while one of its messages is handled, works the same way for the endpoints that NymBroker ships; with an endpoint of your own it may never return. The same applies to a [scheduled action](scheduling.md) that calls `StopAsync`.
- To restart the broker from a consumer or a scheduled action, await `StopAsync` and then `StartAsync`, which returns at once. The broker starts again in the background once that code has returned and the stop has finished; a failure is logged. A stop from outside such code, such as the host's when the application shuts down, wins: the broker stays stopped, and a `StartAsync` that it calls after that throws an `InvalidOperationException`.
- You can `PostAsync` before `StartAsync` — the message waits in the transport and is processed once the broker starts. On a Memory endpoint it can be lost if the start fails: see [When the broker fails to start](delivery-guarantees.md#when-the-broker-fails-to-start).

## Where to go next

- Define richer messages and consumers: [Messages and consumers](messages-and-consumers.md).
- Use a durable transport instead of `Memory`: [Endpoints and configuration](endpoints-and-configuration.md).
- Send many messages or large ones: [Sending messages](sending-messages.md).

- Run a complete example: [Samples](samples.md).
