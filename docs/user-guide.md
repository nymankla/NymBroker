# NymBroker user guide

NymBroker moves typed .NET messages between parts of your system — in-process queues, files, databases, RabbitMQ, Azure Service Bus or Amazon SQS — and hands each one to the right piece of your code. You post a message to a named **endpoint**; the broker receives it there, decides what should happen to it (**route** it to another endpoint, **publish** it to topic subscribers, or **consume** it), and tells the transport whether it succeeded so failed messages are retried or dead-lettered.

This guide is for application developers using the broker. If you want to add a new transport, see [Writing an endpoint](writing-an-endpoint.md); for how the broker itself is built and the quality gates for changing it, see [Architecture](architecture.md).

## How it fits together

```mermaid
flowchart LR
    subgraph app["Your application"]
        P["Producer code<br/>broker.PostAsync / PublishAsync"]
        C["Consumers<br/>IConsume#lt;T#gt;"]
        S["Subscribers<br/>ISubscribe#lt;T#gt;"]
    end

    subgraph broker["NymBroker"]
        E1["Endpoint 'Orders'"]
        PL["Processing pipeline<br/>deserialize · filter · route · dispatch"]
        E2["Endpoint 'Archive'"]
    end

    T1[("Transport<br/>queue / table / file")]
    T2[("Transport")]

    P -- "message → JSON envelope" --> E1
    E1 -- send --> T1
    T1 -- receive --> E1
    E1 --> PL
    PL -- route --> E2
    E2 --> T2
    PL -- dispatch --> C
    PL -- "topic fan-out" --> S
```

- **Messages** are your own classes or records. The broker wraps each in a JSON **envelope** with an id, correlation id, type name and timestamp.
- **Endpoints** are named connections to a transport: `Memory`, `File`, `SQLite`, `PostgreSQL`, `SQL Server`, `MySQL`, `RabbitMQ`, `Azure Service Bus`, `Amazon SQS`, and `HTTP` (send only). You post to an endpoint by name; the broker listens on every endpoint that can receive.
- The **pipeline** decides what happens to each received message. A message that matches a **route** or a **topic** is forwarded there; otherwise it goes to the **consumer** registered for its type.
- **Results flow back to the transport.** When a consumer fails, the endpoint's transport retries the message and eventually dead-letters it — or, for transports without that ability, the broker sends it to a dead-letter endpoint.

## Contents

| Page | What it covers |
|---|---|
| [Getting started](getting-started.md) | Packages, a first broker in a console app, hosting and shutdown |
| [Messages and consumers](messages-and-consumers.md) | Message types, the envelope, `IConsume<T>`, `IMessageContext`, DI scopes |
| [Sending messages](sending-messages.md) | `PostAsync`, batch posting, deferred posting, large messages (split + compression), publishing |
| [Routing and publish/subscribe](routing-and-pubsub.md) | Routes and conditions, topics and subscribers, what decides where a message goes |
| [Endpoints and configuration](endpoints-and-configuration.md) | Every endpoint type, endpoint modes, configuring in code or from `queuesettings.json` |
| [Delivery guarantees](delivery-guarantees.md) | At-least-once limits, ordering, crash behavior and endpoint capabilities |
| [Reliability](reliability.md) | Retries, dead-lettering (native and broker), the dead-letter reason, TTL, wire tap, duplicate detection |
| [Transactional outbox and inbox](transactional-outbox.md) | `IOutbox`: record a message atomically with a database transaction for later dispatch; `IInbox`: record a message as handled in the consumer's transaction; delivery guarantees and failure handling |
| [Resilience](resilience.md) | `RetryPolicy` options, backoff and jitter, and where NymBroker uses it; consumer timeout and circuit breaker; rate and concurrency limits |
| [Pipeline extensions](pipeline-extensions.md) | Filters, input transformers for non-JSON input, output transformers |
| [Scheduling](scheduling.md) | Interval and cron scheduled actions; named actions that run once across instances and catch up missed runs (schedule stores) |
| [Observability](observability.md) | Metrics, tracing, logging and health checks |
| [Dashboard](dashboard.md) | `NymBroker.Dashboard`: a live page in your app with the message flow, queue contents, health and throughput; options, security and cost |
| [Production security](security.md) | TLS and certificate verification per transport (RabbitMQ, SQL Server, PostgreSQL, MySQL, Service Bus, SQS), secrets, least privilege, payload protection (AES-GCM encryption of the message, key rotation), what can leak |
| [Samples](samples.md) | The runnable sample apps, what each shows, and the local infrastructure they need |
| [MediatR patterns](mediatr-comparison.md) | Commands, notifications, queries and pipeline behaviors as in MediatR, CQRS with NymBroker, and when to use which |
| [Benchmarks](benchmarks.md) | Running the throughput benchmark, its scenarios, and how to read the results |
| [Versioning and API compatibility](versioning-and-api-compatibility.md) | How versions are numbered, what may break in a minor version, deprecation |

## Native AOT

Native AOT applications can opt in to source-generated JSON metadata and compile-time consumer and topic subscriber dispatch. Register a generated `JsonSerializerContext` and use the explicit message-type overload; ordinary applications can continue using reflection-based registration:

```csharp
services.AddNymBroker()
    .AddMemoryEndPoint("Orders")
    .AddJsonSerializerContext(AppJsonContext.Default)
    .AddConsumer<OrderConsumer, Order>()
    .AddTopic<OrderShipped>("order-shipped").SubscribeWith<ShippingAudit>().Build()
    .Build();
```

Generate metadata for every message type that the broker serializes or deserializes, and configure the context with camel-case naming and case-insensitive reads to match the default envelope conventions. The opt-in path covers envelope payloads, explicitly typed consumers, topic subscribers registered with `SubscribeWith<TSubscriber>()` (0.35.0 or later), and endpoint settings read from a configuration file: every `With…()` extension reads them with generated metadata (#147). Reflection-discovered consumers (`AddConsumer<T>()`) are not AOT-safe. Every NymBroker package is built with the trim and AOT analyzers on (`IsAotCompatible`), and APIs that need reflection are marked `[RequiresUnreferencedCode]` / `[RequiresDynamicCode]`, so the compiler warns where an AOT app uses them. The [AOT sample](samples.md) verifies Core configuration reading, message delivery, topic subscribers, and dead-letter serialization; it does not establish AOT compatibility for third-party transport packages, which must be validated independently.

### Performance compared with the JIT

Choose Native AOT for fast startup, low memory use and small deployments, not for throughput. The broker's in-memory work (serialization, filters, routing, dispatch) takes about 1.5 to 1.8 times as long per message as on the JIT. The JIT recompiles hot code for the types and branches it sees while the application runs, and the broker's many small interface, delegate and async calls gain a lot from that; Native AOT compiles once, in advance. With a database or a message broker as transport, waiting for the server dominates and the two are about equal.

If the in-memory part limits your application, let the compiler favour speed over size in the application's project file:

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
  <OptimizationPreference>Speed</OptimizationPreference>
</PropertyGroup>
```

In a small test application this made publishing to topic subscribers and the Memory endpoint 8–16% faster, for a 6% larger executable. Compiling for the exact CPU (`IlcInstructionSet=native`) gave no clear gain. These figures come from one Windows x64 laptop, so measure your own application.

## Minimal example

```csharp
services.AddNymBroker()
    .AddMemoryEndPoint("Orders")
    .AddConsumer<OrderConsumer>()
    .Build();

// later, anywhere with INymBroker injected
await broker.PostAsync("Orders", new Order("ORD-1"));

public sealed record Order(string Id);

public sealed class OrderConsumer : IConsume<Order>
{
    public Task ConsumeAsync(Order message, IMessageContext context, CancellationToken ct = default)
    {
        Console.WriteLine($"Received order {message.Id}");
        return Task.CompletedTask;
    }
}
```

Continue with [Getting started](getting-started.md).
