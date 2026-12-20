---
name: nymbroker-aot
description: Make a NymBroker application trim- and Native AOT-compatible — a source-generated JsonSerializerContext for every message type (AddJsonSerializerContext), explicitly typed consumer registration (AddConsumer<TConsumer, TMessage>), topic subscribers, configuration-file endpoints, and resolving IL2026/IL3050 warnings from NymBroker APIs. Use when the user wants PublishAot, Native AOT, trimming, faster startup or smaller containers for an app that uses NymBroker, or gets trim/AOT analyzer warnings pointing at NymBroker calls.
---

# Native AOT and trimming with NymBroker

Every NymBroker package is built with the trim and AOT analyzers (`IsAotCompatible`). APIs that need reflection are marked `[RequiresUnreferencedCode]` / `[RequiresDynamicCode]`, so the compiler shows where an AOT app must use the opt-in path instead. Ordinary (JIT) apps don't need any of this.

Needs NymBroker 0.23.0 or later (configuration-file endpoints: 0.29.0; topic subscribers: newer than 0.34.1). Docs: https://github.com/nymankla/NymBroker/blob/master/docs/user-guide.md#native-aot · sample: https://github.com/nymankla/NymBroker/tree/master/samples/NymBroker.AotSample

## 1. Check the starting point

- Which NymBroker packages and transports the app uses. The AOT sample verifies Core (Memory, configuration, dead-lettering, topic subscribers). **Third-party drivers** behind the transport packages (SQL clients, RabbitMQ, Azure, AWS SDK) have their own AOT status — the app must be validated with a real publish.
- All message types the app sends or receives, including those only received, published to topics, or dead-lettered.
- How consumers are registered (`AddConsumer<T>()` is reflection-based and not AOT-safe).
- Topic subscribers (`ISubscribe<T>`) registered with `AddTopic<T>(…).SubscribeWith<TSubscriber>()` are AOT-safe in versions newer than 0.34.1. In 0.34.1 and older every delivery to a subscriber fails under AOT **without a build warning**, and `PublishAsync(message)` still returns normally (the failure is dead-lettered or only logged): upgrade, or use a typed consumer or a subscriber endpoint (`SubscribeTo`).

## 2. Project settings

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>                 <!-- turns on the trim and AOT analyzers at build time -->
  <InvariantGlobalization>true</InvariantGlobalization>
  <TreatWarningsAsErrors>true</TreatWarningsAsErrors>   <!-- an AOT warning is a runtime failure waiting to happen -->
</PropertyGroup>
```

## 3. Generated JSON metadata for messages

One context for every message type, with the envelope's conventions (camelCase, case-insensitive reads):

```csharp
using System.Text.Json.Serialization;

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, PropertyNameCaseInsensitive = true)]
[JsonSerializable(typeof(OrderCreated))]
[JsonSerializable(typeof(OrderCancelled))]
// … every message type the broker serializes or deserializes
internal partial class AppJsonContext : JsonSerializerContext;
```

A type missing from the context fails at runtime when it is posted or received — add a test that posts each message type.

## 4. Register explicitly

```csharp
builder.Services.AddNymBroker()
    .AddMemoryEndPoint("Orders")
    .AddJsonSerializerContext(AppJsonContext.Default)
    .AddConsumer<OrderCreatedConsumer, OrderCreated>()            // one call per consumer × message type
    .AddConsumer<OrderCancelledConsumer, OrderCancelled>(o => o.RetryOnFailure = false)   // options work too
    .AddTopic<OrderCreated>("order-created").SubscribeWith<OrderAudit>().Build()          // topic subscribers need nothing extra
    .Build();
```

Replace every `AddConsumer<T>()` with the two-type-argument form. A consumer class handling two message types gets two calls.

Endpoints from a configuration file (`BrokerConfigurationReader.Read` + `.ApplyConfiguration(…)` + `.WithSqlServer()` etc.) read their settings with generated metadata and are AOT-safe. A custom endpoint's `With…()` must use `GetSettings(typeInfo)` with its own generated context, not `GetSettings<T>()`.

## 5. Resolve the remaining warnings

Build and fix every IL2026 / IL3050 / IL2xxx warning; don't suppress them. For each one pointing at a NymBroker call, switch to the overload taking a `JsonTypeInfo` / generated context or the explicit generic registration. If no AOT-safe alternative exists (such as `AddConsumer<T>()` for a consumer whose message types aren't known at compile time), tell the user that feature can't be used in the AOT app.

Your own JSON (`JsonSerializer.Serialize(x)` without metadata, `JsonSerializerOptions.Web` with reflection) needs the same treatment — use the context's `JsonTypeInfo`.

## 6. Verify

A build without warnings is not enough. Publish and run:

```
dotnet publish -c Release -r <rid>     # e.g. win-x64, linux-x64; needs the platform's C++ toolchain
./bin/Release/net11.0/<rid>/publish/<App>
```

Exercise each message type end to end (post → consumer, publish → topic subscriber), a failure path (dead letter), and every transport the app uses against a real server. Report to the user which transports were actually run under AOT.
