# Architecture

How NymBroker is built, for people working on the code itself. If you use the packages, start with the [user guide](user-guide.md); if you are adding a transport, also read [Writing an endpoint](writing-an-endpoint.md).

## Packages

Every package is a project of the same name, and its namespace is the package ID. Only Core is required; everything else plugs into it.

```mermaid
flowchart BT
    Core["NymBroker (NymBroker.Core)<br/>engine · builder · Memory · File · RetryPolicy · CircuitBreaker"]
    EP["NymBroker.Endpoint.*<br/>Sqlite · Postgres · SqlServer · MySql<br/>RabbitMq · AzureServiceBus · AwsSqs · Http"]
    ID["NymBroker.Idempotency.*<br/>Sqlite · Postgres · SqlServer · MySql"]
    SC["NymBroker.Scheduling.*<br/>Sqlite · Postgres · SqlServer · MySql"]
    OB["NymBroker.Outbox.*<br/>Sqlite · Postgres · SqlServer · MySql"]
    DB["NymBroker.Dashboard<br/>ASP.NET Core · embedded page"]
    SH["shared/ (source, not a package)"]
    EP --> Core
    ID --> Core
    SC --> Core
    OB --> Core
    DB --> Core
    SH -. compiled into .-> EP
    SH -. compiled into .-> ID
    SH -. compiled into .-> SC
    SH -. compiled into .-> OB
```

| Part | Role |
|---|---|
| `NymBroker.Core` | The broker engine (`NymBrokerImpl`, internal), the public `INymBroker` runtime API, `NymBrokerBuilder` (all configuration), serializer and envelope, routing, topics, consumers, idempotent receiver, scheduling, splitter and aggregator, health checks, the Memory and File endpoints, the resilience building blocks (`RetryPolicy`, `CircuitBreaker`), and the building blocks endpoint packages derive from. No transport dependency. |
| `NymBroker.Endpoint.*` | One transport each. Queue-table endpoints (SQLite, PostgreSQL, SQL Server, MySQL) run Core's `LeasedQueueListener` through the shared `QueueTableListener` (`shared/Queue`), passing their data access as delegates; broker transports (RabbitMQ, Service Bus, SQS) push or poll natively; HTTP is send-only. |
| `NymBroker.Idempotency.*`, `NymBroker.Scheduling.*`, `NymBroker.Outbox.*` | Durable stores behind Core's `IExpiringIdempotencyStore` (and `ITransactionalIdempotencyStore`), `IScheduleStore` and `IOutboxStore`, independent of the endpoint packages. Core's hosted `OutboxDispatcher` sends what the outbox stores hold. |
| `NymBroker.Dashboard` | The read-only web dashboard: a minimal API route group (request delegate generator, source-generated JSON, no reflection) and an embedded HTML/CSS/JS page. It reads Core only through public API: `INymBroker.Describe()`, `GetQueueInspector`, `CheckHealthAsync` and the broker's meters (a `MeterListener`). The only package that depends on ASP.NET Core. See [Dashboard](dashboard.md). |
| [`shared/`](../shared/README.md) | Internal source compiled into several packages through `Directory.Build.targets`: identifier quoting per database, the store plumbing, and queue inspection. Shares code without a shared package or public API. |
| `NymBroker.Tests` | One xUnit project: unit tests always run; integration tests run when their `NYMBROKER_*` variable is set (`scripts/test-all.ps1` sets all of them). |
| `samples/` | Runnable apps, including the [benchmark](benchmarks.md). |

All packages share one `<Version>` in `Directory.Build.props` ([Versioning](versioning-and-api-compatibility.md)).

## Configuration and start-up

Configuration is **builder-only**. `NymBrokerBuilder` collects endpoints, consumers, routes, topics, transformers, filters, scheduled actions and policies, in code or from `queuesettings.json`. `Build()` validates what it can, registers the core services, and copies what the builder has collected into a `BrokerBlueprint`; the DI factory replays that blueprint onto a new `NymBrokerImpl` in a fixed order, so calls on the builder after `Build()` don't change the broker. The builder is the public API; the work is done by internal classes in `NymBroker.Core/Factory`, none of which depends on it:

| Class | Does |
|---|---|
| `BrokerRegistrations` | Holds what the builder has collected |
| `ConsumerRegistrations` | One consumer per message type, one class per class name |
| `SubscriberRegistrations` | One subscriber class per class name |
| `ScheduledActionRegistrations` | Unique names, and a DI scope for each run |
| `BuildValidator` | The checks in `Build()`. `ConfigurationValidator` does the ones that need the endpoints, at start |
| `BrokerBlueprint` | The copy taken in `Build()`; creates and configures the broker from it |
| `BrokerServices` | What is registered in the service collection: the core services, the hosted services in their order, and the stores |

`StartAsync` (under the lifecycle lock) logs the endpoints, runs the `ConfigurationValidator` — every route, topic, dead-letter and wire-tap target must exist and be writable, and an output-transformed endpoint must not be read back without an input transformer — then starts the scheduled actions (`ScheduledActionRunner`) and one listener per event-driven endpoint that is not `WriteOnly` (`EndpointListeners`). A failure rolls back what started — scheduled actions and the listeners already listening are stopped, and messages they delivered meanwhile get `Retry` — and rethrows, so `StartAsync` can be called again.

## Processing a message

Every listener hands received bytes to `ProcessAsync`, which never throws (except for the broker's own cancellation) and returns a `ProcessResult` telling the transport how to settle the message. The pipeline is one method per stage, in `MessageProcessor`; the other classes it uses are listed [below](#the-classes-behind-the-broker):

```mermaid
flowchart LR
    R[received bytes] --> D[Decode<br/>input transformer or JSON,<br/>then decrypt a protected payload]
    D --> WT[WireTaps.SendAsync<br/>raw bytes]
    WT --> X[CheckExpired<br/>TTL]
    X --> F[ApplyFilters]
    F --> SP{split part?}
    SP -- yes --> AG[ProcessSplitPartAsync<br/>reassemble, then start over]
    SP -- no --> ID[ProcessIdempotentlyAsync<br/>when a store is set]
    ID --> RD[RouteAndDispatchAsync]
    RD --> PL[Plan<br/>every route and topic checked,<br/>nothing sent yet]
    PL -- matched --> DV[DeliverAsync<br/>routes, then topics;<br/>settled once]
    PL -- condition threw --> CF[DeadLetterConditionFailedAsync]
    PL -- nothing matched --> CN[DispatchToConsumerAsync]
    CN --> IC[ConsumerInvoker.InvokeAsync<br/>circuit breaker · limits · timeout]
```

`ProcessAsync` decodes the bytes before it starts the `nymbroker.process` activity, so the activity can continue the W3C trace context the envelope carries ([Observability](observability.md#trace-context-across-messages)). The wire tap then receives the original bytes before the decode result or a captured transformer failure is acted on. Instrumented sends start `nymbroker.send` activities (`MessageTracing`).

`ConsumerInvoker` applies a consumer's optional timeout and circuit breaker ([Resilience](resilience.md#consumer-timeout-and-circuit-breaker)). A consumer without either is called directly. With a breaker, an open circuit **holds** the message on its listener until the break is over, instead of returning `Retry`: a `Retry` is redelivered at once and counts toward the transport's delivery limit. With a timeout, the broker stops waiting when it passes and settles the message as a consumer failure (`ConsumerTimedOut`), even if the consumer ignores its token. Between the breaker and the timeout come the consumer's concurrency and rate limits, which also make the message wait. Neither affects the health check. Every write to an endpoint goes through the `EndpointWriter`, which applies the endpoint's `LimitSendsTo` limits; `ThrottlingTests.OnlyTheThrottlingHelpers_WriteToEndpoints` fails when other code writes to an endpoint directly. Endpoint sends have no timeout or breaker yet.

Which result each situation gets depends on whether the source endpoint dead-letters natively (the SQL tables, RabbitMQ and Service Bus do; Memory, File and SQS don't). The full table is in [Writing an endpoint](writing-an-endpoint.md#native-dead-lettering-usesnativedeadletter). For consumer, route and topic failures it is one rule in code: `SettlementFor` picks a `FailureSettlement` and `SettleFailureAsync` applies it. Routing decides before it acts: `Plan` checks every route and topic without sending anything and returns a `RoutingPlan` union (`Unmatched`, `Matched` or `ConditionFailed`), so a condition that throws sends nothing, and `DeliverAsync` sends to every matched destination before it settles the first failure. Every send — post, route, topic, wire tap, dead letter — goes through `SendAsync` / `SendBatchAsync`, so output transformers and [payload protection](security.md#payload-protection) are never bypassed, and every write through the throttling helpers, so send limits are never bypassed.

## The classes behind the broker

`NymBrokerImpl` is what the application and the builder see: configuration, start and stop. The work is done by internal classes in `NymBroker.Core/Impl`, which `BrokerComponents` puts together once per broker. None of them depends on `NymBrokerImpl`, and they all log with its logger, because applications filter on the category `NymBroker.Core.Impl.NymBrokerImpl`.

| Class | Does |
|---|---|
| `MessageProcessor` | The stages of one received message, in order; uses the classes down to `ConsumerInvoker` |
| `MessageDecoder` | Input transformers, the envelope, the payload as a message type |
| `SplitMessageReceiver` | The parts of a split message and the reassembled whole |
| `IdempotencyClaims` | Claims message ids in the idempotency store |
| `MessageRouter` → `MessageForwarder` | Decides which routes and topics match; delivers to them |
| `DeadLetterHandler` | How a failure is settled, and the broker's dead-letter endpoint |
| `ConsumerInvoker` | Calls a consumer through its circuit breaker, limits and timeout |
| `MessageSender` | Every send: posts, forwards, wire taps, dead letters, the outbox. Uses `MessageSplitter` and `HeldMessages` (deferred messages for endpoints that can't defer) |
| `EndpointWriter` | The only class that writes to endpoints; applies the send limits |
| `EndpointProtection`, `MessageTracing`, `WireTaps` | Payload protection, trace context and activities, copies of received messages |
| `EndpointRegistry`, `EndpointListeners`, `ConfigurationValidator` | The endpoints by name, their listeners, the checks at start |
| `ScheduledActionRunner`, `BrokerHealthChecker`, `BrokerDescriber` | Scheduled actions, the health check, `Describe()` |

## Endpoint building blocks

- `EndpointHandler.InvokeAsync` calls the broker's handler for an endpoint and turns an unexpected exception into `Retry`.
- `LeasedQueueListener` owns the loop for lease-based queues: claim a batch, process, map `ProcessResult` to a queue status, write outcomes and claim the next batch in one transaction, promote due deferred messages, and run retention clean-up beside the loop.
- `AsyncOnce` runs schema creation once, retrying after a failure.
- `IQueueInspector` (counts and paged listings by state) is implemented by the queue-table endpoints on top of `shared/Inspection`; only the SQL and parameter binding differ per database.

## Design rules

The rules that shape new code — no silent catch blocks, the dependencies we do not take (Autofac, Newtonsoft, Polly, Dapper, Cronos in packages), package naming, how receiving endpoints settle, public API tracked by the PublicAPI analyzers — are listed in the repository's root `CLAUDE.md` under *Key design rules*, with the per-project details in each project's `CLAUDE.md`.

## Quality gates

The checklist for a change is in [CONTRIBUTING.md](../CONTRIBUTING.md#development). CI (`.github/workflows/ci.yml`) enforces the automatic part on every push and pull request: the build with warnings as errors (on in local builds too, so a warning fails locally the same way) — including `latest-recommended` analyzers, code style and the PublicAPI analyzers ([Versioning and API compatibility](versioning-and-api-compatibility.md)) on the packages — and `dotnet test` with the code-health gate below. Integration tests (`./scripts/test-all.ps1`) and the [benchmark](benchmarks.md) need local Docker services and are run by hand.

## Code health

`NymBroker.Tests/CodeHealth/CodeHealthTests.cs` measures the production code — Core, the endpoint, idempotency, scheduling and outbox packages, and `shared/` — from the syntax tree (Roslyn, no compilation) and fails when anything is above the acceptable band. Tests and samples are measured but not gated. The targets come from [#112](https://github.com/nymankla/NymBroker/issues/112).

| Metric | What it counts | Good | Acceptable (the gate) |
|---|---|---|---|
| Method lines | The declaration, signature to closing brace | 1–15 | 16–30 |
| Cyclomatic complexity | 1 + each `if`, loop, `case` (not `default`), switch expression arm (also `_`), `catch`, `?:`, `&&`, `\|\|`, `??`, `?.` | 1–5 | 6–10 |
| Cognitive complexity | Sonar-style: each branch or loop costs 1 plus its nesting depth; `else` and each run of `&&` / `\|\|` cost 1. A lambda costs nothing itself, but what is in it is one level deeper | 1–5 | 6–15 |
| Nesting | Deepest control-flow nesting; the method body is level 0, so an `if` in a loop is 2 | 1 | 2 |
| Parameters | Declared parameters, not counting a `CancellationToken`. For constructors measured, not enforced | 0–3 | 4 |
| Type size | Lines of one type; the files of a partial class are added up | < 200 | 200–500 |
| Duplication | Production code lines inside a block of 10 code lines that occurs more than once, in several files or in one, as a share of the lines with code. Each line is counted once | 0 % | < 3 % |

Above "acceptable" is the warning band, and production code may not be in it: split the code. Ways out, in the order to try them: guard clauses and early returns for nesting; extract a well-named method for length and complexity; a small record (parameter object) for parameters that travel together; a new type per responsibility for size (more partial files don't help, they are added up); `shared/` or a base class for duplication.

**What is measured.** The `.cs` files in the folders of the projects in `NymBroker.slnx`, and in `shared/`:

- `shared/` is measured once, although it is compiled into several packages. Its duplication is therefore not counted.
- Generated code (`bin/`, `obj/`) and files outside a project's folder are left out.
- Conditional compilation is read as in the build that ships: Release, for the current .NET. A branch that this leaves out can't be measured, so an `#if` with such a branch in production code fails `ProductionCode_IsAllMeasured`, and so does a file that can't be parsed. In tests and samples it is only listed in the report (`unmeasured`).

The projects themselves are not evaluated: asking MSBuild for the compile items of all projects takes much longer than the whole test, for the same list. Instead, `SourceScopeTests` compares the measured production files with those in the PDBs of the build, which name every file the compiler was given, so a file that is compiled but not measured, or the other way round, fails the test.

**What is a copy.** Lines are compared by their tokens, so spacing and comments make no difference, but names, numbers and the text of strings do: two SQL scripts that differ are not copies. A `using` directive and a line of only brackets are skipped. Line breaks matter; comparing without them was measured in [#338](https://github.com/nymankla/NymBroker/issues/338) and mostly found constructors and small wrappers that are parallel on purpose. The report and the gate's message give each block once, with the range of every copy as `file:first-last`.

**What is a method.** A method, constructor, operator or local function, and also property code: an accessor, or a property or indexer with `=>`, reported as `Name.get`. Property code is left out when it is trivial (under 5 lines and without a branch), so that hundreds of `=> _field` don't count as good methods. A lambda belongs to the method it is in; one in a field initializer is not measured.

What each metric counts is pinned by small sources in `CodeMetricsTests` and `DuplicateFinderTests`, and the rules for exceptions in `CodeHealthGateTests`. They don't depend on the production code.

Two rules are part of the metrics, not exceptions: a `CancellationToken` parameter is not counted (.NET requires one on every cancellable async method, so it says nothing about the design), and constructors are not gated on parameters (the DI container fills them). A constructor's parameter count is still in the report, and the summary has the largest one in a row of its own, but it never counts as a warning. The other metrics are enforced for constructors too.

**Exceptions** are listed in `CodeHealthTests.Exceptions`, each with the method's identity, the metric, a ceiling and a reason why splitting would make the code worse rather than just longer. The identity is `project/Namespace.Type.Method(parameter types)`, so an exception covers one overload in one project and nothing else that has the same name. It has no line number; it changes when the method is renamed, moved to another type or gets other parameters, and then the test asks for the entry to be corrected. A second local function of the same name in one method ends in `#2`, in source order. The gate's message and the `id` in the JSON report have it ready to copy. Today there are two kinds: shipped public API whose parameter list can't change without a breaking release (`EndpointHandler.InvokeAsync`, `HealthCheckResult.FromProbe(Async)`, `INymBroker.PostBatchAsync`, the health-check `AddNymBroker`), and SQL scripts kept in one raw string literal (the SQL Server and PostgreSQL `CreateSchema` methods, `SqlServerScheduleSql.Claim`). An exception is not a way to let new code in: "it is easier this way" is not a reason. `Exceptions_AreJustified_AndStillNeeded` fails when an exception has no real reason, names a method that no longer exists, or is no longer needed, and when the method improves its ceiling must be lowered to the new value — so the list only shrinks. Types that were already above the size limit when partial classes began to be added up ([#259](https://github.com/nymankla/NymBroker/issues/259)) are in `CodeHealthTests.LargeTypes` under the same rule: today only `SqliteEndPoint` (to be split).

In the November 2026 measurement, after moving the gate to the acceptable band, the worst values outside the exceptions were 30 lines, cyclomatic 10, cognitive 10, nesting 2 and 4 parameters, with a 466-line type and 0.74 % duplication. Re-run the report below for current values.

Running it:

- It runs with every `dotnet test`. To run it alone: `dotnet test --project NymBroker.Tests -- --filter-class "*CodeHealthTests"`.
- In CI it appends a summary to the job summary: for each metric, how many methods are good, acceptable or in the warning band, the worst one, and the gate; then the ten most complex methods.
- For a full report, set `NYMBROKER_CODE_HEALTH_REPORT` to a file path; the test writes every method, type, file and duplicated block, and code that could not be measured, as JSON. The `code-health` agent skill (`.claude/skills/code-health`) does this, summarizes it and ranks refactoring candidates.
