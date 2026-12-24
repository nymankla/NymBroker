# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository. Details about one project live in a `CLAUDE.md` in that project's folder (see [Where the details are](#where-the-details-are)) and are loaded when you work there.

## What this is

A .NET 11 message-processing framework following Enterprise Integration Patterns, shipped as NuGet packages. Messages travel as JSON envelopes:

```
Source endpoint → deserialize → filter → route / topic / consumer → destination endpoint
                                       ↕ aggregator / splitter
```

Endpoints: Memory, File (in Core), SQLite, PostgreSQL, SQL Server, MySQL, RabbitMQ, Azure Service Bus, Amazon SQS, HTTP (send only) (one package each). A transactional outbox (`IOutbox`) writes messages in the application's own database transaction; `IInbox` records a consumed message in it.

## Commands

Run from the solution root (`e:\utv\NymBroker`):

```bash
dotnet build                                                                  # must end with 0 warnings
dotnet test                                                                   # unit tests; integration tests are skipped
dotnet test --project NymBroker.Tests -- --filter-class "*SerializerTests"    # one class (Microsoft Testing Platform, see global.json)
./scripts/test-all.ps1                                                        # starts Docker containers, runs EVERY test incl. integration
./scripts/test-all.ps1 -Filter "*RabbitMqEndPointTests"                       # same, one class
./scripts/pack.ps1                                                            # packs all packages + artifacts/nymbroker-skills.zip
dotnet run -c Release --project samples/NymBroker.Benchmarks                  # throughput benchmark
dotnet run -c Release --project samples/NymBroker.Benchmarks -- --filter rabbit   # only matching scenarios
```

Integration tests run only when their variable is set — `test-all.ps1` sets all six.

Local Docker infrastructure for integration tests (ports, per-service setup scripts, `-Stop` scope): see [scripts/CLAUDE.md](scripts/CLAUDE.md). If `docker` cannot connect, Docker Desktop is not running.

## Solution layout

| Project | Role |
|---|---|
| `NymBroker.Idempotency.Sqlite` / `.Postgres` / `.SqlServer` / `.MySql` | Durable `IExpiringIdempotencyStore`s (`AddSqliteIdempotency` …) registered through Core's `AddIdempotencyStore`; independent of the endpoint packages. SQLite is restart-safe on one host only. The packages share `shared/Idempotency` (`IdempotencyStoreCore`, `IdempotencyDialect`): each adds its SQL, id type and claim |
| `NymBroker.Scheduling.Sqlite` / `.Postgres` / `.SqlServer` / `.MySql` | Durable `IScheduleStore`s (`AddSqliteScheduleStore` …) registered through Core's `AddScheduleStore`: named scheduled actions run once per cluster and catch up missed runs. One row per action name (`name`, `last_run_utc`), atomic forward-only claim; no cleanup. The packages share `shared/Scheduling` (`ScheduleStoreCore`, `ScheduleDialect`) |
| `NymBroker.Outbox.Sqlite` / `.Postgres` / `.SqlServer` / `.MySql` | Durable `IOutboxStore`s (`AddSqlServerOutbox` …) registered through Core's `AddOutboxStore`, which adds `IOutbox` and the hosted `OutboxDispatcher`. A row is inserted in the caller's `DbTransaction`, claimed with a lease (`READPAST` / `SKIP LOCKED`), sent through the broker and deleted; failures retry with backoff, then stay as failed. The packages share `shared/Outbox` (`OutboxStoreCore`, `OutboxDialect`): each adds only its SQL and parameter types |
| `NymBroker.Dashboard` | Read-only live web dashboard (`AddNymBrokerDashboard` / `MapNymBrokerDashboard`) |
| `shared/` | Internal source compiled into several packages through `Directory.Build.targets`, so they share code without a shared package or public API ([shared/README.md](shared/README.md)) |
| `NymBroker.Tests` | xUnit. Unit tests use Memory and SQLite `:memory:`; integration test classes need their `NYMBROKER_*` variable (their unit tests always run; the `*ScheduleStoreTests` share `ScheduleStoreContractTests`, the `*IdempotencyStoreTests` share `IdempotencyStoreContractTests` and the `*OutboxStoreTests` share `OutboxStoreContractTests`; SQLite always runs) |
| `samples/*` | Runnable apps — table in [docs/samples.md](docs/samples.md). Self-checking: `NymBroker.MediatRSample -- --demo`, `NymBroker.EfCoreTransactionSample` (needs SQL Server), `NymBroker.AwsSqsSample` (needs ElasticMQ), `NymBroker.RabbitSqlServerSample -- --demo` (needs RabbitMQ and SQL Server), `NymBroker.WebhookSample -- --demo`, `NymBroker.ResilienceSample`, `NymBroker.PayloadProtectionSample` |
| `skills/` | Agent skills for **client** apps (`nymbroker-*`); zipped by `pack.ps1`, attached to each GitHub release. Skills for developing *this* repo are in `.claude/skills/` (`write-endpoint`, `write-idempotency-store`, `add-database`, `work-issue`, `merge-dependabot`, `make-release`, `code-health`, `simpler-design`, `finish-change`); `.claude/settings.json` also enables Microsoft's `dotnet11` (new .NET 11 APIs) and `dotnet-upgrade` (incl. `migrate-dotnet10-to-dotnet11`) plugins from [dotnet/skills](https://github.com/dotnet/skills) |
| `docs/` | User documentation, index in [docs/user-guide.md](docs/user-guide.md) |

## Key abstractions

The broker starts a listener on every `IEndPointEventDriven` endpoint that isn't `WriteOnly` and wires it to `ProcessAsync`, which never throws (except for the broker's own cancellation) and returns a `ProcessResult` (`Completed` / `Retry` / `DeadLetter`) that the endpoint settles by. Which result each situation gets depends on `UsesNativeDeadLetter` (SQL tables, RabbitMQ, Service Bus: yes; Memory, File, SQS: no) — the table is in [docs/writing-an-endpoint.md](docs/writing-an-endpoint.md#native-dead-lettering-usesnativedeadletter); the pipeline stages are in [docs/architecture.md](docs/architecture.md#processing-a-message).

## Where the details are

| Working on | Read |
|---|---|
| Broker engine, envelope, routing, topics, consumers, idempotency, scheduling, splitter, health checks, configuration, Memory/File | [NymBroker.Core/CLAUDE.md](NymBroker.Core/CLAUDE.md) |
| A queue-table endpoint | `NymBroker.Endpoint.Sqlite/`, `.Postgres/`, `.SqlServer/`, `.MySql/` `CLAUDE.md` |
| HTTP | `NymBroker.Endpoint.Http/CLAUDE.md` |
| The dashboard | `NymBroker.Dashboard/CLAUDE.md`, [docs/dashboard.md](docs/dashboard.md) |
| RabbitMQ / Service Bus / SQS | `NymBroker.Endpoint.RabbitMq/`, `.AzureServiceBus/`, `.AwsSqs/` `CLAUDE.md` |
| A new endpoint or idempotency store | `.claude/skills/write-endpoint`, `.claude/skills/write-idempotency-store`, [docs/writing-an-endpoint.md](docs/writing-an-endpoint.md) |
| A new database (endpoint + idempotency, schedule and outbox stores) | `.claude/skills/add-database` |
| A GitHub issue (plan comment, then implementation) | `.claude/skills/work-issue` |
| Dependabot updates | `.claude/skills/merge-dependabot` |
| Architecture overview, quality gates, code-health limits | [docs/architecture.md](docs/architecture.md); measure and rank hotspots with `.claude/skills/code-health`; find simpler shapes (unions, duplicated decisions) with `.claude/skills/simpler-design` |
| User-facing behaviour | `docs/` — the docs describe the public contract; keep them in step with the code |
| Production configuration (TLS, secrets, permissions) | [docs/security.md](docs/security.md) |
| Release history and why things changed | [CHANGELOG.md](CHANGELOG.md), GitHub issues referenced as `#NN` |
| Checking that a change is done, before a commit, pull request or merge | `.claude/skills/finish-change` |
| Making a release | `.claude/skills/make-release` |

## Key design rules

- **Ask before architectural decisions** (new projects, public API shape, new dependencies) — built incrementally with explicit sign-off.
- **Never swallow exceptions silently** — every catch block and fire-and-forget boundary logs. `OperationCanceledException` from the component's *own* stop token is a clean exit; one raised by user code (e.g. an HTTP timeout) is a failure.
- DI: `Microsoft.Extensions.DependencyInjection` only (no Autofac). Serialization: `System.Text.Json` only (no Newtonsoft). Retries: Core's `RetryPolicy` (no Polly). No Cronos in packable projects. No Dapper. No Windows-only endpoints.
- **Package naming**: transports `NymBroker.Endpoint.<Transport>`, idempotency stores `NymBroker.Idempotency.<Db>`, schedule stores `NymBroker.Scheduling.<Db>`, outbox stores `NymBroker.Outbox.<Db>`, and the one dashboard package `NymBroker.Dashboard` (folder = project = package ID = namespace). Config type names (`"Sqlite"`, `"RabbitMq"`, …) are separate and stable, and each lives in its package's `<X>EndPointType` (Core's `EndPointType` keeps only `File` and `Memory`; its other members are `[Obsolete]`).
- New receiving endpoints implement `IEndPointEventDriven`, call the handler through `EndpointHandler.InvokeAsync` and settle by its `ProcessResult`; a lease-based queue uses a listener derived from `LeasedQueueListener`. `UsesNativeDeadLetter` only if the transport has its own dead-letter queue. Send-only sinks: plain `IEndPoint`, `Mode => WriteOnly`.
- Use C# unions (`union` types) when applicable: a value that is exactly one of a closed set of cases (results, outcomes, states) instead of an enum plus nullable fields or a class hierarchy, so a `switch` expression without a discard arm is checked for completeness (a `switch` statement is not). Public API changes still need sign-off.
- In production code, prefer `Span<T>` / `ReadOnlySpan<T>` parsing and processing over readability-oriented string materialization when either approach is reasonable; optimize hot paths first while keeping behavior and tests unchanged.
- Routes use `IRouteCondition` / `Func<JsonElement, bool>`; no XML/XSLT. `RouteContext` stays non-sealed with a virtual `Evaluate()`.
- Consumers are keyed services, key = `typeof(TConsumer).Name`.
- **`README.md` is also the NuGet readme**: every link in it must be absolute (`https://github.com/nymankla/NymBroker/blob/master/...`). Relative links are fine in `docs/`.
- **Versioning**: one `<Version>` in `Directory.Build.props` for all packages; the bump level is the user's call; never bump on an ordinary push. A breaking change needs a minor bump in 0.x. Public API is tracked by the PublicAPI analyzers (RS0016/RS0017 are errors).

## Definition of done

Before saying a change is finished (`.claude/skills/finish-change` runs the mechanical part as one script):

- [ ] `dotnet build` — **0 warnings, 0 errors** (RS0026 and nullable warnings count).
- [ ] Tests added or updated for the behaviour; `dotnet test` passes — it includes `CodeHealthTests`: a method above the acceptable band is split; an entry in `CodeHealthTests.Exceptions` needs a reason why splitting would make the code worse, and its ceiling is lowered when the method improves ([docs/architecture.md](docs/architecture.md#code-health)). If an endpoint, idempotency store or the broker pipeline changed: `./scripts/test-all.ps1` passes too. For a bug fix, the new test fails without the fix.
- [ ] Public API changed → `PublicAPI.Unshipped.txt` of that project (removals as `*REMOVED*<line>`); never delete lines from `PublicAPI.Shipped.txt` by hand.
- [ ] `CHANGELOG.md` → entry under `[Unreleased]` (Added / Changed / Fixed / Removed; mark breaking changes **Breaking** with the migration).
- [ ] User-visible behaviour → `docs/` updated; public API or setup the client skills describe → `skills/*/SKILL.md` updated; the project's folder `CLAUDE.md` updated if its internals changed.
- [ ] Samples that use the changed API still build (they are in the solution) and, for self-checking samples, still pass.
- [ ] Commit message explains why; `Fixes #NN` when it closes an issue. After pushing to `master`, tell the user what the next release needs (changelog, PublicAPI, version level).
