---
name: code-health
description: "Measure NymBroker code health — method length, cyclomatic and cognitive complexity, nesting, parameter counts, type/file size, cross-file duplication — and report ranked refactoring opportunities. Use when the user asks about code health, code quality, complexity, function size, hotspots, technical debt or refactor candidates, or when CodeHealthTests fails. Read-only: it changes no code unless the user then asks for a refactor."
---

# Code health

Measure, read the hotspots, recommend. Do **not** change code in this skill; refactors are a follow-up the user picks.

The metrics live in one place: `NymBroker.Tests/CodeHealth/CodeMetrics.cs` (Roslyn, syntax only). `CodeHealthTests` uses them as a gate in every `dotnet test` and in CI; this skill uses the same code for the full report. The gate, the exceptions and what each metric counts: [docs/architecture.md#code-health](../../../docs/architecture.md#code-health).

## 1. Measure

```bash
R=<scratchpad>/code-health.json
NYMBROKER_CODE_HEALTH_REPORT="$R" dotnet test --project NymBroker.Tests -- --filter-class "*CodeHealthTests"
node .claude/skills/code-health/scripts/summarize.js "$R"
```

(PowerShell: `$env:NYMBROKER_CODE_HEALTH_REPORT = $R` first.) The test writes the report before asserting, so it is there even when the gate fails. `NYMBROKER_CODE_HEALTH_SUMMARY=<file>` appends the Markdown summary CI puts in the job summary.

What counts as production code, and how `#if` and generated files are treated: [docs/architecture.md#code-health](../../../docs/architecture.md#code-health). The report has every method, including property code that isn't trivial (`lines`, `cc`, `cognitive`, `nesting`, `parameters`, `awaits`, `file:line`, and the `id` that an exception refers to), type (lines, members, fields, largest constructor), file (lines, code lines), duplicated block of 10 or more code lines in production code (`lines`, and `locations` with the range of each copy), and code that could not be measured (`unmeasured`).

## 2. Judge

Report production code (Core, endpoints, stores, `shared/`) separately from `NymBroker.Tests` and `samples/`; only production drives recommendations.

- **Target bands and the gate** are the `Metrics` table and constants in `CodeHealthGate` (good / acceptable per metric, type size, duplication %); the gate is the top of the acceptable band. Anything above it that is not in `CodeHealthTests.Exceptions` fails the build — name it first.
- **Exceptions**: each has a reason why splitting would make the code worse (shipped public API parameter lists, single SQL scripts). Check each is still needed and its ceiling still equals the method's value; never propose a new exception where a split works. `CodeHealthTests.LargeTypes` is the same kind of ratchet for the types that were too large when partial classes began to be added up; it is empty today.
- **Upper acceptable band** (close to the gate): the refactoring candidates. Count per metric how many methods are good / acceptable / warning (for parameters without constructors, which aren't gated on them); that shows whether a problem is a few hotspots or spread out. Compare with the baselines below.

| When | Methods | Max lines | Max cc | Max cognitive | Max nesting | Largest type | Duplication |
|---|---|---|---|---|---|---|---|
| 0.22.1 (Nov 2026) | 761 | 119 | 36 | 38 (`RouteAndDispatchAsync`) | 4 | 868 | 8 blocks |
| Hotspot refactor, gate added (Nov 2026) | 781 | 63 | 16 | 20 (`CronSchedule.FindNext`) | 4 | 868 | 5 blocks |
| Targets of #112 (Nov 2026) | 821 | 47 | 10 | 14 (`CronSchedule.GetNextOccurrence`) | 3 | 437 | 0.95 % |
| Gate at the acceptable band (Nov 2026) | 1144 | 30 (46 in an SQL exception) | 10 | 10 (`FileEndPoint.ProcessChannelAsync`) | 2 | 466 | 0.74 % |
| `NymBrokerImpl` split (#259); partial classes added up (Dec 2026) | 1531 | 30 (46 in an SQL exception) | 10 | 11 (`FileEndPoint.ProcessFilesAsync`) | 2 | 925 (`NymBrokerBuilder`; `NymBrokerImpl` 446) | 0.35 % |
| `NymBrokerBuilder` split (#281) (Dec 2026) | 1568 | 30 (46 in an SQL exception) | 10 | 11 (`FileEndPoint.ProcessFilesAsync`) | 2 | 662 (`SqliteEndPoint`; `NymBrokerBuilder` 496) | 0.34 % |
| Property code measured (#336: 21 more methods, none near a limit); duplicates compared by tokens (#338: 0.34 % → 0.41 %, the same code) (Dec 2026) | 1592 | 30 (46 in an SQL exception) | 10 | 11 (`FileEndPoint.ProcessFilesAsync`) | 2 | 557 (`SqliteEndPoint`) | 0.41 % |
| `SqliteEndPoint` split; the SQL endpoints open connections through `QueueTableSchema` (Dec 2026) | 1596 | 30 (46 in an SQL exception) | 10 | 11 (`FileEndPoint.ProcessFilesAsync`) | 2 | 496 (`NymBrokerBuilder`) | 0.41 % |
| `RabbitMqEndPoint` (495) split into `RabbitMqConsumer` and a thin endpoint (Dec 2026) | 1599 | 30 (46 in an SQL exception) | 10 | 11 (`FileEndPoint.ProcessFilesAsync`) | 2 | 496 (`NymBrokerBuilder`) | 0.41 % |

## 3. Read before recommending

Open every method in the top ~6 by cognitive complexity and length; never recommend from numbers alone. For each, name a concrete, behaviour-preserving change:

- Separate stages into methods named after what they do (as the pipeline in `MessageProcessor` now is).
- Repeated decision logic → one helper (e.g. `SettlementFor` / `SettleFailureAsync` for the settlement rule).
- Parameter groups that travel together → a small private record (e.g. `CronField`).
- High score from flat loops is lower risk — say so and rank it lower.
- Duplication between endpoint or store packages → `shared/` (see `shared/README.md`); duplicated tests across stores → a contract base class (`ScheduleStoreContractTests`, `IdempotencyStoreContractTests`).

## 4. Report

1. Short verdict, and whether `CodeHealthTests` passes.
2. Production scorecard table, plus one line each for tests and samples.
3. Ranked refactoring opportunities with clickable `file:line`, metrics, and the specific change.
4. Refactors touching the broker pipeline, an endpoint or a store need `./scripts/test-all.ps1`; hot-path changes the benchmark before and after ([docs/benchmarks.md](../../../docs/benchmarks.md)).
5. If a refactor renamed or moved an excepted method, or changed its parameters, correct the identity in its entry. If it brought the method down, lower its ceiling in `CodeHealthTests.Exceptions`, or remove the entry once it is within the band; add a baseline row above.
