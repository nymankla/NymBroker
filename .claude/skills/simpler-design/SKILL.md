---
name: simpler-design
description: "Review NymBroker code for complexity a metric can't see — one choice modelled several times, an enum plus nullable fields that should be a union, values or flags that only make sense together, null-forgiving `!` and discard arms silencing the compiler, stringly-typed values, logic in the wrong layer, comments explaining what instead of why — and propose small, tested simplifications that follow this repo's CLAUDE.md rules. Use when asked to simplify, clean up, reduce complexity, find over-engineering or unnecessary code, make code more readable or safer, or where unions would help. Proposes first; changes code only when the user picks a proposal. Complements code-health, which measures size and branching."
---

# Simpler design

`code-health` measures size and branching. This skill looks at **shape**: code that is short and flat can still let wrong states be written, or say one thing three ways. Read the code; never propose from a search hit alone.

## 1. Scope

Ask what to look at if the request doesn't say: the current diff (`git diff master...`), one project, or the whole repo. For the whole repo, start where the logic is: `NymBroker.Core/Impl`, `NymBroker.Core/Endpoint`, `shared/`, then the endpoint packages. Read the project's folder `CLAUDE.md` first: much that looks odd is deliberate and explained there.

## 2. Look for these patterns

Copy the fix that already exists in this repo rather than inventing another.

| Smell | Simpler shape | Example in the repo |
|---|---|---|
| A value that is one of a few cases, each with its own data, held in an enum plus nullable fields or a tuple | A C# 15 `union` of nested records, read with patterns | `ProcessResult`, `QueueMessageOutcome` (`LeasedQueue.cs`), the private `Decoding` (`NymBrokerImpl.Processing.cs`) |
| The same decision made at several places from the same inputs | Decide once, name the result, apply it in one place | `SettlementFor` → `FailureSettlement` → `SettleFailureAsync` (`NymBrokerImpl.DeadLetter.cs`) |
| Values that always travel together as separate parameters or a tuple | A small private or internal record | `DeadLetterCause` (`NymBrokerImpl.DeadLetter.cs`), `TraceStamp` (`TraceContext.cs`) |
| Flags or nullable fields that are only valid together (`_listeningCts` + `_loop`, started + stopping) | One nullable object, or a union of the states; check the threading first | `FileEndPoint.Listener`, `RabbitMqSubscription` |
| `!` silencing the compiler after a check made elsewhere | Bind the value where it is checked and pass it on | `resilience.Throttle is not { } throttle` in `DispatchThrottledAsync` (`NymBrokerImpl.Resilience.cs`) |
| `_ =>` or `default:` standing for a known case, so a new case is handled wrongly without a warning | A switch expression that names every union case; for an enum, name every value and let the discard arm throw | `LeasedQueueListener.ToOutcome` |
| A repeated string literal with a fixed set of values | A constants class if it is written to the wire, logs or metrics; otherwise an enum | `DeadLetterReasons` |
| `object` where a few types are meant | A union or overloads, so other types fail the build | The two `PostRawAsync` overloads |
| Identical blocks in several endpoint or store packages | `shared/` (see `shared/README.md`) or a Core base class, only when the copies must change together | `OutboxStoreCore` + `OutboxDialect`, `LeasedQueueListener` |
| Logic in the wrong layer: an endpoint that decides how a failure is settled or runs its own poll loop; a send that bypasses the pipeline | Core decides, endpoints only settle by `ProcessResult`; sends go through `SendAsync` / `SendBatchAsync` | `EndpointHandler.InvokeAsync`, `NymBrokerImpl.Sending.cs` |
| Comments that restate the code | Delete, or replace with the reason | Keep "why" comments such as "a shutdown says nothing about the downstream" in `DispatchThroughBreakerAsync` |
| Dead code | Delete it and its tests. The build already reports unused private members (IDE0051, IDE0052), so look for `internal` members used only by tests | |

Searches to start from (production code only):

```bash
P=(--type cs --glob '!NymBroker.Tests/**' --glob '!samples/**' --glob '!**/bin/**' --glob '!**/obj/**')
rg -n '\benum \w+|\bunion \w+' "${P[@]}" .                 # choices already modelled
rg -n '\(\w+\? \w+, \w+\? \w+\)' "${P[@]}" .               # nullable pairs
rg -n 'private (volatile )?bool _\w+' "${P[@]}" .          # flags
rg -n '\w!\.|\)!\.|\w!;|\?\? \[\]|\?\? Guid\.Empty' "${P[@]}" .   # compiler silenced
rg -n '^\s*(_ =>|default:)' "${P[@]}" .                    # discard arms
rg -n '\bobject\?? \w+' "${P[@]}" .                        # untyped values
```

For duplicates, use the duplicated blocks in the `code-health` report.

### Union traps

Use a union where it makes code simpler or safer; don't rewrite working code only to use one.

- Only a switch **expression** is checked for a missing case (CS8509, an error here). A switch **statement** that misses a case compiles without a warning, so prefer an expression, or review the cases by hand.
- A union is a struct: `default` holds no case, and a switch expression over it throws `SwitchExpressionException`. Document that it is never produced, as `ProcessResult` does.
- Its built-in `Value` is the **case object**, not the payload. Read payloads with patterns (`is ProcessResult.Retry retry`).
- `Task.FromResult` needs the union as type argument (`Task.FromResult<ProcessResult>(...)`), or it infers the case type.
- `b ? null : new U.A(1)` assigned to a `U?` wraps the null in a union instead of giving a null `U?` (CS8604). Write `b ? (U?)null : new U.A(1)`.
- `System.Text.Json` writes a union as its case without a discriminator and can't read back one with several object cases. Never put a union in the envelope, settings or dashboard JSON without a round-trip test.

## 3. Judge before proposing

Propose a change only if it does at least one of these: makes a wrong state impossible to write, removes a real duplicate, removes code, or moves logic where it can be tested. Leave alone:

- **Shipped public API** (`PublicAPI.Shipped.txt`), unless the gain is worth a breaking change. Say that it is breaking and needs a minor bump; the user decides.
- **Settings classes**: mutable and nullable because they are bound from JSON. "Exactly one of these" belongs in their validation (`AwsSqsSettings.Validate`).
- **Contracts**: the envelope format, metric names and tags, config type names (open strings on purpose), and enum values stored in tables (`QueueMessageStatus`).
- **SQL that looks alike** across databases: the dialects differ in locking and types.
- **Hot-path code** written for allocations (`ProcessingRun`, `MessageLogScope`, `EnvelopeWriter`), unless the benchmark shows no loss.
- Plain enums without per-case data: an enum is already the right tool.
- Anything whose only gain is a style preference the analyzers don't enforce.

A new project, dependency or public type needs the user's sign-off before any code.

## 4. Report, then change only what the user picks

1. One line per finding: smell, clickable `file:line`, what goes wrong today (a concrete wrong state or a real bug, if there is one), the simpler shape, its size (files touched), and whether it changes the public API.
2. Rank by safety gain first, then by code removed. Say which findings depend on each other.
3. Recommend where to start, and offer to open one GitHub issue per finding (`work-issue` takes it from there).

For each change the user picks: its own branch, tests for the current behaviour first when the code is untested, then the change, then the `finish-change` checklist. One finding per pull request.
