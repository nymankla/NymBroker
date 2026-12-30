---
paths:
  - "NymBroker.Core/Scheduling/**"
  - "NymBroker.Core/Impl/ScheduledActionHandle.cs"
  - "NymBroker.Core/Impl/ScheduledActionRunner.cs"
  - "NymBroker.Core/Impl/NymBrokerImpl.Scheduling.cs"
  - "NymBroker.Core/Factory/NymBrokerBuilder.Scheduling.cs"
  - "NymBroker.Core/Factory/ScheduledActionRegistrations.cs"
  - "NymBroker.Scheduling.*/**"
  - "shared/Scheduling/**"
---

## Scheduled actions

Interval actions fire on a timer; cron actions use the internal `CronSchedule` (`NymBroker.Core.Scheduling`, Cronos-compatible, local time zone; Cronos is only a test oracle). Each runs in a `ScheduledActionHandle`. Public API is the builder only: `AddScheduledAction(TimeSpan | cron, Func<IServiceProvider, CancellationToken, Task>)` runs each occurrence in a new async DI scope (`ScheduledActionRegistrations.RunScopedAsync`); inside, actions are `Func<CancellationToken, Task>` and each run is awaited. The internal broker still starts an action added after `StartAsync` at once (tests use it). They live in `ScheduledActionRunner` (#259; `NymBrokerImpl` only passes registrations on), whose `_actions` and `_active` (null = not running) are guarded by `_lock` — a sync `Lock`, never held across an await, and not the turn of `LifecycleRequests`, so `AddScheduledAction` stays non-blocking and cannot deadlock against `StopAsync`. A throwing run → `LogError`, schedule continues; unexpected loop end → `LogCritical`; `ScheduledActionHandle.StopAsync` logs instead of rethrowing, so `StopAsync` never throws because of an action, and abandons an action that still runs `StopTimeout` (30 s) after its cancellation (#322; the wait is `LoopStopTimeouts.EndsOrIsAbandonedAsync`, shared with the endpoints and the wire tap). `StartLoop` starts every kind; cron and named actions share `RunOccurrencesAsync` over a `ScheduleTiming` (`CronTiming`, or `GridTiming` = multiples of the interval since the Unix epoch, whole ms); `DelayUntilAsync` waits in steps of at most `MaxScheduleDelay` (1 day) because `Task.Delay` rejects > ~49 days.

Named actions (`AddScheduledAction(name, interval | cron, action, configure?)`, RS0026 suppressed: the overloads differ in a required parameter): the builder validates the name (`ScheduledActionName`: ≤ 200 chars, no control chars, unique case-insensitively) and options; the broker's `AddNamedScheduledAction` claims each occurrence with `IScheduleStore.TryClaimAsync(name, utcOccurrence)` before running it (`RunClaimedOccurrenceAsync`). The claim counts as the run, whatever the outcome. Claim throws → `LogError`, occurrence skipped (never run unclaimed); lost claim → `LogDebug`. A store exception of any type while the schedule's token is cancelled is not a failure: it ends the loop through `RunScheduledLoopAsync` (`LogDebug`), since a provider may report cancellation as its own exception type. `MissedRunPolicy.RunOnce` → before the loop, `RunMissedOccurrenceAsync` reads `GetLastRunAsync` and runs `ScheduleTiming.FindMissed(lastRun, now, maxCatchUp)` (latest occurrence in (lastRun, now]) once; no recorded run → nothing to catch up; read failure → `LogError`, loop starts anyway. Store: `_scheduleStore`, default internal `InMemoryScheduleStore`, replaced by `SetScheduleStore` in the builder's factory when `AddScheduleStore(factory)` was called (the `NymBroker.Scheduling.*` packages do). Stores need no cleanup: one row per name.
