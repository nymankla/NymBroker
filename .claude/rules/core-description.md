---
paths:
  - "NymBroker.Core/Description/**"
  - "NymBroker.Core/Impl/NymBrokerImpl.Description.cs"
---

## Description (`NymBrokerImpl.Description.cs`, #129)

`Describe()` builds a `BrokerDescription` (`Description/`, records with `required init` properties so fields can be added without breaking) from the registries as they are: they are immutable and replaced on write, so no lock except `_scheduleLock` to read `_scheduledActionInfos`. Endpoint `Kind` is the class name without `QueueEndPoint` / `EndPoint` (`EndpointKind`). Route and topic conditions become text through the internal `IDescribedRouteCondition` (explicitly implemented by the built-in conditions; a custom one shows its type name). Every scheduled action registers a `ScheduledActionInfo` (name, schedule text, `ScheduleTiming` for the next run, missed-run policy) in `RegisterScheduledAction`; an unnamed interval action has no next run (it counts from start). Consumers come from `ConsumerDispatcher.Registrations`. `INymBroker.Describe` is a default interface member that throws `NotSupportedException`, so custom brokers still compile.
