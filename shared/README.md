# Shared source

Internal source files compiled into several packages (see `Directory.Build.targets`), so the packages share code without
a shared package or public API. Everything here must stay `internal`. The types have the same full name in each
assembly, so tests reach them through a forwarding member on the package's own SQL class.

| Folder | Compiled into |
|---|---|
| `Postgres`, `SqlServer`, `MySql` | every project for that database |
| `Stores/Postgres`, `Stores/Sqlite`, `Stores/Pooled` | the idempotency, schedule and outbox stores for that database (`Pooled`: SQL Server and MySQL) |
| `Stores/Common` | every idempotency, schedule and outbox store (`StoreConnection`: a pooled connection or a lease on a shared one; `StoreCommand`: provider-neutral commands and parameters) |
| `Idempotency` | every idempotency store (`IdempotencyStoreCore` + `IdempotencyDialect`: claim, complete, release, cleanup and `CompleteInTransactionAsync`, #143; each package adds its SQL, id type and claim; `TransactionalCompletion`: the in-transaction Complete for `IInbox`) |
| `Scheduling` | every schedule store (`ScheduleStoreCore` + `ScheduleDialect`: last run and the once-per-cluster claim, #144; each package adds its SQL and parameter types) |
| `Outbox` | every outbox store (`OutboxStoreCore`: insert in the caller's transaction, claim and outcome writes; `OutboxDialect`: per-database claim ids, times and claim) |
| `Queue` | the four queue-table endpoints (`QueueTableListener`: the `LeasedQueueListener` over an endpoint's `QueueTableOperations` delegates, #145, which hands a claimed batch over sorted by `QueueId`, #197, and stores the whole of a failed split message before its outcome, #254; its `StartListeningAsync` / `StopForDisposeAsync`: no start once the endpoint is being disposed; its `CheckHealthAsync` / `SelectOneAsync`: the health check, unhealthy when the loop ended without `StopListeningAsync` (#257), otherwise the endpoint's probe or `SELECT 1`; `QueueTableSchema`: opens a connection and creates the table on the first one, with a `<Db>QueueSchema` per database; `QueueConnectionString.Require`: the required-connection-string check at registration and in the constructors, #154) |
| `Listening` | `NymBroker.Core` and every endpoint package that receives (`ListenerHandlers`: a stop that an endpoint's own handler awaits returns after 3 seconds instead of waiting for that handler) |
| `Inspection` | the four queue-table endpoints (`IQueueInspector`: argument checks, cursor format, counts, page loop; `IQueueReplayer` and `IQueueFailedRemover`: `QueueReplaySelection` checks the selection and builds the result; the SQL and parameter binding stay in each endpoint). Every endpoint's `InspectCounts` must return the columns in the order pending, in progress, failed, completed, deferred |
