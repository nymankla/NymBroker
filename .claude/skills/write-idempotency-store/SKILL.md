---
name: write-idempotency-store
description: Implement a durable, database-backed NymBroker IIdempotencyStore (idempotent receiver) in its own optional project, e.g. NymBroker.Idempotency.Postgres or NymBroker.Idempotency.Sqlite — settings, atomic claim SQL, complete/release, cleanup service, builder extension, tests and docs. Use when the user asks to add, write or create an idempotency store / idempotency database / duplicate-detection store for a database (PostgreSQL, SQLite, MySQL, Redis, ...), or works on issues #56 / #57.
---

# Write a NymBroker idempotency store

The reference implementation is **`NymBroker.Idempotency.SqlServer`** (#55). Copy its structure file for file; only the SQL and connection handling change per database. **Read these before writing code:**

- `NymBroker.Core/Idempotency/IIdempotencyStore.cs`: the contract.
- `NymBroker.Core/Impl/NymBrokerImpl.Idempotency.cs`: how the broker calls the store.
- `NymBroker.Idempotency.SqlServer/*.cs` and `NymBroker.Tests/SqlServerIdempotencyStoreTests.cs`.
- `docs/reliability.md#duplicate-detection`: the user-facing semantics.

## 1. The contract the store must keep

The interface is two-phase and async:

```csharp
ValueTask<IdempotencyClaimResult> TryClaimAsync(Guid messageId, CancellationToken ct); // Claimed | Duplicate | InProgress
ValueTask CompleteAsync(Guid messageId, CancellationToken ct); // handled: remember for the TTL
ValueTask ReleaseAsync(Guid messageId, CancellationToken ct);  // will be retried: forget an OPEN claim
```

| Situation when claiming | Result |
|---|---|
| No row, or the row has expired (TTL over, or lease abandoned) | `Claimed`, written as InProgress with `expires = now + lease` |
| Live row with status Completed | `Duplicate` |
| Live row with status InProgress | `InProgress` |
| The conflicting row vanished mid-claim | `InProgress`; the broker returns `Retry`, which is safe |

Rules every implementation must follow:

- **The claim is atomic across processes.** Two concurrent claims of one ID, from any number of instances, give exactly one `Claimed`. Use the database's own primitive, never read-then-write in application code:
  - SQL Server: `UPDATE … WITH (UPDLOCK, ROWLOCK) WHERE expired`, then `INSERT` and catch PK violations 2601/2627.
  - PostgreSQL / SQLite: `INSERT … ON CONFLICT (message_id) DO UPDATE SET … WHERE <expired> RETURNING`.
- **One `expires_at_utc` column** serves both states: the lease end while InProgress, the TTL end once Completed. "Live" means `expires_at_utc > now`, and cleanup is one range delete.
- **`CompleteAsync` must record the ID even if the row is gone** (the lease expired and cleanup ran): it is an upsert.
- **`ReleaseAsync` deletes only InProgress rows**, never Completed ones.
- **Use the database server's clock** (`SYSUTCDATETIME()`, `now()`, `unixepoch()`), not `DateTime.UtcNow`, so instances with skewed clocks agree.
- **Inline the status values as literals** (1 InProgress, 2 Completed), and quote and validate the table name. Never interpolate user values other than the validated, quoted identifier.
- **Let exceptions propagate.** The broker logs them and returns `Retry` (fail closed), so the store must not swallow or log them itself.
- **Make it thread-safe**, using pooled connections per operation. For SQLite, use one connection serialized by `SemaphoreSlim(1,1)`, as in `SqliteEndPoint`; `:memory:` needs a single persistent connection.

The broker, not the store, decides when to complete or release, skips `Guid.Empty`, and claims split messages only after reassembly. Don't duplicate any of that in the store.

## 2. Project layout (one project per database)

New project **`NymBroker.Idempotency.<Db>`**, namespace `NymBroker.Idempotency.<Db>`:

| File | Content |
|---|---|
| `NymBroker.Idempotency.<Db>.csproj` | Reference `NymBroker.Core` plus the driver, at the same version as the matching endpoint project. Add `InternalsVisibleTo NymBroker.Tests`. Do **not** reference the endpoint project (`NymBroker.Endpoint.<Db>`). |
| `<Db>IdempotencySettings.cs` | `ConnectionString`, `TableName`, `Ttl` (24 h), `LeaseTimeout` (5 min), `AutoCreateTable` (true), `CleanupInterval` (10 min; `Zero` disables it), `CleanupBatchSize` (1000), and `Validate()` throwing `ArgumentException`, which calls the shared `ExpiringStore.ValidateTimes`. Use whole seconds if the database's date arithmetic needs integers. |
| `<Db>IdempotencySql.cs` | Internal static SQL builders: `CreateSchema`, `Claim`, `Complete`, `Release`, `DeleteExpired`, plus identifier quoting, which forwards to `shared/<Db>/` if the database has it there (tests call the forwarding member, because a shared type's name is ambiguous across assemblies). |
| `<Db>IdempotencyStore.cs` | Public `IExpiringIdempotencyStore` and `ITransactionalIdempotencyStore` (`NymBroker.Core.Idempotency`), every member delegating to the shared `IdempotencyStoreCore<TConnection>` (`shared/Idempotency`, #143): claim, complete, release, `DeleteExpiredAsync` and `CompleteInTransactionAsync` (so `IInbox` works). The store supplies `IdempotencyStatements` (Complete with `@id`, `@ttlSeconds`; Release with `@id`; DeleteExpired with `@batchSize`), a nested `IdempotencyDialect` (`Id`: how the table stores the id; `ClaimAsync`: the claim, ideally one statement returning `IdempotencyDialect.ClaimedCode` / `DuplicateCode` / `InProgressCode` read with `FromCode`; `DeleteBatchAsync` only if the SQL selects its count), `ExpiringStoreTimes`, an open function returning a `StoreConnection` (`shared/Stores/Common`), and an ensure-schema function: Core's `AsyncOnce` (`_schema.RunAsync(this, static (self, ct) => self.CreateSchemaAsync(ct), ct)` when `AutoCreateTable`). Copy `NymBroker.Idempotency.SqlServer`. Reuse `shared/Stores/` for connections and schema setup. Source in `shared/` is compiled in by `Directory.Build.targets` (see `shared/README.md`), which needs a line for a new database. No cleanup service of its own: Core's generic one calls `DeleteExpiredAsync` on `CleanupInterval`. |
| `NymBrokerBuilder<Db>IdempotencyExtensions.cs` | `Add<Db>Idempotency(this NymBrokerBuilder, settings?)`, described below. |

The extension method:

```csharp
var s = settings ?? new <Db>IdempotencySettings();
s.Validate();                                                  // fail at registration
builder.Services.RemoveAll<<Db>IdempotencySettings>();
builder.Services.AddSingleton(s);
// Core registers the store as a singleton, wires it into the broker, and adds the cleanup hosted service when
// CleanupInterval > 0 (failures logged, retried next interval).
return builder.AddIdempotencyStore(
    sp => new <Db>IdempotencyStore(s, sp.GetRequiredService<ILogger<<Db>IdempotencyStore>>()), s.CleanupInterval, s.TableName);
```

Wire it in:
- Add the project to `NymBroker.slnx`, next to the other `NymBroker.*` projects.
- Add a `ProjectReference` from `NymBroker.Tests`.
- `scripts/pack.ps1` picks up every `NymBroker.*` folder automatically. Check that `.\scripts\pack.ps1` (without a bump flag) lists the new package.
- If you edit `.slnx` or `.csproj` files from Windows PowerShell 5.1, don't leave a UTF-8 BOM behind.

## 3. Schema

```
message_id      <uuid type>    PRIMARY KEY
status          small int      CHECK (status IN (1, 2))
expires_at_utc  timestamp      NOT NULL       -- index this for cleanup
created_at_utc  timestamp      NOT NULL DEFAULT now
```

`CreateSchema` must be idempotent: `IF NOT EXISTS` / `CREATE TABLE IF NOT EXISTS`, and the same for the index. Two stores on one table must both start cleanly, **also concurrently** (instances starting together): `IF NOT EXISTS` alone races. SQL Server: wrap each CREATE in `TRY`/`CATCH` ignoring 2714 (table) / 1913 (index); PostgreSQL: run the schema in a transaction after `pg_advisory_xact_lock(hashtext(@lockKey))`. Test it with 8 stores claiming at once on a fresh table.

## 4. Tests: `NymBroker.Tests/<Db>IdempotencyStoreTests.cs`

Derive from `IdempotencyStoreContractTests`, like `SqlServerIdempotencyStoreTests`. It holds the database behaviour every store must have — claim → InProgress → complete → Duplicate; release and reclaim (never forgetting a completed row); complete without a row; lease takeover; TTL expiry; `DeleteExpiredAsync` in batches; auto-create across stores; exactly one winner among concurrent claims; two brokers on one table consuming a message once — so you only implement:

- `RequireDatabase()`: `Assert.SkipUnless` on the existing variable (`NYMBROKER_POSTGRES_CS`, …); empty for SQLite, which always runs.
- `CreateStore(ttl, lease, shared)`: a unique table per test instance (`nb_idem_<guid>`); `shared` = a store other instances can reach (SQLite: a temp file instead of `:memory:`).
- `AddStore(builder)`, `CountRowsAsync()`, `DropTableAsync()`, `OpenSharedConnectionAsync()` (a connection to the shared database, for the transactional-completion test).

Add to the subclass only what is specific to the database: settings validation (also at registration), seconds rounding if used, table-name quoting, the registration of `IIdempotencyStore` plus the cleanup service (`CleanupInterval = Zero` registers none), and for a server database, 8 stores auto-creating one fresh table at once.

Core's broker flow is already covered by `IdempotentReceiverTests` (in-memory store); don't re-test it per database.

## 5. Docs

- `docs/reliability.md` (Duplicate detection): add the database to the store list.
- The package tables in `README.md` and `docs/getting-started.md`.
- Root `CLAUDE.md`: the `NymBroker.Idempotency.*` solution-layout row.
- `skills/` that list the stores (`grep -l Idempotency skills`).

## 6. Done when

- [ ] `dotnet build` has 0 warnings, and every sample under `samples/` builds.
- [ ] `dotnet test` is green **with and without** the integration env vars. Start the database with `scripts/setup-<db>.ps1`.
- [ ] Run the new test class several times: the concurrency and expiry tests must not be flaky.
- [ ] Commit on a branch with `Fixes #<issue>`. Don't bump the version. Per CLAUDE.md, on push remind the user about the changelog, `PublicAPI.Unshipped.txt` and the next release's version.
