---
paths:
  - "NymBroker.Core/Outbox/**"
  - "NymBroker.Core/Idempotency/IInbox.cs"
  - "NymBroker.Core/Impl/MessageSender.cs"
  - "NymBroker.Core/Factory/NymBrokerBuilder.Outbox.cs"
  - "NymBroker.Core/Factory/BrokerServices.cs"
  - "NymBroker.Outbox.*/**"
  - "shared/Outbox/**"
---

## Transactional outbox and inbox (#114, `Outbox/`, `Idempotency/IInbox.cs`)

- `IOutbox` (internal `Outbox`, registered by `AddOutboxStore`) asks the broker's `MessageSender` for the envelope (`CreateOutboxMessage` runs `ResolvePostTarget` and `NewContext`, so unknown/read-only endpoints and bytes throw before anything is written; deferred posts set `Created` as `PostDeferredAsync` does) and passes it to `IOutboxStore.AddAsync` in the caller's `DbTransaction`. No splitting through the outbox.
- `OutboxDispatcher` (`BackgroundService`, added by `Build()` after `NymBrokerHostedService` so it starts after and stops before the broker) loops `DispatchBatchAsync`: claim (new claim id per batch) → for each row in id order `SendFromOutboxAsync` (output transformer; a `DeliverAt` still in the future on the broker's clock goes through `SendDeferredAsync`, so never early) → `MarkSentAsync` (delete). Unknown endpoint at send → `MarkFailedAsync` + `LogError`. Send failure → `RetryLaterAsync` with `OutboxOptions.RetryDelayAfter(attempt)` + `LogWarning`, or at `MaxAttempts` `MarkFailedAsync` + `LogError`. Outcome writes use their own 10 s token (a send that worked is recorded during shutdown); a failed write → `LogError`, the lease expires and the row is sent again. Stop during a batch → the rest `ReleaseAsync` (attempt not counted). Claim failure → `LogError`, retried after max(5 s, `PollInterval`); unexpected loop end → `LogCritical`. Delivery is at least once by design.
- `IInbox` (internal `Inbox`, always registered) resolves `IIdempotencyStore` lazily and calls `ITransactionalIdempotencyStore.CompleteInTransactionAsync` in the consumer's transaction; no store or a non-transactional one → `InvalidOperationException`; `Guid.Empty` → no-op. The broker still calls `CompleteAsync` afterwards (harmless); `ReleaseAsync` never deletes a completed row, so a consumer that committed and then threw is not processed again.
