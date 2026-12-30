# Changelog

Notable changes to NymBroker are documented here. This changelog follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.38.1] - 2026-12-30

### Fixed

- `StopListeningAsync` of an endpoint, awaited by the handler of one of its own messages, never returned with the SQL, RabbitMQ, SQS and Service Bus endpoints, and took 40 seconds with Memory and File: the endpoint waited for the handler, and the handler for the endpoint. It now returns after 3 seconds at the latest, with a warning, and the endpoint finishes stopping once the handler has returned. `StartListeningAsync` there throws until then, because the endpoint is still listening.
- `INymBroker.StopAsync` awaited by a scheduled action took 30 seconds, and then logged that the action was abandoned: the broker waited for the action, and the action for the broker. It now works as in a message handler: `StopAsync` returns after 3 seconds at the latest, with a warning, and the broker finishes stopping once the action has returned. An action can restart the broker with `StopAsync` and then `StartAsync`; after a stop from outside, such as the host's at shutdown, its `StartAsync` throws an `InvalidOperationException`.
- A message handler that restarted the broker with `StopAsync` and then `StartAsync` never returned, and the broker stayed stopped: the start waited for the stop, and the stop for the handler. `StartAsync` now returns at once there, and the broker starts again in the background once the handler has returned and the stop has finished. A stop from outside a handler, such as the host's at shutdown, wins: the broker stays stopped, and a handler's `StartAsync` after it throws an `InvalidOperationException`.
- `INymBroker.StopAsync` awaited by a message handler, such as a consumer that acts on a shutdown command, never returned with the SQL, RabbitMQ, SQS and Service Bus endpoints, and took 40 seconds with Memory and File: the broker waited for the handler, and the handler for the broker. It now returns after 3 seconds at the latest, with a warning, and the broker finishes stopping once the handler has returned. `IHostApplicationLifetime.StopApplication()` is still the way to stop an application from a handler.
- Stopping a RabbitMQ endpoint twice at the same time, for example with `StopListeningAsync` and `DisposeAsync`, could throw an `ObjectDisposedException` or log a warning that the consume channel could not be closed. The second stop now waits until the first has finished. A start while a stop was still closing the channel could have its new channel closed; it now throws, as for any endpoint that is still listening.
- `AwsSqsEndPoint` and `AzureServiceBusEndPoint` threw an `ObjectDisposedException` when they were disposed twice, or when `StopListeningAsync` was called while they were being disposed. Both are now harmless. Starting a disposed endpoint still throws.
- A Memory or File endpoint that was stopped twice at the same time and started again as soon as one stop had returned could lose track of the new listener, which then went on handling messages and could not be stopped. On a Memory endpoint, the other stop could also close the new queue, so posting threw a `ChannelClosedException`.
- A RabbitMQ endpoint that was started while `DisposeAsync` waited for another stop kept its listener running after the dispose, and it could no longer be stopped. Starting an endpoint that is being disposed, or has been, now throws an `ObjectDisposedException`.
- When a cancellation callback that a message handler had registered threw while a SQL, RabbitMQ or SQS endpoint was stopping, the stop threw at once without waiting for the handler. It now waits, settles the message, and then throws.
- A SQL endpoint whose stop threw because of such a callback was reported as unhealthy ("listener stopped unexpectedly"), also after it had been started again.
- `RabbitMqEndPoint`, `AwsSqsEndPoint`, `AzureServiceBusEndPoint`, `SqliteEndPoint` and `PostgresEndPoint` left their connection open when stopping failed during `DisposeAsync`. The connection is now closed, and the failure is still thrown.
- A post that overlapped `DisposeAsync` could leave something open: its channel on a RabbitMQ endpoint, its sender on an Azure Service Bus endpoint, or its connection on a SQLite or PostgreSQL endpoint. On SQLite, the post could also throw although the message was stored.
- Disposing a RabbitMQ endpoint while a post was connecting to a server that didn't answer waited until the attempt timed out, which could take more than a minute. The dispose now cancels the attempt, and the post throws an `ObjectDisposedException`.
- Disposing a `SqliteEndPoint` twice at the same time: the second `DisposeAsync` returned at once, while a handler could still be running. It now waits too.
- A SQL endpoint could be started after it had been disposed, and nothing stopped its listener. `StartListeningAsync` now throws an `ObjectDisposedException`.
- Two starts of a Memory, File, RabbitMQ or SQL endpoint at the same time could both succeed, and one of the listeners could then never be stopped. The second now throws.
- An `AzureServiceBusEndPoint` or `PostgresEndPoint` that had not used its connection before it was disposed opened one for a later post or health check, and nothing closed it. After the dispose, a post now always throws an `ObjectDisposedException` and the health check reports the endpoint as unhealthy, also when the endpoint shares a client or data source that is still open. The health check of a disposed `SqliteEndPoint` does the same.

## [0.38.0] - 2026-12-29

### Changed

- **Breaking:** a message that a `LeasedQueueListener` gives back unhandled has its own outcome, `QueueMessageOutcome.GivenBack` (#299). Before, it was a `RetryLater` whose `Error` was null, so an outcome that lacked the text by mistake would not have counted as an attempt. `RetryLater.Error` can no longer be null. Upgrade all NymBroker packages together: an older `NymBroker.Endpoint.SqlServer` with the new Core counts an attempt for a message that was given back. Migration, only for an endpoint of your own that derives from `LeasedQueueListener`: replace `RetryLater { Error: null }` with `GivenBack`, and add that case where you switch over the outcomes. Code that reads only `Message`, `Status` and `Error` needs no change.

### Fixed

- Two topic subscribers with the same class name in different namespaces were mixed up (#287): the one registered last got the messages of both, without an error, or publishing failed with an `InvalidCastException` when they take different message types. `SubscribeWith` and `AddSubscriber` now throw for the second one, as `AddConsumer` does. An app that has this mix-up today fails when it is configured, until one of the classes is renamed.
- `SqliteEndPoint.ReadAsync` used up an attempt for every message in the claimed batch when the caller stopped early or cancelled, also for those it never returned (#298). After enough early stops, a listener's first failure moved such a message to Failed. Now only the message that the caller stopped on has used one.
- `SqliteEndPoint.ReadAsync` handed out messages whose lease had expired when the caller was slow, so they could be handled twice if another reader or listener used the same table (#307). It now stops when half of `LeaseTimeout` has passed and gives the rest back; call it again to get them.
- A start that failed while a scheduled action was publishing a message without its cancellation token never returned, and stopping the broker then hung too (#302). The message now fails and the action's error is logged, as for any other message received during a failed start.
- Stopping the broker cancelled a scheduled action only after the one before it had finished, so a slow action let the others go on running (#302). All of them are now cancelled at once. A cancellation callback of an action that throws no longer fails the stop; it is logged.
- A lease in SQLite could be up to a second shorter than `LeaseTimeout`, for the endpoint and the idempotency store (#324). With a timeout of 1 or 2 seconds, two listeners could handle the same message at the same time. A lease is now at least as long as configured, and less than a second longer.
- A copy for a background wire tap that arrived just as the broker stopped was dropped, with a warning that the tap's queue was full (#325). It is now sent inline.
- A scheduled action that ignored its cancellation token and never ended kept the broker from stopping (#322). The listeners were not stopped either, so the broker went on taking messages, and a failed start did not report its error. The broker now waits up to 30 seconds after the cancellation, then logs a warning and goes on.
- The database idempotency stores treated a message whose row has an unknown status as being handled elsewhere, so it was retried without an error that says why (#326). The claim now throws. It takes a table without NymBroker's `CHECK` constraint, or a newer version that adds a status.

## [0.37.0] - 2026-12-26

### Security

- **Breaking:** the dashboard without an authorization policy could answer remote requests as local ones (GHSA-67mv-3wwp-c4fh): through a reverse proxy on the same machine that sends neither `X-Forwarded-For` nor `Forwarded`, or through a web page that reaches it under a host name of its own (DNS rebinding). A dashboard with a policy was not affected. Without a policy it now answers:
  - only in the Development environment, because some proxies can't be told from a local caller;
  - only requests for `localhost`, a name under `.localhost` or a loopback address, without a `Via`, `X-Real-IP` or `X-Forwarded-…` header, and not over HTTP/1.0.

  Migration: add `.RequireAuthorization(...)` to `MapNymBrokerDashboard()`. If only trusted callers can reach the app, `AllowAnonymousRemoteAccess = true` opens the dashboard to everyone instead.

### Added

- `DeadLetterReasons.PayloadDeserializationFailed`: a payload that can't be read as the type a consumer or topic subscriber takes (#256).

### Changed

- **Breaking:** the token given to `StartAsync` now cancels only the start, as with `IHostedService` (#257). Before, cancelling it later, for example when a start timeout ran out, silently stopped the listeners and scheduled actions while the broker still counted as started and healthy. Azure Service Bus endpoints already ignored it. Migration: if you cancelled this token to stop the broker, call `StopAsync`. An app that starts the broker through the .NET host is not affected.
- **Breaking:** an input transformer on a File endpoint gets the file's bytes unchanged (#258), so a UTF-8 file that starts with a byte order mark, such as a CSV saved by Excel, now starts with one in the transformer too. Before, the endpoint removed it. Migration: add `.TrimStart('\uFEFF')` after `Encoding.UTF8.GetString(…)`. A transformer that reads UTF-16 files must decode them itself, with `Encoding.Unicode`.

### Fixed

- Replaying a failed split message lost it (#254). Only its last part was marked failed, because the others were completed by then, so the replay completed that part without calling the consumer.
  - On a SQLite, PostgreSQL, SQL Server or MySQL source, the failed row now holds the whole message, so it is listed and replayed like any other. If its parts were encrypted, the whole message is encrypted too.
  - RabbitMQ and Service Bus dead-letter the bytes they received and can't change them. When the broker has a dead-letter endpoint, a split message that must not be retried (for example `RetryOnFailure = false`) is now posted there whole instead of dead-lettered by the transport. When the retries are used up, the transport still dead-letters only the last part.
  - Rows that failed before the upgrade still hold only the last part. When such a part arrives without the others, the broker now logs it.
- A split message whose parts were encrypted was posted to the broker's dead-letter endpoint as plaintext, unless that endpoint was protected too (#254). It is now encrypted again first, as an unsplit message always was.
- The health check of a SQLite, PostgreSQL, SQL Server or MySQL endpoint reports a listener that has ended without being stopped as unhealthy (#257). Before, it only checked the connection.
- The File endpoint changed the bytes it read (#258): it decoded every file as text and encoded it as UTF-8 again, so bytes that aren't valid UTF-8 (Latin-1 text, compressed or binary data) were replaced before an input transformer saw them, and could not be recovered. The bytes are now passed on unchanged. An envelope that starts with a byte order mark, or is UTF-16 with one, is still read, now on every endpoint.
- A message whose payload doesn't fit the consumer's type is dead-lettered with the new reason `PayloadDeserializationFailed` instead of retried (#256): by the transport on a SQL, RabbitMQ or Service Bus source, otherwise to the broker's dead-letter endpoint. Before, a Memory or File source lost it, and other sources used up their retries on bytes that fail the same way every time. The same now applies to:
  - a payload of `null`, which was dropped without a log line;
  - a payload that a matching topic's subscribers can't read. It is checked before anything is sent, so the message is sent nowhere, as when a condition throws;
  - a split message's part that can't be read or isn't valid Base64.
- A File endpoint wrote messages directly under their final name, so a write that was interrupted left part of a message for the reader (#273). It now writes to a `.nymbroker-tmp` file in the same folder and renames it. A program of your own that watches the folder gets a rename event instead of a create event.
- A File endpoint didn't notice a file that was renamed into its `SearchPattern` until the next periodic scan, or ever with `PollInterval` zero (#273). Writing under another name and then renaming is how other programs should hand over files: on Linux, one that is still being written is read half-finished. See [File notes](docs/endpoints-and-configuration.md#file-notes).
- A File endpoint with a `SearchPattern` that also matches `.processed`, such as `*`, handled every file again on each scan (#273). `.processed` files are now never read.
- A batch on a SQLite, PostgreSQL, SQL Server or MySQL endpoint that took longer than `LeaseTimeout` (#271) was claimed again by another instance while it was still being handled. Two busy instances could go on like that without completing any message, and nothing was logged. The endpoint now starts no more messages of a batch when half of the lease has passed and gives the rest back to the queue, without using up one of their `MaxRetryCount` attempts. A batch that still outlasts its lease is logged as a Warning. `LeaseTimeout` should be at least twice the time one message takes; before, it had to cover the whole batch. If you have your own `LeasedQueueListener`, see [Writing an endpoint](docs/writing-an-endpoint.md): a `RetryLater` without an `Error` is now a message that was not handled.
- Messages posted to a RabbitMQ queue that had been deleted were lost, although `PostAsync` and `PostBatchAsync` succeeded and `DurablePublish` was on (#272). That included routes, dead letters and the outbox. The endpoint now notices, logs a Warning, declares the queue again and sends the messages once more; if that fails too, the call throws. With `DurablePublish = false` such messages are still lost without notice, as documented.
- An exception that a SQLite, PostgreSQL, SQL Server or MySQL listener gets while it is being stopped is logged at Debug (#274). Before, it was dropped without a trace, also when it was a real failure rather than the database driver's way to report the cancellation.
- A File endpoint stalled after a backlog that took longer than `PollInterval` (#275). Every poll queued the waiting files again, and each duplicate was then retried for about 0.4 seconds and logged as a Warning, although its file had been handled. After a backlog of 19 seconds, a new file could wait over a minute. A waiting file is now queued once, and a file that is already gone is skipped at once.
- A topic endpoint that fails no longer stops the topic's other endpoints and its `ISubscribe<T>` subscribers from getting the message (#255). Each failure is logged with the endpoint's name, and the message is settled once by the first one, as before. `PublishAsync(topicName, …)` and `PublishBatchAsync(topicName, …)` also deliver to every destination first and then throw the first failure; a batch goes on with its next message when a subscriber fails.

## [0.36.0] - 2026-12-22

### Added

- `WhenFrom(endpoint)` and `WhenNotFrom(endpoint)` on topics (`ITopicBuilder<T>`), so a topic that delivers to an endpoint the broker listens on can guard against a loop the way a route does (#244). They are AND-ed with the topic's other conditions, like `When`, and are the same as `.When(new FromRouteCondition(…))` / `.When(new NotFromRouteCondition(…))`. They are default interface members, so a class that implements `ITopicBuilder<T>` still compiles.
- `StartAsync` logs a warning for a route or topic that sends to an endpoint the broker listens on without excluding messages received there (#242). If the endpoint reads back what is sent to it, each copy is routed again without end. A route with `WhenFrom` or `WhenNotFrom`, a topic with `WhenNotFrom`, or a `WriteOnly` destination gives no warning, nor does a custom `IRouteCondition` or `RouteContext` subclass, which the broker can't look into. It is a warning, not an error, because the broker can't see whether an endpoint reads back: a File endpoint, for example, reads another folder by default.

### Changed

- A failed route destination is now settled like a failed topic or consumer (#241). Before, every source got `Retry`, so a Memory or File source lost the message, and the remaining routes, the topics and the consumer were skipped. Now the broker sends to every matching route and topic first; a destination that fails doesn't stop the others. Then the message is settled once, by the first failure:
  - On a SQL, RabbitMQ or Service Bus source, the result is still `Retry`, unchanged.
  - On a Memory, File or Amazon SQS source, the message goes to the broker's dead-letter endpoint with the new reason `DeadLetterReasons.RouteDeliveryFailed`. On SQS this replaces the redelivery after `RetryDelay`, as for a failed consumer or topic there.
  - `PublishAsync(message)` no longer throws when a route's destination fails; the message is dead-lettered, and `PublishAsync` throws only if that post fails too.
  - Several failed topics or routes now give one dead-letter copy instead of one per topic, so replaying it doesn't deliver the message twice to the destinations that succeeded.

### Fixed

- A route or topic condition that throws no longer sends the message to some destinations and then retries it (#240). The broker now checks every route and topic before it sends the first copy. When a condition throws, for example `GetProperty` on a property the message doesn't have, the message is sent nowhere and is dead-lettered with the new reason `DeadLetterReasons.RouteConditionFailed`: by the transport on a SQL, RabbitMQ or Service Bus source, otherwise to the broker's dead-letter endpoint. Before, the routes checked earlier had already sent it, and the source got `Retry`. A SQL source then sent one more copy on every attempt, and a Memory or File source lost the message. `PublishAsync(message)` no longer throws in this case; the message is dead-lettered, as it already is when a consumer fails.
- A plain `RouteContext` returned by an `AddRoute(() => …, r => …)` factory could still be changed by the app after `StartAsync` had checked it (#248). The broker now keeps its own copy. A `RouteContext` subclass is still used as it is, since its `Evaluate` may read its own state. A route whose destination is read-only when a message is sent now logs a warning and sends nothing, as a topic already did.
- A message filter could change which routes and topics matched by changing the message's address (#243). A filter that set `Address` to null or rewrote `Address.From` made `WhenNotFrom("X")` match a message received on `X`, so the loop guard let it go back to `X`. The broker now sets `Address.From` back to the endpoint the message was received on after the filters have run, so `WhenFrom` and `WhenNotFrom` on routes and topics always check the real source. Filters still see that source too.
- `Describe()` and the dashboard showed a route built from a `RouteContext` subclass as a route without a condition (#249). Its condition text now starts with the subclass's type name, AND-ed with any other condition, for example `BusinessHoursRouteContext and predicate`.

### Removed

- **Breaking:** the `IRouteBuilder` interface and `IRouteBuilder<T>.Build()` (#247). They were left over from before 0.14: no public method accepts an `IRouteBuilder`, and the `RouteContext` that `Build()` returned inside `AddRoute(r => …)` was never registered. Migration: delete the `.Build()` call, because `AddRoute` builds and registers the route itself.

## [0.35.0] - 2026-12-21

### Added

- Topic subscribers work in Native AOT applications: `AddTopic<T>(…).SubscribeWith<TSubscriber>()` now calls the subscriber without reflection. Before, every delivery to a subscriber failed under Native AOT, without a build warning. Publishing by topic name threw, but `PublishAsync(message)` and a message received from an endpoint were only dead-lettered, or just logged when there was no dead-letter endpoint. No code change is needed apart from having the message type in the generated `JsonSerializerContext`.

## [0.34.1] - 2026-12-20

### Fixed

- Stopping a listener no longer waits until the timeout expires for a consumer with a `Timeout` that ignores cancellation (#228). The consumer gets 5 seconds after its token is cancelled to finish or clean up; then the broker stops waiting and logs its eventual outcome. Such a consumer can still produce side effects after shutdown, and the message may be redelivered.
- When `StartAsync` failed, a message that arrived while the listeners already started were being stopped was processed and acknowledged, although the broker had not started (#231). It now gets `Retry`, like the messages received before.
- A SQLite, PostgreSQL, SQL Server or MySQL endpoint with `MaxConcurrentCalls` 1 (the default) went on with the rest of a claimed batch after a stop when the running handler ignored its cancellation token (#229). It now starts no further message; those are delivered again when their lease expires.
- Stopping the broker could hang when a Memory or File handler, or the send of a background wire tap, ignored the cancellation that follows the drain timeout (#230). The stop now waits 10 more seconds for a handler and 5 for a tap, then logs a warning and goes on. The abandoned work may still finish; its message is not delivered again.
- After that cancellation, a Memory endpoint or background wire tap went on with the messages still queued if the handler or send ignored it (#230). A Memory endpoint now leaves them queued for the next start, as documented, and a tap reports them as not sent.

## [0.34.0] - 2026-12-18

### Added

- `UseWal` on `SqliteIdempotencySettings`, `SqliteOutboxSettings` and `SqliteScheduleStoreSettings` (default `true`, as before): `false` makes the store leave the database file's journal mode alone (#203).

### Fixed

- With `BatchAckSize` above 1, a RabbitMQ endpoint acknowledged handled messages only when the batch was full, when a message failed, or on stop, so the last messages before a pause stayed unacknowledged until more traffic came, and were handled a second time if the channel or connection dropped in that time (#214). A partial batch is now also acknowledged after one second without another message.
- A RabbitMQ publish channel that the server or a lost connection had closed was replaced without being disposed (#216). It is now disposed first; a failure to dispose it is logged as a warning.
- The Service Bus clients the builder's endpoints share could still be created after the container had disposed them, for example by an endpoint first used during shutdown; nothing disposed such a client, so its connection stayed open until the process exited (#217). Asking for one after disposal now throws `ObjectDisposedException`.
- An Azure Service Bus endpoint with `ReadDeadLetterQueue = true` abandoned a message whose handling failed, so it was delivered again at once, forever, in a tight loop: Service Bus doesn't dead-letter a message that is already in the dead-letter queue (#213). It is now left locked and delivered again when its lock expires (`LockDuration`), and after 10 failed attempts by the endpoint it is removed and logged as an Error. The count is kept in memory, so a restart starts it again.
- An Amazon SQS message whose body couldn't be decoded (marked `nymbroker-encoding=base64` but not valid Base64) stopped the endpoint's listener until the process restarted, and the other messages of its batch, already handled, were delivered again (#212). It is now logged as an Error and made visible again like any failing message, so the queue's redrive policy moves it to the SQS dead-letter queue; the rest of the batch is handled and settled normally.
- The SQLite idempotency, outbox and schedule stores always switched a file database to WAL, so a store on the same file as a `SqliteEndPoint` with `JournalMode = Delete` (for example on a network share, where WAL is not safe) switched the file to WAL when it opened after the endpoint (#203). The journal mode belongs to the file, so the last connection to set it wins. Set the new `UseWal = false` on such stores; the endpoint's mode then stays.
- The MySQL endpoint wrote a whole `PostBatchAsync` as one `INSERT`, so a batch larger than the server's `max_allowed_packet` (64 MiB on MySQL 8.4, 16 MiB on MariaDB) failed with "Error submitting … packet" (#206). The broker sends the parts of a split message as one batch, so a large message split for MySQL could not be sent at all. Batches are now written in statements of at most 4 MiB of payload and 1 000 messages, in one transaction, so they stay all or nothing.
- The SQL Server endpoint promoted due deferred messages without a defined order: `DELETE TOP` picked any due rows and the insert into the queue had no `ORDER BY`, so overdue messages could be handled out of due-time order, unlike PostgreSQL and MySQL (#205). It now picks the earliest due first and inserts them in due order. In tests the old statement happened to keep the order, because its plan read the due index in order.

### Changed

- A RabbitMQ endpoint with `ReconnectDelaySeconds` below 1 now throws `InvalidOperationException` when it is created (#218). With 0 the listener reconnected without any pause while the broker was down, logging a warning on every attempt and using a full CPU core; a negative value already failed, with a message that named neither the setting nor the endpoint. **Migration:** use 1 or more, or leave the default 5.
- A RabbitMQ endpoint now throws `InvalidOperationException` when it is created without a queue name its mode uses: `WriteQueueName` unless it is `ReadOnly`, `ReadQueueName` unless it is `WriteOnly` (#215). An empty `WriteQueueName` made RabbitMQ declare a new server-named queue and every post was confirmed but routed nowhere, so it was lost; an empty `ReadQueueName` consumed from an empty server-named queue and received nothing. **Migration:** set the missing name, or give the endpoint the mode it is used for (`EndpointMode.ReadOnly` for a consumer, `WriteOnly` for a producer). The default mode is `ReadWrite`, which needs both.
- A PostgreSQL endpoint `TableName` longer than 47 bytes (a schema and its dot included) now throws `ArgumentException` at registration and when the endpoint is created (#202). PostgreSQL cuts every name to 63 bytes with only a notice, so the index names derived from a longer table name collided and some indexes were silently never created; from 63 bytes the deferred table got the queue table's own name, and deferred posts failed. Migration: an endpoint with a longer `TableName` no longer starts; rename the table (its indexes were incomplete anyway) and set the new name.
- A `BatchSize` below 1 on a SQL endpoint (or any `LeasedQueueListener`) now throws `ArgumentException` when the endpoint is created (#204). With 0 every claim returned nothing, so the queue stalled without an error; with -1 every poll failed. Migration: an endpoint configured with 0 or less no longer starts; set `BatchSize` to 1 or more, or leave it out for the default of 10.
- The benchmark (`samples/NymBroker.Benchmarks`) sends one unmeasured message, or one batch, before each scenario that has no warm-up of its own, so a transport row no longer includes opening the new broker's connections. `Postgres – batch/100` posts only ten batches and spent about 500 ms of its 640 ms on the first one. See [docs/benchmarks.md](docs/benchmarks.md#how-a-scenario-is-measured).

## [0.33.0] - 2026-12-18

### Added

- `DeadLetterReasons.DecompressionFailed`, for a split message whose reassembled bytes can't be decompressed (#186).

### Changed

- `splitThresholdBytes` is now the largest message written to the endpoint: every part, with its envelope, Base64 encoding and payload protection, is at most that size, and a message is split when its envelope as written is larger (#187). Before, the threshold limited only the raw chunk, so each part was about 1.34 × the threshold plus its envelope (more with payload protection), and the documented `splitThresholdBytes: 200_000` for Azure Service Bus Standard still failed with `MessageSizeExceeded`. Senders now produce more, smaller parts for the same threshold; the wire format is unchanged, so older receivers reassemble them. A threshold too small to hold one part's envelope throws `ArgumentOutOfRangeException`.

### Fixed

- `SqliteEndPoint.ReadAsync` claims a whole batch, but when the caller stopped early (or cancelled) it returned only the current message to Pending; the rest of the batch stayed in progress, with an attempt used, until the lease expired (#198). Every message not yet completed now goes back to Pending.
- The PostgreSQL and SQL Server endpoints could hand a claimed batch to the broker out of queue order (#197). The claim selects the rows in order, but `UPDATE … RETURNING` and `OUTPUT` return them in whatever order the query plan produces; PostgreSQL with a hash join returns them in the table's physical order, where a retried row has moved to the end. The four SQL endpoints now handle a claimed batch in queue order, as SQLite and MySQL already did.
- The PostgreSQL endpoint and stores replaced `Max Auto Prepare` and `Auto Prepare Min Usages` in the connection string with their own values (32 and 2), so `Max Auto Prepare=0`, which PgBouncer in transaction-pooling mode needs, turned automatic preparation back on and statements failed with `prepared statement "_auto0" does not exist` (#196). A value the connection string sets is now kept; without one, preparation is still turned on as before.
- Endpoint settings read from `IConfiguration` (user secrets, environment variables, `appsettings.json` through `BrokerConfigurationReader.Read(configuration)`) could not hold a text value that looks like a number or a bool: a password `123456` or a queue named `2024` failed at startup with a `JsonException`, and `00123` became the queue `123` (#185). The reader wrote every value that parsed as a number or bool as one. It now keeps every value as text, and `EndPointConfiguration.GetSettings` converts each value to the type of the setting it binds to, using the settings type's own JSON metadata, so every endpoint package is covered. A number for a text setting in a JSON file (`"password": 123456`) is read as its text too.
- When a broker was started again after a normal stop, messages that arrived during that start were processed at once instead of waiting for the start to finish, because the completed gate of the earlier start was reused (#188). If that start then failed, those messages had already been processed and settled; on a first start they get `Retry`. Every start now holds messages until it has finished.
- A subscriber class that implements `ISubscribe<T>` for two types and is subscribed to a topic of each got every message of one of the topics cast to the wrong type: an `InvalidCastException`, so those deliveries failed and were retried or dead-lettered (#183). The dispatcher picked the class's first `ISubscribe<>` interface and cached it per class. It now uses the topic's message type. The public `SubscriberDispatcher.DispatchAsync` picks the interface for the message's runtime type, or the only one the message is assignable to, and throws if that is ambiguous.
- With `DiscardMessagesOlderThan` set, every message without a `created` time (from another producer, or an input transformer that doesn't set `Created`) was dead-lettered as `Expired`, because its age was counted from year 1 (#184). Such a message has no known age and is no longer expired. `WhenMessageIsOlderThan` routed every such message for the same reason; it no longer matches them.
- A split message whose reassembled bytes were corrupt was lost: the decompression error became a `Retry` of only the last part, the earlier parts were already completed, and the lone part waited in the aggregator until it expired (#186). It is now dead-lettered as `DecompressionFailed`, with the correlation id and the number of parts in the description.
- With duplicate detection on, a dead-lettered message stayed claimed as processed for the whole TTL, so replaying it (dashboard or `IQueueReplayer`, which keep the envelope id) or re-posting the dead-lettered copy dropped it as a duplicate without processing it (#182). A dead letter, by the endpoint or by the broker, now releases the claim like a `Retry`, and only a message that was processed completes it. Behaviour change: a dead-lettered message that the transport delivers again is processed again instead of dropped.

## [0.32.0] - 2026-12-18

### Security

- A small crafted split message could make a receiving broker decompress it into gigabytes and run out of memory, because decompression had no size limit (GHSA-h662-fqjq-w6mw). A split message may now be at most 64 MiB once reassembled and decompressed. The built-in zstd and Brotli decoders stop at the limit, and the message is dead-lettered with the new reason `DeadLetterReasons.MessageTooLarge`. **Breaking** for receivers of split messages larger than 64 MiB: raise the limit with `NymBrokerBuilder.LimitSplitMessageSize(maxBytes)`. A custom `ICompressor` is checked only after it has decompressed, so it should cap its own output.
- The `messageType` of a received envelope could name any type in the process: an unregistered, assembly-qualified name was loaded with `Type.GetType`, added to the type registry, and the payload was deserialized into it before the broker checked for a consumer (GHSA-766x-968x-vxgc). Received names now resolve only to types registered by a consumer, route or topic, and nothing is registered at run time from the wire. A payload is deserialized only when a consumer is registered for its type. The application's own configuration (a configured topic's `MessageType`) may still name a CLR type. Behaviour change: a topic for every message (`IAnyMessage`) no longer hands its subscribers objects of types the application never registered. Register those types with a consumer, route or topic.

### Added

- HTTP endpoint: `HttpSettings.MaxRedirects` (default 0) follows up to that many 301, 302, 307 and 308 redirects per attempt. Each is sent again with the same method, body and broker headers, and with a new signature (#180). A redirect from `https` to `http`, a 303 and a redirect past the limit are failures with that status. Configured `Headers` are sent only to the scheme, host and port of `Url`. A 301 or 308 logs a Warning to update `Url`. The health-check probe follows redirects too. An `HttpClient` passed to the public `HttpEndPoint` constructor should have `AllowAutoRedirect = false`.

### Fixed

- HTTP endpoint: a configured header with the same name as one the broker sets (`Idempotency-Key`, `X-NymBroker-Message-Id`, `X-NymBroker-Message-Type`, `X-NymBroker-Correlation-Id`, `X-NymBroker-Signature`) was sent together with the broker's value, so a receiver saw two values. The broker's value now replaces it.
- HTTP endpoint: a redirect (301, 302) turned the POST into a GET without its body, and the message was reported as delivered. Redirects are no longer followed by default, so a 3xx is a failure; set `MaxRedirects` to follow them with the body kept.
- HTTP endpoint: a `Headers` entry with an invalid header name was dropped without a warning. Registration now fails with the name.
- HTTP endpoint: the endpoint kept one `HttpClient` for its whole life, so handler rotation and DNS changes did not reach it. It now takes a client from `IHttpClientFactory` for each attempt.
- HTTP endpoint: a `Retry-After` date was compared with the system clock rather than the broker's `TimeProvider`. Settings changed after registration were used, and validation and health-check messages showed the full URL, which can carry a token in its query. Settings are now copied, and messages show the URL without user info or query.

## [0.31.0] - 2026-12-15

### Fixed

- **Breaking:** a topic from configuration whose `MessageType` is unknown, for example misspelt, received **every** message without any warning. Creating the broker now throws `InvalidOperationException` naming the topic and the type (#159). **Migration:** correct the name, register the type in code with a consumer, route or topic, or leave `MessageType` out for a topic that should get every message.
- Overlapping health checks share an endpoint's running check, which ran on the first caller's cancellation token: when that caller gave up (a probe that timed out), the others reported the healthy endpoint as `Unhealthy`, "A task was canceled." (#160). A shared check no longer runs on any caller's token; a cancelled caller still returns at once. A custom `HealthCheckAsync` therefore gets no cancellable token from the broker and must limit its own time, as `FromProbeAsync` does.
- Without a dead-letter endpoint, a failed message from an endpoint that does not dead-letter natively (Memory, File, SQS, `PublishAsync`) is dropped, but the log said "routing to dead letter". A warning now says that the message is dropped, and why (#161).
- Dashboard: reloading the page while a count was running could close the new live stream and log "The NymBroker dashboard stopped collecting" as an error, when the database provider reports a cancelled query as its own exception type (#162).
- A custom `IIdempotencyStore` whose `TryClaimAsync` returns a value that is not an `IdempotencyClaimResult` member, for example cast from a column, was taken as `Claimed`, so the message was processed without the duplicate check. The broker now logs an error and returns `Retry`, as when the store throws (#168).
- Documentation: the compiler checks only a `switch` **expression** over `ProcessResult` for a missing case, not a `switch` statement as the XML documentation and [Writing an endpoint](docs/writing-an-endpoint.md) said (#164). If your own endpoint settles with a statement, turn it into an expression to get the check.

## [0.30.0] - 2026-12-10

### Added

- The benchmark (`samples/NymBroker.Benchmarks`) covers every feature that runs per message: the logging filter, message expiry, tracing, AES-GCM payload protection, `LimitSendsTo`, the consumer timeout, circuit breaker and rate and concurrency limits, `PublishBatchAsync`, the transactional outbox on all four databases, the inbox, the SQL Server and MySQL idempotency stores, and the deferred and 5 ms consumer scenarios on SQL Server and MySQL. See [docs/benchmarks.md](docs/benchmarks.md#scenarios).
- Client skills `nymbroker-outbox` (transactional outbox and inbox), `nymbroker-resilience` (consumer timeout, circuit breaker, rate and concurrency limits), `nymbroker-webhooks` (sending and receiving HTTP), `nymbroker-payload-protection` (encryption, rotation) and `nymbroker-aot` (Native AOT). Before, these features had only a line in `nymbroker-setup` or `nymbroker-consumer`. `nymbroker-troubleshoot` now uses `INymBroker.Describe()`.
- Endpoint type names live in their packages (#155): `SqliteEndPointType` (`Sqlite`, and `Sql`, the earlier name), `PostgresEndPointType` and `RabbitMqEndPointType`, like `SqlServerEndPointType` and the others. `WithSqlite()` registers configuration entries of type `"Sqlite"` and `"Sql"`, so a configuration file no longer has to call SQLite `"Sql"`, which reads like SQL Server. Existing files keep working.

### Deprecated

- `WithSql()`: use `WithSqlite()`, which registers the same entries (#155).
- `EndPointType.Sql`, `EndPointType.Postgres` and `EndPointType.RabbitMq`: use `SqliteEndPointType.Sqlite`, `PostgresEndPointType.Postgres` and `RabbitMqEndPointType.RabbitMq`. Values are unchanged. `EndPointType` keeps `File` and `Memory`, the types Core loads itself.
- `EndPointType.BuiltIn`: it never listed every package's type (SqlServer, MySql, AzureServiceBus, AwsSqs, Http and Sqlite were missing). Its value is unchanged.

### Changed

- **Breaking:** connection strings have no default (#154). `SqlServerSettings`, `MySqlSettings`, `PostgresSettings`, `SqliteSettings` and the SQL Server and MySQL idempotency, schedule and outbox settings defaulted to a local development server with its admin credentials (`sa` / `root` / `postgres`, `TrustServerCertificate=True`), or to `messages.db` in the working directory, so a missing setting quietly connected there. They now default to an empty string. `AddSqlServerEndPoint`, `AddMySqlEndPoint`, `AddPostgresEndPoint`, `AddSqliteEndPoint` (and their `With…()` configuration entries) and the endpoint constructors throw `ArgumentException` naming the endpoint when it is missing; the stores already did. `AddPostgresEndPoint` with the application's own `NpgsqlDataSource` doesn't need one. **Migration:** set `ConnectionString` on every SQL endpoint and store (`"connectionString"` in a configuration entry's `Config`); for the local Docker containers, use the strings in [docs/samples.md](docs/samples.md).
- **Breaking:** `Build()` throws `InvalidOperationException` when the loaded configuration declares an endpoint that nothing registered: a misspelt `Type`, or a missing `With…()` call such as `WithSqlServer()`. Before, the endpoint was dropped without an error and only a route that named it failed at start-up. **Migration:** call the endpoint package's `With…()` after `LoadConfiguration` / `ApplyConfiguration`, correct the `Type`, or remove entries this application does not use from its configuration.
- The parts of a split message posted with `PostAsync(…, splitThresholdBytes)` are sent in one `PostBatchAsync` call, as `PostBatchAsync` already did. On the endpoints that write a batch in one transaction (the SQL endpoints) a failed post no longer leaves some parts queued for the receiver to hold for 2 hours and discard; a send limit counts the parts as one batch.
- Envelope creation times, message expiry, the deferred-send decision, dead-letter times and the outbox due check read one clock in the broker (internal; for tests).

### Fixed

- A wire tap received a split message twice: each part as it arrived, and then the reassembled message. It now receives only the parts.
- Documentation: [Reliability](docs/reliability.md#a-message-with-several-destinations) describes how a failed route and a failed topic are settled when a message has several destinations, and [Delivery guarantees](docs/delivery-guarantees.md) warns that split messages are not reassembled when several instances consume one queue.
- Documentation: the SQL Server deferred table's key and index names in [docs/endpoints-and-configuration.md](docs/endpoints-and-configuration.md#deferred-messages-table) include the schema (`pk_dbo_orders_queue_deferred`, `ix_dbo_orders_queue_deferred_due`), as the endpoint creates them; with the old names, `AutoCreateTable` added a second index next to a hand-made one. The Amazon SQS `MaxConcurrentCalls` setting is documented, and the skills index lists `nymbroker-dashboard`.

## [0.29.0] - 2026-11-28

### Added

- `params ReadOnlySpan<string>` overloads of `BrokerHealthCheckOptions.NonCritical`, `PayloadProtectionOptions.ForEndpoints` and `RequireOnReceive` (#151): a call with a list of names no longer allocates an array. The `params string[]` overloads remain. The builder extension classes are declared as C# 14 extension blocks; calls and the compiled methods are unchanged.
- `EndPointConfiguration.GetSettings<T>(JsonTypeInfo<T>)` (#147): reads an endpoint's settings with generated metadata. Every `With…()` extension uses it with a generated context, so endpoints loaded from a configuration file work in trimmed and Native AOT applications. The overload without metadata is now marked `[RequiresUnreferencedCode]` / `[RequiresDynamicCode]`.
- Shared connections (#138). The endpoints and stores the builder registers no longer open a pool or connection each:
  - **PostgreSQL:** one `NpgsqlDataSource` per connection string for all endpoints, idempotency, outbox and schedule stores. An app with three queues and the three stores went from six pools of up to 100 connections to one. New overloads take the application's own data source: `AddPostgresEndPoint(name, settings, sp => …)`, `AddPostgresIdempotency(settings, sp => …)`, `AddPostgresOutbox(settings, sp => …, configure)`, `AddPostgresScheduleStore(settings, sp => …)`, and constructors that take an `NpgsqlDataSource` (not disposed by NymBroker).
  - **RabbitMQ:** one publishing and one consuming connection per broker (`NymBroker publish` / `NymBroker consume`) instead of one connection per endpoint.
  - **Azure Service Bus:** one `ServiceBusClient` per namespace instead of one per endpoint.
  - An endpoint or store constructed directly still opens its own. See [docs/endpoints-and-configuration.md](docs/endpoints-and-configuration.md#connections-and-pools).
- Background wire taps (#142): `AddWireTap("Audit", o => o.SendInBackground = true)` queues the copies (up to `BackgroundCapacity`, default 10 000) and sends them on their own loop, so a slow tap never holds up processing. A copy that does not fit is dropped, counted in the new `nymbroker.wiretap.dropped` counter and logged once per episode; queued copies are sent for up to 10 seconds when the broker stops. See [docs/reliability.md](docs/reliability.md#wire-tap).

### Changed

- Every package is built with the trim and AOT analyzers (`IsAotCompatible`, #147). The internal JSON (SQL Server and MySQL finalize items, the replay selection, the endpoint settings) uses generated metadata; the generic registrations (`AddConsumer<T>`, `AddSubscriber<T>`, `AddFilter<T>`, transformers, `SubscribeWith<T>`, `AddIdempotentReceiver<T>`) carry `[DynamicallyAccessedMembers]`, so the trimmer keeps what DI and discovery need.
- **Breaking:** `ProcessResult` and `QueueMessageOutcome` are C# 15 unions (#148), so a `switch` over them is checked by the compiler for a missing case.
  - **`ProcessResult`** is exactly one of the nested records `ProcessResult.Completed`, `ProcessResult.Retry(Exception?, Description?)` or `ProcessResult.DeadLetter(Reason, Description?, Exception?)`. `FailureText` remains, and a new `Exception` property returns the exception of either failure case. The `ProcessOutcome` enum, the `Outcome`, `Reason` and `Description` properties, and the `ProcessResult.Completed` / `Retry(...)` / `DeadLetter(...)` factories are removed.
  - **`QueueMessageOutcome`** is exactly one of `Completed(Message)`, `RetryLater(Message, Error)` or `Failed(Message, Error)`. Its `Message`, `Status` (never `InProgress`) and `Error` properties remain, so finalize SQL is unchanged. The constructor and the `Completed(message)` factory are removed.
  - **Migration.**
    - `ProcessResult.Completed` → `ProcessResult.Completed.Instance`; `ProcessResult.Retry(ex)` → `new ProcessResult.Retry(ex)`; `ProcessResult.DeadLetter(reason, …)` → `new ProcessResult.DeadLetter(reason, …)` (named arguments are now `Exception:`, `Description:`, `Reason:`).
    - `switch (result.Outcome) { case ProcessOutcome.Completed: … }` → `switch (result) { case ProcessResult.Completed: … case ProcessResult.DeadLetter dead: … dead.Reason … case ProcessResult.Retry: … }`, without a `default` arm.
    - `result.Outcome == ProcessOutcome.Retry` → `result is ProcessResult.Retry`.
    - A handler that returns `Task.FromResult(...)` needs the type argument: `Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance)`.
    - `new QueueMessageOutcome(message, QueueMessageStatus.Pending, error)` → `new QueueMessageOutcome.RetryLater(message, error)`.
  - See [docs/writing-an-endpoint.md](docs/writing-an-endpoint.md#settling-a-message-the-processresult).
- **Breaking:** health checks are async-first (#140). `IEndPoint.HealthCheckAsync` is now the member an endpoint must implement; the synchronous `IEndPoint.HealthCheck()` is an `[Obsolete]` default that waits for it, and `HealthCheckResult.FromProbe` is `[Obsolete]`. The built-in endpoints' public `HealthCheck()` methods remain, marked `[Obsolete]`. Migration for a custom endpoint: rename `IHealthCheckResult HealthCheck() => …` to `Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult(…)`, or return `HealthCheckResult.FromProbeAsync(…)` when the check contacts a server, and delete a `HealthCheck()` that only waited for `HealthCheckAsync`. Callers of `HealthCheck()` get a warning: call `await HealthCheckAsync()`.
- An endpoint health check that does not finish within the timeout is no longer started again by every later health check (#140): the broker reports on the running check (timed out) until it finishes, so a hanging check holds one task instead of one per probe.
- SQL Server `PostBatchAsync` sends the payloads as `VARBINARY(MAX)` parameters instead of base64 inside an `NVARCHAR` JSON document (#146), about 2.7 times fewer bytes on the wire and less work for the server; allocations per message in the batch benchmark fell by about 18 %. A batch is still one atomic, ordered insert; more than 1 000 messages are written in chunks inside one transaction.
- The PostgreSQL idempotency store answers a claim in one statement and one round trip (#150). Before, a duplicate or in-progress message took a second statement to tell the two apart, and those are the paths a redelivery burst hits. No schema change.
- Copies to several wire taps are sent at the same time (#142): a message now waits for the slowest tap instead of each tap in turn. Taps still receive every copy before the message is processed. A wire tap stopped by the broker's own cancellation no longer logs an error.

### Removed

- **Breaking:** `ConsumerDispatcher` and `MessageTypeRegistry` (namespace `NymBroker.Core.Impl`) are now internal (#141). They are the broker's implementation, were public by accident, and nothing outside the broker needed them. Migration: register consumers with `AddConsumer<TConsumer>()` / `AddConsumer<TConsumer, TMessage>()` and name message types with `[MessageName]`; neither type needs to be constructed or called.

### Fixed

- A filter that returned a context of another type than the one it was given (for example a new `MessageContext<T>`) got the message completed and lost, with only a warning in the log (#139). It is now treated like a filter that throws: logged at `Error`, and the message is retried. Return the context (changed in place), a `RawMessageContext`, or `null` to discard.

## [0.28.1] - 2026-11-21

### Added

- Removing failed SQL queue messages (#137), the counterpart of replay. `broker.GetQueueFailedRemover("Orders")` returns an `IQueueFailedRemover` for the SQLite, PostgreSQL, SQL Server and MySQL endpoints (`null` for other transports). `RemoveFailedAsync(messages)` deletes the failed messages passed (as listed by the inspector, up to 1 000 per call) while each is still failed with the listed `FailedAt`; the result lists `Removed` and `Skipped` ids. Same guarantees as replay: explicit selection only, atomic per call, never touches pending, in-progress or deferred messages, logged at `Warning` with the ids and counted in the new `nymbroker.messages.removed` counter. `EndpointDescription.FailedRemovable` tells which endpoints offer it. No schema change. See [docs/reliability.md](docs/reliability.md#inspecting-and-replaying).

## [0.28.0] - 2026-11-20

### Added

- Payload protection (#135), off by default. `builder.ProtectPayloads(protector, o => o.ForEndpoints("PartnerOut").RequireOnReceive("PartnerIn"))`:
  - **What is encrypted.** The broker encrypts the envelope's `message` field for every envelope it sends to the listed endpoints: posts, batches, deferred, routes, topics, wire taps, dead letters and outbox sends. Split messages are compressed first, then each part is protected.
  - **What stays readable.** The id, correlation id, type, address, timestamps and trace context, so routing, idempotency, expiry and tracing work as before.
  - **Receiving.** Protected payloads are decrypted on every endpoint. Plaintext is still accepted unless the endpoint is in `RequireOnReceive`.
  - **Failures.** A message that can't be decrypted (unknown key, wrong key, tampering, or a payload moved into another envelope) is dead-lettered with the new reason `DeadLetterReasons.PayloadUnprotectFailed`. Plaintext on a required endpoint is dead-lettered as `PayloadNotProtected`. The dead-lettered copy stays encrypted.
  - **Built-in protector.** `AesGcmPayloadProtector` uses .NET's AES-GCM with a key ring (`AesGcmPayloadProtectorOptions.AddKey` / `AddKeyFromBase64`, `CurrentKeyId`). The key id travels in the envelope, so keys can be rotated. No new dependency.
  - **Your own protector.** Implement `IPayloadProtector` for another algorithm or a key service.
  - Unprotected envelopes are unchanged byte for byte.
  - See [docs/security.md](docs/security.md#payload-protection).
- Replay of failed SQL queue messages (#115). `broker.GetQueueReplayer("Orders")` returns an `IQueueReplayer` for the SQLite, PostgreSQL, SQL Server and MySQL endpoints (`null` for other transports). `ReplayFailedAsync(messages)`:
  - **Explicit selection.** Takes failed messages as listed by `IQueueInspector.GetMessagesAsync(Failed)`, up to 1 000 per call. There is no "replay all".
  - **What it does.** Moves each row back to pending with its attempt count reset to 0, in place: same envelope id and payload, same place in the queue (so it is handled before newer pending messages).
  - **Safe against races.** A row is replayed only while it is still failed with the listed `FailedAt`; the result lists the `Replayed` and `Skipped` ids. A concurrent replay, a retention delete or a newer failure means skipped, never replayed twice. One call is atomic.
  - **Audited.** Each call is logged at `Warning` with the ids and counted in the new `nymbroker.messages.replayed` counter. `EndpointDescription.Replayable` tells which endpoints offer it.
  - No schema change: rows are found through the existing failed-rows index. `GetQueueReplayer` is a default interface method, so existing `INymBroker` implementations still compile.
  - See [docs/reliability.md](docs/reliability.md#inspecting-and-replaying).
- Queue monitoring (#133), off by default. Without it, queue depth and dead letters went unnoticed unless a dashboard page was open. `builder.MonitorQueues(o => o.DeadLetterThreshold("Orders", maxCount: 0, maxAge: TimeSpan.FromHours(4)))`:
  - **Sampling.** Every endpoint with a queue inspector (SQLite, PostgreSQL, SQL Server, MySQL) is sampled in the background: at start, then every `Interval` (default 60 s).
  - **New gauges.** `nymbroker.queue.messages` {`endpoint`, `state`} and `nymbroker.queue.oldest_message.age` {`endpoint`, `state` = `pending`/`failed`}. They read the last sample, so a metrics scrape never queries the database.
  - **Health check.** An endpoint over its dead-letter threshold is reported **Degraded**, not Unhealthy, so it is visible without a restart loop. On the broker's dead-letter endpoint, every waiting message counts.
  - **Health types.** `EndpointHealth.Status` can now be `Degraded`, and `nymbroker.health.endpoint.healthy` reports such an endpoint as `1` (reachable).
  - See [docs/observability.md](docs/observability.md#queue-monitoring) for alert examples.
- `samples/NymBroker.PayloadProtectionSample`: a self-checking run of payload protection on a shared SQLite queue. It shows that the table holds only ciphertext, rotates a key, and dead-letters plaintext from a legacy sender, a message under an unknown key and a payload edited in the table.

## [0.27.0] - 2026-11-19

### Added

- Consumer timeout and circuit breaker (#134), both off by default. `AddConsumer<T>(o => o.Timeout = TimeSpan.FromSeconds(30))`: when the time is up the consumer's token is cancelled and the broker stops waiting at once, so a hung consumer no longer holds its listener. The message is settled like a consumer failure, with the new reason `DeadLetterReasons.ConsumerTimedOut`. `o.CircuitBreaker = new CircuitBreakerOptions { … }` (failure ratio over a rolling window, break duration, half-open trial): while the circuit is open the broker **holds** the consumer's messages until the break is over instead of failing them, because a `Retry` is redelivered at once and would use up its delivery count during an outage. The standalone `CircuitBreaker` (fail-fast `ExecuteAsync`, `BrokenCircuitException`, `CircuitState`) is in `NymBroker.Core.Resilience` for your own calls. New metrics on the `NymBroker.Resilience` meter: `nymbroker.circuit_breaker.state_changes`, `.held`, `.rejected`, `nymbroker.consumer.timeouts`. `ConsumerDescription` has `Timeout` and `CircuitState`, and the dashboard shows both. Routes, topics and endpoint sends don't have a timeout or breaker yet. See [docs/resilience.md](docs/resilience.md#consumer-timeout-and-circuit-breaker).
- Rate and concurrency limits (#136), off by default. Per consumer: `AddConsumer<T>(o => { o.RateLimit = new RateLimitOptions { PermitsPerPeriod = 5 }; o.ConcurrencyLimit = 2; })`, shared by its message types and every endpoint that feeds it. Per destination endpoint: `builder.LimitSendsTo("PartnerApi", o => …)` covers every write the broker makes to it (posts, routes, topics, wire taps, dead letters, deferred and outbox sends). Over the limit a call **waits** (backpressure) instead of failing, so messages don't use up their delivery count; keep the waits within the transport's lease or lock (table in the docs). The rate limit is a token bucket (`PermitsPerPeriod` per `Period`, `Burst`), waiters are served in arrival order, and limits are per process. Built in, with no new dependency. New metrics `nymbroker.throttle.waits` and `nymbroker.throttle.wait.duration`; `ConsumerDescription.RateLimit` / `ConcurrencyLimit` and `EndpointDescription.SendRateLimit` / `SendConcurrencyLimit`, also on the dashboard. See [docs/resilience.md](docs/resilience.md#rate-and-concurrency-limits).
- `samples/NymBroker.ResilienceSample`: a self-checking run of the consumer timeout (a hung call is ended and retried), the circuit breaker (payments held during a gateway outage, none dead-lettered), a consumer rate limit and a send limit.

## [0.26.0] - 2026-11-17

### Changed

- **Breaking:** split messages are now compressed with Zstandard (`ZstandardCompressor`) by default instead of Brotli (#127). In the benchmark split ~270 KB messages were handled 40–80 % faster, at a similar size. Receivers on 0.25 or later decode both codecs, whatever they send with. A receiver on 0.24 or earlier dead-letters `zstd` parts as `UnknownCompression`. **Migration:** upgrade those receivers first, or keep Brotli on the sender with `services.AddSingleton<ICompressor, BrotliCompressor>()`, before or after `AddNymBroker`.
- Every production method is now within the acceptable code-health band (at most 30 lines, nesting 2, 4 parameters not counting a `CancellationToken`); the few exceptions — shipped public API parameter lists and single SQL scripts — are listed with their reasons in `CodeHealthTests` ([docs/architecture.md](docs/architecture.md#code-health)). About 40 methods in Core and the endpoint packages were split; behaviour is unchanged, except that registering the same typed consumer (`AddConsumer<TConsumer, TMessage>`) twice with a different `RetryOnFailure` now gives the same, more specific error message as the reflection-based `AddConsumer<TConsumer>`.

## [0.25.2] - 2026-11-17

### Fixed

- **Dashboard:** the overview and the message list answered 404 when the host app also maps a catch-all endpoint (Blazor's `MapRazorComponents`, `MapFallback*`, a `{**path}` route) (#130). The request delegate generator had marked these two routes as accepting a JSON body, so a plain GET without `Content-Type` lost to the catch-all. The dashboard's handlers no longer bind services as parameters, so no route carries accepts metadata. Apps that removed `IAcceptsMetadata` with a `Finally` convention as a workaround can drop it.

## [0.25.1] - 2026-11-16

### Added

- **`NymBroker.Dashboard`** (new package, #129): a live, read-only web dashboard served from your ASP.NET Core app with `services.AddNymBrokerDashboard()` and `app.MapNymBrokerDashboard()`. It shows a flow map of endpoints, routes, topics, wire taps and the dead-letter endpoint; queue contents per state with each message's envelope, dead-letter reason, last error and payload; endpoint health; throughput, p50/p99 processing time and message age over the last 15 minutes; routes, topics, consumers and scheduled actions with their next run. Without an authorization policy it answers only local requests; payloads are shown only in Development unless `ShowPayloads` is set, and `RedactPayload` can mask them. It collects the broker's metrics in-process with no allocation per message (in the benchmark the effect is within run-to-run noise), and queries queue counts only while a page is open. See [docs/dashboard.md](docs/dashboard.md).
- `INymBroker.Describe()` returns a read-only `BrokerDescription` (namespace `NymBroker.Core.Description`): endpoints with their transport and capabilities, routes with their conditions as text, topics, consumers, scheduled actions with their next run, and broker-wide settings. Custom `INymBroker` implementations get a default that throws `NotSupportedException`.

## [0.25.0] - 2026-11-15

### Added

- `ZstandardCompressor` (namespace `NymBroker.Core.Splitter`): compresses split messages with Zstandard, built into .NET 11. Opt in with `services.AddSingleton<ICompressor, ZstandardCompressor>()`; Brotli stays the default. In the benchmark split ~270 KB messages were handled 40–80 % faster than with Brotli (706 → 1 273 msg/s in the run in [docs/benchmarks.md](docs/benchmarks.md#example-run-on-net-11)), at a similar size, and decompressing is about three times as fast. Every receiver now decodes both `brotli` and `zstd` parts, whichever compressor it is configured with, so senders and receivers can switch independently. A receiver on 0.24 or earlier dead-letters `zstd` parts as `UnknownCompression`: switch senders only once all their receivers run 0.25 or later.

### Changed

- **Breaking:** every package now targets `net11.0` instead of `net10.0`, and references `Microsoft.Extensions.*` and `Microsoft.Data.Sqlite` 11.0.0 (was 10.0.14). Migration: retarget your app to `net11.0` (install the .NET 11 SDK and runtime) and move your own `Microsoft.Extensions.*` references to 11.0. 0.24.x is the last release for .NET 10: apps that must stay on .NET 10 stay on it. Also updated: `Microsoft.Data.SqlClient` 7.1.2 and `AWSSDK.SQS` 4.1.0.

### Fixed

- An `ICompressor` registered before `AddNymBroker` is now used. The builder registered Brotli unconditionally, so it replaced the app's own compressor; only one registered after `AddNymBroker` took effect.

## [0.24.0] - 2026-11-15

The last release for .NET 10 (`net10.0`); later releases target .NET 11.

### Added

- `MaxConcurrentCalls` on the SQLite, PostgreSQL, SQL Server and MySQL endpoints (#126): how many messages of a claimed batch are handled at the same time. The default 1 keeps today's behaviour. Above 1 messages finish in any order, and at most `BatchSize` run at once. The outcomes are still written in one transaction per batch, together with the next claim. In the benchmark, a consumer that waits per message went from about 60 to 480 messages per second on SQLite and from 60 to 375 on PostgreSQL with 8. Custom lease-based transports get it through the new default member `ILeasedQueueSettings.MaxConcurrentCalls`.

### Changed

- Serializing an envelope reuses one JSON writer and buffer per thread instead of a new writer, stream and copy per message. In the benchmark the allocations per message fell from 4.0 KB to 2.8 KB for a direct post, from 7.5 KB to 4.9 KB for a routed one and from 645 KB to 259 KB for a 64 KB message.

### Fixed

- A failed `StartAsync` now stops the listeners it had already started, instead of leaving them running behind a broker that reports "not started" and that `StopAsync` no longer stopped. Messages they delivered during the start get `Retry` instead of waiting forever, and `StartAsync` can be called again.
- After a `StartAsync` that failed (also on a configuration error, such as an unknown dead-letter endpoint), `PublishAsync` and `ProcessAsync` no longer wait forever for the start to finish.
- A `FileEndPoint` whose start failed (its folder was gone) no longer leaves its reader loop running, so a later start works instead of throwing "already listening".
- A named scheduled action stopped while its schedule store call is being cancelled no longer logs an error when the provider reports that as another exception than `OperationCanceledException`.
- The outbox dispatcher, the idempotency cleanup and the RabbitMQ and SQS listeners no longer log a failure (Critical for the dispatcher and the listeners, and the SQS endpoint then reported unhealthy) when they are stopped while a call is being cancelled and the provider reports that as another exception than `OperationCanceledException`.

- Corrected documentation for tracing and raw-message privacy, pipeline ordering, retry settlement, outbox delivery, health checks, and queue listener internals.

## [0.23.0] - 2026-11-12

### Added

- An opt-in Native AOT path with registered JSON source-generation contexts and explicit typed consumer registration, plus a Native AOT smoke sample.
- `samples/NymBroker.TracingSample`: a two-process producer/consumer example showing W3C trace context propagation across a SQLite queue; starts as a waiting consumer by default.
- Transactional outbox (#114): new packages `NymBroker.Outbox.SqlServer`, `.Postgres`, `.MySql` and `.Sqlite` (`AddSqlServerOutbox` …). Inject `IOutbox` and call `PostAsync` / `PostDeferredAsync` / `PostRawAsync` with your `DbTransaction` (EF Core: `GetDbTransaction()`): the message is written to an outbox table in that transaction and sent by a hosted dispatcher after the commit, never for a rollback. Several instances share the table; failed sends are retried with backoff (`OutboxOptions`) and then kept as failed. Deferred posts wait in the table, so they are durable on every endpoint. Delivery is at least once (same envelope id), not exactly once. Custom stores implement `IOutboxStore` and register with `NymBrokerBuilder.AddOutboxStore`. See [Transactional outbox and inbox](docs/transactional-outbox.md).
- Inbox (#114): inject `IInbox` and call `MarkHandledAsync(context, transaction)` in a consumer's transaction to record the message as handled together with the consumer's writes, so a crash after the commit no longer has the redelivery processed again. The `NymBroker.Idempotency.*` stores implement the new `ITransactionalIdempotencyStore`; the idempotency table must be in the transaction's database.
- Distributed tracing across message boundaries (#116). The envelope carries the W3C trace context of the sending activity in two optional fields, `traceParent` and `traceState` (omitted when there is none, so older envelopes and readers are unaffected). Every post, batch, route and topic forward and dead-letter copy is a new `nymbroker.send` activity (kind producer), and a consumer's `nymbroker.process` activity continues the received context as its parent, so producer and consumer share one trace across processes on every transport; forwarding is hop by hop. `ConfigureTracing(o => o.Continuation = TraceContinuation.Link)` starts a new trace per message linked to the producer instead, and `o.PropagateTraceContext = false` stops writing context into envelopes. A missing, malformed or oversized context is ignored. New public members: `IMessageContext.TraceParent` / `TraceState`, the same settable properties on `MessageContext<T>` and `RawMessageContext` (an input transformer can set them), `TracingOptions`, `TraceContinuation`. `nymbroker.process` also gets `messaging.operation.type` and `messaging.destination.name`. See [Observability](docs/observability.md#trace-context-across-messages).

### Changed

- Broker configuration and dead-letter metadata use source-generated JSON metadata.
- Deferred messages held in memory (by the broker for an endpoint that cannot defer, and by `MemoryQueueEndPoint`) now wait in one time-ordered list served by a single background loop, instead of one delayed task per message. A due message is still sent on its own task, so a slow or retrying send holds up no other (#117).

### Fixed

- Coordinate SQL Server and PostgreSQL idempotency and scheduling schema creation across equivalent table-name references, and guard SQLite queue schema detection and migration with one write transaction. PostgreSQL idempotency schema creation now supports schema-qualified table names.
- SQL Server and PostgreSQL queue endpoints serialize automatic schema initialization across instances to prevent concurrent table and index creation races (#118, #119).
- Lease-based queue listeners now treat database failures surfaced after shutdown cancellation as a clean stop, rather than logging false errors during cleanup, deferred promotion, or polling.
- Integration tests: reduce SQL Server contention between test classes and give deferred-message delivery more time under load (#111).
- SQL Server idempotency schema creation is serialized across store instances to prevent deadlocks when they start together (#111).

## [0.22.3] - 2026-11-10

### Changed

- A message forwarded by a route or to a topic's subscriber endpoint now carries its own address: `address.to` is the endpoint it was sent to and `address.from` the endpoint the broker received it on (empty for `PublishAsync`). Before, every copy kept the original `to`, so an envelope in a queue, a dead letter or an HTTP request named the wrong endpoint. The broker itself ignores the incoming address, so routing is unchanged; anything that reads `address` from stored envelopes now sees the actual destination. The envelope is serialized once per destination instead of once per message.

## [0.22.2] - 2026-11-10

### Changed

- Documentation: new [Architecture](docs/architecture.md) page for contributors; corrected several pages against the code (the order of duplicate detection in the pipeline, SQS dead-lettering, batch sending on RabbitMQ and SQS, where `RetryPolicy` is used) and replaced repeated sections with links.

### Fixed

- The XML documentation of `INymBroker.PostDeferredAsync` and `PostRawDeferredAsync` named a `WithMaxMessageAge` method that doesn't exist; it now links to `DiscardMessagesOlderThan`.

## [0.22.1] - 2026-11-08

### Changed

- Amazon SQS: updated `AWSSDK.SQS` to 4.0.100.25.

## [0.22.0] - 2026-11-05

### Added

- Queue inspection (`IQueueInspector`) for the PostgreSQL, SQL Server and MySQL endpoints, with the same semantics as SQLite. RabbitMQ, Azure Service Bus, Amazon SQS, Memory, File and HTTP still return `null` from `GetQueueInspector`: none can list messages per state without receiving them (or, for Memory and File, without new bookkeeping). (#100, #101, #102, #103, #104, #105, #106, #107, #108)

## [0.21.0] - 2026-11-05

### Added

- Queue inspection: `INymBroker.GetQueueInspector(endpointName)` returns an `IQueueInspector` (counts per state, and cursor-paged listing of pending, in-progress, deferred and failed messages with stable ids, attempts, delivery time, failure time and last error), so an application doesn't have to read a transport's tables. SQLite implements it (`SqliteEndPoint`); other transports return `null`. `GetQueueInspector` is a default interface method, so existing `INymBroker` implementations still compile. (#99)

### Fixed

- Agent skills: brought in line with 0.20.0 (RabbitMQ durability, unknown topics, dead-letter retry, deferred warnings, stop behaviour). `nymbroker-skills.zip` on the 0.20.0 release was replaced with these versions, so it is newer than the `v0.20.0` tag.

## [0.20.0] - 2026-11-04

### Added

- RabbitMQ: `RabbitMqSettings.DurablePublish` (see Changed).
- `samples/NymBroker.Benchmarks`: scenarios for idempotency, dead-lettering, wire tap, input and output transformers, deferred posts, HTTP, several producers, large messages, route conditions and incompressible data, plus `drain backlog` scenarios that measure only the receive side and a `--filter` option. Removed scenarios that showed nothing (`Memory – filtered`, `PubSub – 1 sub`, Service Bus `batch/100` against the rate-limited emulator). `RabbitMQ – batch/100` now batches posts; it used to batch only acknowledgements.
- `IAggregator.KeepForRetry` has a default implementation, so a custom aggregator still compiles, but without an override it keeps the old behaviour described under Fixed.

### Changed

- **Breaking:** `INymBroker` moved from the `NymBroker.Core.Impl` namespace to `NymBroker.Core`. Replace `using NymBroker.Core.Impl;` with `using NymBroker.Core;`.
- **Breaking:** `PublishAsync(topicName, ...)` and `PublishBatchAsync(topicName, ...)` throw `InvalidOperationException` for an unknown topic, like a post to an unknown endpoint. They used to log a warning and drop the message.
- **Breaking:** RabbitMQ publishes persistent messages and waits for publisher confirms by default, so a posted message survives a broker restart and a failed publish throws. This costs publish throughput, a lot for `PostAsync` one message at a time (see [Endpoints and configuration](docs/endpoints-and-configuration.md)), so prefer `PostBatchAsync`, which now waits for all confirms together. Set `DurablePublish = false` for the old behaviour.
- **Behaviour:** if the post to the dead-letter endpoint fails, the broker now returns `Retry` instead of `Completed`. A transport that can redeliver (Amazon SQS, or `UseNativeDeadLetter = false`) keeps the message, so its consumer may run again. A type-based `PublishAsync` throws to the caller.
- **Behaviour:** `MemoryQueueEndPoint.StopListeningAsync` and `FileEndPoint.StopListeningAsync` wait for the running handler (after 30 seconds it is cancelled), and Memory also handles what is already queued, so `StopAsync` can take longer. A second `StartListeningAsync` while listening throws.
- Packages: removed the `Microsoft.IO.RecyclableMemoryStream` dependency. `IMessageSerializer.Serialize` still returns a `Stream`, now a `MemoryStream`.

### Fixed

- A split message could be lost on a transport that retries: if processing failed, only the part that completed the group was redelivered, but the group had been removed, so the consumer never got a second attempt.
- Incomplete split groups were only discarded when another group completed, and at Debug level. They are now discarded on time, with a warning.
- `MemoryQueueEndPoint` and `FileEndPoint` ran handlers after `StopListeningAsync` returned, and Memory could not listen again after a stop. `FileEndPoint`'s poll loop kept running after a stop.
- `FileEndPoint`: a file that could not be read for lack of rights ended the listener, a handler raising its own `OperationCanceledException` ended it too, and a failed re-scan after a watcher error could end the process.
- Packages now include their XML documentation, so IntelliSense shows it. It was enabled too late in the build to take effect.
- Parsing and formatting no longer depend on the current culture (configuration array indexes, SQS batch ids, SQLite pragmas).

### Performance

- Typed posts serialize once instead of twice and without reflection. Routes, filters, topics and registries use collections that are faster to read, and the pipeline allocates less per message.
- SQL queue endpoints build their statements once per endpoint instead of on every call.

## [0.19.0] - 2026-11-02

### Changed

- **Breaking:** `PostDeferredAsync` and `PostRawDeferredAsync` no longer throw `NotSupportedException` for an endpoint without `IDeferredEndPoint` (RabbitMQ, HTTP, custom endpoints), or `InvalidOperationException` for SQS FIFO queues and SQS deferrals over 15 minutes. The broker now holds the message in memory until it is due, then sends it with `PostAsync`. This is not durable: a message still waiting is lost if the process stops or crashes. A warning is logged when such an endpoint is added, for every writable RabbitMQ, HTTP, custom and SQS endpoint. If you relied on the exception to avoid non-durable deferral, check the endpoint and the delay before posting. `AwsSqsEndPoint.PostDeferredAsync` called directly now throws `NotSupportedException` in those two cases. A custom `IDeferredEndPoint` can throw `NotSupportedException` to get the same fallback. See [Sending messages](docs/sending-messages.md#deferring-a-message).

## [0.18.0] - 2026-11-01

### Added

- `samples/NymBroker.RabbitSqlServerSample`: workers sharing a RabbitMQ queue, with duplicate detection and a named schedule in SQL Server. Self-checking with `--demo`.
- Retention for SQL queue tables (#95): `CompletedRetention`, `FailedRetention`, `CleanupInterval` and `CleanupBatchSize` on `SqliteSettings`, `PostgresSettings`, `SqlServerSettings` and `MySqlSettings`. A listener deletes old rows in batches, also with several instances on one table. Pending and InProgress rows and `<table>_deferred` are never touched. See [Removing old rows](docs/endpoints-and-configuration.md#removing-old-rows).
- `LeasedQueueListener.DeleteFinishedAsync`, and the same settings with defaults on `ILeasedQueueSettings`, so a custom queue-table endpoint can use the same cleanup. Existing implementations are unaffected: without the override they have no cleanup.

### Changed

- **Breaking:** SQL endpoints now delete old rows by default: `Completed` rows after 30 days and `Failed` rows after 90 days, checked every 10 minutes. Failed rows can only be inspected or replayed within that time. To keep the old behaviour, set `CompletedRetention` and `FailedRetention` to `TimeSpan.Zero` (or `CleanupInterval` to `TimeSpan.Zero`).
  - **Permissions:** a listener needs `DELETE` on the queue table. Without it, messages are still handled, but an error is logged at every cleanup. Grant `DELETE` or turn retention off.
  - **Indexes:** with `AutoCreateTable = true`, the first start after upgrading adds indexes to the queue table: `ix_<table>_completed` and `ix_<table>_failed` (SQLite `IX_<table>_Completed` and `IX_<table>_Failed`; MySQL only `ix_completed_at`). On a large table this can take a while, and on PostgreSQL and SQL Server it blocks writes to the table until it is done. Create them yourself beforehand to avoid that. With `AutoCreateTable = false`, add them in your deployment step: cleanup works without them, but reads the whole table each time.

## [0.17.0] - 2026-11-01

### Added

- **Deferred posts** (#91): `INymBroker.PostDeferredAsync<T>(endpoint, message, deliverAt, ct)` and `PostRawDeferredAsync` deliver a message no earlier than a given time, without holding up other messages or using up a retry. Supported by SQLite, PostgreSQL, SQL Server, MySQL, Azure Service Bus, Amazon SQS (standard queues, up to 15 minutes), File and Memory. RabbitMQ and HTTP throw `NotSupportedException`. A custom endpoint opts in by implementing the new `IDeferredEndPoint`; one built on `LeasedQueueListener` can override the new `PromoteDueAsync`. See [Sending messages](docs/sending-messages.md#deferring-a-message).
- RabbitMQ: `PrefetchCount` limits how many unacknowledged messages are delivered at a time.

### Changed

- **Breaking:** `INymBroker` has three new methods, so a class implementing it must add them. Code that only calls the broker is not affected.
- **Action for `AutoCreateTable = false`:** a listener on a SQL queue now also uses `<table>_deferred`. Create it and grant the rights ([DDL and rights](docs/endpoints-and-configuration.md#deferred-messages-table)). Without it, ordinary messages still work, but the listener logs an error every few seconds. With `AutoCreateTable = true` it is created on first use.
- RabbitMQ: `PrefetchCount` defaults to 100, where there was no limit before. The rest of a backlog now stays in the queue, where other instances can take it. The limit lowers peak throughput with very fast handlers (22% to 40% in a local test with a handler that does nothing), so raise it, or set it to 0 for the old behaviour, if that matters more than sharing the backlog.
- Dependencies: `Microsoft.IO.RecyclableMemoryStream` 4.0.1.

### Fixed

- RabbitMQ: a listener stopped receiving for good when the server closed its channel or cancelled its consumer (for example a handler exceeding the consumer timeout, 30 minutes by default, or the queue being deleted), while the health check stayed healthy. It now logs a warning and subscribes again. Messages not yet acknowledged are redelivered.

## [0.16.1] - 2026-11-01

### Security

- **Run NymBroker on .NET runtime 10.0.14 or later.** Runtimes before that have an out-of-bounds write in the Brotli decoder ([CVE-2026-111497](https://msrc.microsoft.com/update-guide/vulnerability/CVE-2026-111497)). The broker uses this decoder on incoming split messages, so anyone who can write to a queue it listens to could send crafted data to it. The fix is in the runtime: updating this package does not apply it, so update your hosts and container images. See [`docs/security.md`](docs/security.md#untrusted-producers).

### Changed

- Dependencies: `Microsoft.Extensions.*`, `Microsoft.Data.Sqlite` and `System.Security.Cryptography.Pkcs` 10.0.14; `AWSSDK.SQS` 4.0.100.22.
- Dependabot now proposes NuGet and GitHub Actions updates weekly.

## [0.16.0] - 2026-10-30

### Added

- `AddConsumer<TConsumer>(o => o.RetryOnFailure = false)`: a message whose consumer throws is dead-lettered at once (reason `ConsumerFailed`) instead of being returned for retry, when it came from an endpoint with its own dead-letter queue (the SQL queue tables, RabbitMQ, Service Bus). Messages from other endpoints already went straight to the broker's dead-letter endpoint. The option is per consumer, applies to all its message types, and does not affect topic subscribers or route destinations. Registering the same consumer again with a different value throws.

## [0.15.1] - 2026-10-30

### Fixed

- `StopAsync` threw `OperationCanceledException` without stopping anything when its token was already cancelled, for example when the host's shutdown timeout had passed before NymBroker's hosted service was stopped. The listeners kept running. `StopAsync` now always stops the scheduled actions and every listener; the token no longer aborts stopping.
- When one endpoint's `StopListeningAsync` threw, `StopAsync` did not stop the endpoints after it, and the broker still counted as started, so a later `StopAsync` did nothing and `StartAsync` did not restart them. Now each failure is logged at `Error`, every other endpoint is still stopped and the broker counts as stopped; then the failure is rethrown (several failures as one `AggregateException`).

### Changed

- Docs: scheduled actions, cron syntax and named actions with schedule stores moved from `docs/pipeline-extensions.md` to their own page, [`docs/scheduling.md`](docs/scheduling.md), linked from the user guide and the README.

## [0.15.0] - 2026-10-29

### Added

- Named scheduled actions: `AddScheduledAction(name, interval | cron, (services, ct) => …, o => o.MissedRuns = MissedRunPolicy.RunOnce)`. The broker claims each occurrence in a schedule store before it runs it, so instances that share the store run it once, and with `MissedRunPolicy.RunOnce` an action that missed occurrences while the app was down runs once right away on start (`MaxCatchUp` limits how old a missed run may be). A claim counts as the run, even if the action fails. Named interval actions run on a fixed grid (multiples of the interval since 1970-01-01 UTC) so instances agree on occurrences. Unnamed actions are unchanged.
- `IScheduleStore` and `NymBrokerBuilder.AddScheduleStore(factory)`; without a registered store, named actions use an in-process store.
- New packages with durable schedule stores: `NymBroker.Scheduling.Sqlite` (`AddSqliteScheduleStore`, one host), `NymBroker.Scheduling.Postgres` (`AddPostgresScheduleStore`), `NymBroker.Scheduling.SqlServer` (`AddSqlServerScheduleStore`) and `NymBroker.Scheduling.MySql` (`AddMySqlScheduleStore`). One row per action name, created automatically.
- Client skill `nymbroker-scheduled-recovery`: sets up named scheduled actions with a schedule store.

### Fixed

- A cron scheduled action whose next occurrence was more than about 49 days away (e.g. `@yearly`) stopped with a `Critical` log, because `Task.Delay` rejects such a delay. The wait now happens in steps of at most one day.
- The SQL Server and PostgreSQL idempotency stores could fail their first claim when several instances started at the same time and raced to create the table (SQL Server: "an index … already exists"; PostgreSQL: duplicate key on `pg_type`). The broker returned `Retry`, so no message was lost. SQL Server now ignores the "already exists" errors of a concurrent create, and PostgreSQL serializes the creation with a transaction-scoped advisory lock.

### Changed

- `samples/NymBroker.EfCoreTransactionSample`: an out-of-stock order is now rejected as a business outcome: the consumer rolls back to a savepoint, records an `OrderRejections` row in the same transaction and completes the message, instead of throwing so the queue retries it `MaxRetryCount` times and marks it `Failed`. Unexpected errors still throw and are retried.

## [0.14.0] - 2026-10-20

### Added

- `IEndPoint.HealthCheckAsync(CancellationToken)` and `HealthCheckResult.FromProbeAsync(...)`. `CheckHealthAsync` (and `/health`) now calls the async check, so a slow database or broker no longer holds a thread-pool thread for up to 5 s per endpoint. The default implementation calls `HealthCheck()`, so existing endpoints keep working unchanged. The SQLite, PostgreSQL, SQL Server, MySQL, SQS, Service Bus and HTTP endpoints implement it; their `HealthCheck()` now waits for it.
- Builder methods `AddRoute<T>(r => …)`, `AddRoute(r => …)`, `AddRoute(routeContextFactory, r => …)`, `AddFilter(filter)`, `AddFilter<TFilter>()`, and `AddScheduledAction(TimeSpan | cron, (services, ct) => …)`. A scheduled action is async, gets a new DI scope for every run and the broker's stop token. A route without `.To(...)` and an invalid cron expression throw when they are added.

### Changed

- **Breaking:** the broker is configured only on the builder (`AddNymBroker()`). `INymBroker` keeps the runtime operations (post, publish, process, start/stop, health), and `NymBrokerImpl` is now internal. Before, routes, filters and the dead-letter endpoint could be changed on a running broker, which skipped the startup checks (#81, #83). Migration:

  | Before (on `INymBroker`) | Now (on the builder) |
  |---|---|
  | `broker.Route<T>().To("X").When(…).Build()` | `.AddRoute<T>(r => r.To("X").When(…))` |
  | `broker.Route().To("X").Build()` | `.AddRoute(r => r.To("X"))` |
  | `broker.Route(() => new MyContext()).To("X").Build()` | `.AddRoute(() => new MyContext(), r => r.To("X"))` |
  | `broker.AddFilter(new MyFilter())` | `.AddFilter(new MyFilter())` or `.AddFilter<MyFilter>()` |
  | `broker.AddScheduledAction<INymBroker>(interval, b => b.PostAsync(…).GetAwaiter().GetResult(), broker)` | `.AddScheduledAction(interval, (sp, ct) => sp.GetRequiredService<INymBroker>().PostAsync(…, ct))` (same for a cron string) |
  | `broker.SetDeadLetterEndpoint("X")` / `AddWireTap("X")` / `SetMaxMessageAge(t)` | `.WithDeadLetterEndpoint("X")` / `.AddWireTap("X")` / `.DiscardMessagesOlderThan(t)` |
  | `broker.AddInputTransformer(instance, "X")` | `.AddInputTransformer<T>("X")` |
  | `new NymBrokerImpl(...)` | `services.AddNymBroker()…Build()` and resolve `INymBroker` |

  Scheduled actions can no longer be added after the broker is built.
- Dependencies: `Microsoft.Extensions.*`, `Microsoft.Data.Sqlite` 10.0.13, `AWSSDK.SQS` 4.0.100.19, `Microsoft.SourceLink.GitHub` 10.0.402.

## [0.13.0] - 2026-10-19

### Security

- `NymBroker.Endpoint.SqlServer` and `NymBroker.Idempotency.SqlServer` reference `System.Security.Cryptography.Pkcs` 10.0.13 directly. `Microsoft.Data.SqlClient` 7.1.1 (the latest) pulls in 9.0.18, which is affected by CVE-2026-84008 (high) and CVE-2026-70162 (moderate), both .NET denial-of-service vulnerabilities. The pin will be removed once SqlClient references a patched version.

### Added

- Output transformers (#83): `IOutputTransformer` and `AddOutputTransformer<T>(endpoint)` convert every message sent to an endpoint into the destination's own format, e.g. JSON → XML for a legacy system. They apply to `PostAsync`, `PostBatchAsync`, routes, topics and wire-tap or dead-letter endpoints. A null result sends nothing. Splitting a message to such an endpoint throws, and `StartAsync` throws if the broker would also listen on it without an input transformer. `samples/NymBroker.CsvSample` now also writes its orders as XML.

### Fixed

- A reassembled split message was counted as one more received message and processing time, and was copied twice (bytes → string → bytes) before processing. Now only the parts are counted, and the reassembled bytes are processed directly.

### Changed

- A message sent to several routes, or to several subscriber endpoints of a topic, is serialized once instead of once per destination.
- The broker's per-message log lines ("Routed message …", "Topic '…' delivered …", "Splitting message …") are logged at `Debug` instead of `Information`. At normal throughput they flooded production logs; the `nymbroker.messages.routed` metric counts the same events. Set the `NymBroker` category to `Debug` to see them again.
- The SQL endpoints and idempotency stores create their tables through one shared `AsyncOnce` helper (`NymBroker.Core.Endpoint`), instead of six hand-written lock-and-flag copies, some of which took the lock on every operation. `AsyncOnce` is public for endpoint and store authors.

### Removed

- **Breaking:** `IRouteBuilder<T>.Transform(fileName)` and `RouteContext.Transform`, obsolete no-ops since #48. Migration: delete the call; it never changed the message. To send a routed message in another format, use an output transformer on the destination.

## [0.12.1] - 2026-10-13

### Changed

- NuGet package tags and descriptions: shared tags for messaging and Enterprise Integration Patterns, plus per-package tags for the transport or database (`rabbitmq`, `azure-service-bus`, `sqs`, `postgresql`, …), so the packages show up in NuGet search.

## [0.12.0] - 2026-10-12

### Added

- Metric `nymbroker.message.age` (histogram, seconds, tag `source`): how old each message is when the broker starts processing it, measured from the envelope's `created`. It rises when a backlog builds, on every transport. Queue depth is still not measured by the broker; [docs/observability.md](docs/observability.md) lists where to read it for each transport.
- `samples/NymBroker.Benchmarks -- --latency`: a second results table from the broker's own metrics, with processing time p50/p99, message age p99, failures and retries per scenario ([docs/benchmarks.md](docs/benchmarks.md)).

### Changed

- **Breaking:** `StartAsync` now throws `InvalidOperationException` when a route, topic, dead-letter (`WithDeadLetterEndpoint`) or wire-tap target is not a registered endpoint (#81). Before, the broker started and the mistake only showed up later: a dead-lettered message was logged as "not found" and lost, and a route to an unknown endpoint was skipped with a warning. Migration: fix the endpoint name, or register the endpoint. The read-only messages were reworded at the same time (e.g. `Route target 'X' is read-only and cannot receive messages.`).

## [0.11.0] - 2026-10-12

### Added

- `NymBroker.Endpoint.Http`: a send-only HTTP / webhook endpoint (#77) — one request per message (`POST`, `PUT` or `PATCH`), the envelope or only its payload, `Idempotency-Key` and `X-NymBroker-*` headers, optional HMAC-SHA256 signature (`SigningSecret`), retries for timeouts, network errors, 408, 429 (honouring `Retry-After`) and 5xx, optional health-check URL, `AddHttpEndPoint` / `WithHttp()` (config type `Http`) on a named `IHttpClientFactory` client. A permanent failure such as 400 throws, so a route destination makes the source retry and then dead-letter the message.
- `samples/NymBroker.WebhookSample`: sending and receiving webhooks — signature verification with replay protection, a durable inbox, duplicate removal and an input transformer for another system's JSON.
- `NymBroker.Endpoint.AwsSqs`: an Amazon SQS endpoint (#75) — standard and FIFO queues, long polling, batched delete, `PostBatchAsync` via `SendMessageBatch`, health check, `AddAwsSqsEndPoint` / `WithAwsSqs()` (config type `AwsSqs`). Failed messages are retried through the queue's visibility timeout and redrive policy; messages that can never succeed go to the broker's dead-letter endpoint, because SQS cannot dead-letter a message on request. Bytes that SQS cannot carry as text are sent as Base64. Local testing with ElasticMQ: `scripts/setup-sqs.ps1`.
- `NymBroker.Endpoint.MySql`: a MySQL 8.0+ / MariaDB 10.6+ queue-table endpoint (#76) — same lifecycle, leases, retries and `Failed` rows as the PostgreSQL and SQL Server endpoints, `FOR UPDATE SKIP LOCKED` so several instances can poll one table, atomic `PostBatchAsync`, `AddMySqlEndPoint` / `WithMySql()` (config type `MySql`). Uses MySqlConnector.
- `NymBroker.Idempotency.MySql`: a durable idempotency store in a MySQL table (#76), `AddMySqlIdempotency`. Local testing: `scripts/setup-mysql.ps1`.
- `samples/NymBroker.AwsSqsSample`: SQS with the broker's dead-letter endpoint on a second queue, and FIFO ordering and deduplication.

## [0.10.0] - 2026-10-11

### Added

- `INymBroker.PostRawAsync(endpoint, Stream | ReadOnlyMemory<byte>, …)` posts bytes as-is: an existing envelope, or raw input for an input transformer (#74). A stream is read from its current position to the end, so non-seekable streams (a request body) work; the bytes are copied.
- `samples/NymBroker.EfCoreTransactionSample`: a consumer writing three tables with EF Core in one SQL Server transaction, with the SQL Server idempotency store.

### Removed

- **Breaking:** `INymBroker.PostAsync(string, Stream, …)` (#74). Passing a concrete stream such as `new MemoryStream(bytes)` bound to `PostAsync<T>` instead and failed at runtime; only a `(Stream)` cast reached it. Migration: `PostAsync(endpoint, (Stream)stream, …)` → `PostRawAsync(endpoint, stream, …)` — same parameters.

### Changed

- **Breaking:** `PostAsync<T>`, `PostBatchAsync<T>`, `PublishAsync<T>` and `PublishBatchAsync<T>` throw `ArgumentException` (pointing to `PostRawAsync`) when the message is a `Stream`, `byte[]`, `ReadOnlyMemory<byte>` or `Memory<byte>` (#74). Previously a stream failed with a serializer error, and bytes were posted as a Base64 message of type `System.Byte[]` that the receiver dropped as unknown.

## [0.9.5] - 2026-10-11

### Added

- RabbitMQ TLS: `RabbitMqSettings.UseTls`, `TlsServerName`, `ClientCertificatePath` and `ClientCertificatePassword`. The server certificate is always verified.
- [Production security](docs/security.md): TLS and certificate verification for RabbitMQ, SQL Server, PostgreSQL and Azure Service Bus, secrets, least-privilege permissions, and what can leak.

## [0.9.4] - 2026-10-11

### Added

- `samples/NymBroker.MediatRSample` and [MediatR patterns with NymBroker](docs/mediatr-comparison.md): commands, notifications, queries and pipeline behaviors as in MediatR, in a CQRS order API, with the reasoning and the pros and cons.

### Fixed

- RabbitMQ endpoint: stopping the listener now works properly (#73). `StopListeningAsync` stops new deliveries, waits for the message being handled, acks the pending batch (`BatchAckSize > 1`), then ends the listener. Previously the listener loop and the reconnect attempts kept running after stop, a message handled during stop and the unacked part of the batch were redelivered, handlers never saw the stop, and exceptions in the delivery callback were swallowed by RabbitMQ.Client. Starting an endpoint that is already listening now throws.
- Azure Service Bus endpoint: the processor is disposed when `StartProcessingAsync` fails (#73).

## [0.9.3] - 2026-10-10

### Added

- Building blocks for endpoint authors in `NymBroker` (Core), used by the built-in endpoints:
  - `LeasedQueueListener` (`NymBroker.Core.Endpoint.Queue`) — the listener loop of a lease-based queue table, with `ILeasedQueueSettings`, `QueueMessage`, `QueueMessageOutcome` and `QueueMessageStatus`. The SQLite, PostgreSQL and SQL Server endpoints now share it instead of three copies.
  - `EndpointHandler.InvokeAsync` — calls the broker's handler, logs an exception and returns `Retry`.
  - `HealthCheckResult.FromProbe` — runs an async connectivity probe with a timeout for `IEndPoint.HealthCheck()`.
  - `NymBrokerBuilder.AddConfiguredEndPoints` and `EndPointConfiguration.GetSettings<T>()` — the body of a `With…()` extension in one line.
  - `IExpiringIdempotencyStore` and `NymBrokerBuilder.AddIdempotencyStore` — registers a database idempotency store with a cleanup hosted service; the three `NymBroker.Idempotency.*` packages use it.
- `SqliteSettings`, `PostgresSettings` and `SqlServerSettings` implement `ILeasedQueueSettings`.

### Changed

- The SQLite endpoint writes the outcomes of handled messages on shutdown with a 10-second timeout (it waited without a limit), like the PostgreSQL and SQL Server endpoints.
- Log message templates unified across endpoints: a handler exception is logged as "Unhandled error dispatching message … on endpoint '…'" (RabbitMQ logged "Error processing message from {Queue}"), and a failed health check as "{EndpointKind} endpoint '{Name}' health check failed".

### Fixed

- `ApplyConfiguration` now sets `LoadedConfiguration`, so the documented `appsettings.json` route — `.ApplyConfiguration(BrokerConfigurationReader.Read(configuration)).WithSql()` (or any `With…()`) — registers those endpoints. Previously only `LoadConfiguration(file)` did, and the add-on entries were silently ignored.

- A consumer or subscriber that throws its own `OperationCanceledException` while the broker is not stopping — typically an `HttpClient` timeout (`TaskCanceledException`) — is now treated as a failure: retried by the transport or sent to the dead-letter endpoint, and counted as a failed consume. Previously the exception escaped `ProcessAsync` as if the broker were shutting down. The PostgreSQL and SQL Server endpoints then logged a misleading "Poll error" and left the message and the rest of its batch `InProgress` until the lease expired, and the Memory endpoint's listener stopped without logging anything. `ProcessAsync` still throws `OperationCanceledException` when its own token is cancelled.

## [0.9.2] - 2026-10-08

### Added

- Agent skills for building applications on NymBroker (`skills/`): setup, messages, consumers, routing, producer/worker, input transformers, scheduled actions, testing, observability, dead letters and troubleshooting. Download `nymbroker-skills.zip` from the GitHub release.
- Documentation: installing from NuGet, the samples and the benchmark.

### Changed

- The README's links are absolute, so they work on the nuget.org package page.

## [0.9.1] - 2026-10-07

### Changed

- `NymBroker` no longer depends on Cronos; cron expressions are parsed by a built-in, Cronos-compatible implementation.

