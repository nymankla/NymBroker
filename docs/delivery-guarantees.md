# Delivery guarantees and endpoint capabilities

[← User guide](user-guide.md)

Choose an endpoint based on where its data lives and how it settles a received message. NymBroker does not provide exactly-once processing: the transport and the consumer's side effects are not committed in one transaction. The [transactional outbox and inbox](transactional-outbox.md) tie sending a message, and recording a received one, to your own database transaction; delivery stays at least once.

## Delivery semantics

Delivery is **at least once only when the source transport can redeliver and is configured to do so**. RabbitMQ, Azure Service Bus, Amazon SQS, SQLite, PostgreSQL, SQL Server and MySQL can retry a message after a handler failure or an interrupted delivery. Redelivery can repeat consumer side effects, so consumers should be idempotent. A durable transport does not by itself make consumer side effects exactly once.

Memory and File do not redeliver after handing a message to the broker. Memory removes the item from its in-process channel before calling the handler. File renames the input to `.processed` before calling the handler. A failure after either boundary is logged; it is not automatically retried by that endpoint. Configure a broker dead-letter endpoint to retain failures where applicable, and make file-side effects recoverable if a process can stop during handling.

### Consume and settlement boundaries

| Endpoint type | When the source is settled | What a crash can mean |
|---|---|---|
| Memory | The item is read from the channel before handler invocation. | A process restart loses queued items. A failure or crash after the read does not cause redelivery. |
| File | The input is renamed to `.processed` before handler invocation. | An unprocessed or failed file is not automatically picked up again. Pending input files remain on disk across a process restart, subject to filesystem behavior; `.processed` files require operator recovery or a separate replay process. |
| SQLite, PostgreSQL, SQL Server, MySQL | A claimed row is marked completed/failed, or returned to pending, after handling. Claims use leases; an interrupted claim can be retried after lease expiry. | A crash after consumer side effects but before settlement can repeat those effects. A crash before handling leaves the claim to expire and be delivered again. |
| RabbitMQ | The message is acknowledged after handling (successful acknowledgements may be batched); failures are negatively acknowledged. | If the broker does not receive an acknowledgement, it can redeliver the message. A crash after consumer side effects but before acknowledgement can repeat them. |
| Amazon SQS | The messages of a receive batch are deleted after the whole batch has been handled; failed ones become visible again after `RetryDelay`. | If the visibility timeout expires before deletion (slow batch, crash), SQS delivers the message again. A crash after consumer side effects but before deletion can repeat them. |
| Azure Service Bus | The peek-locked message is completed, abandoned, or dead-lettered after handling. | If settlement fails or the lock expires before settlement, Service Bus can deliver it again. A crash after consumer side effects but before completion can repeat them. |

Graceful shutdown waits for in-flight processing where the endpoint supports it, but it cannot make a consumer's external side effects atomic with transport settlement. A Memory or File handler that still runs 40 seconds after the stop began (30 to finish, 10 after its cancellation) is abandoned: it may complete later, also after the endpoint has been started again, and its message is not delivered again. Abrupt termination follows the crash behavior above. For SQL queues, use a lease timeout of at least twice the longest handler duration; a handler that outlives its lease can overlap a later delivery ([Slow batches](#slow-batches-on-the-sql-endpoints)).

### When the broker fails to start

If one endpoint fails to start, for example because its server can't be reached, `StartAsync` stops the endpoints that had already started and throws. Messages those endpoints had received by then are not processed. What happens to them depends on the endpoint:

- **Memory: they are lost**, and so is everything else queued on the endpoint, including messages you posted before `StartAsync` and deferred ones. Each is logged. They don't go to the broker's dead-letter endpoint, and a later successful `StartAsync` doesn't bring them back.
- **File:** a file read before the endpoint had stopped is logged and stays in the folder, with its extension replaced by `.processed`. Give it its old name to have it read again. Files not read yet are picked up by the next start.
- **All others** keep the message and deliver it again.

If a message must survive a failed start, use a durable endpoint, or post to the Memory endpoint only after `StartAsync` has returned.

### Slow batches on the SQL endpoints

The messages of a claimed batch share one lease (`LeaseTimeout`), and their outcomes are written together when the batch is done. So that a batch doesn't outlast its lease, the endpoint starts no more of its messages once half of the lease has passed. It finishes the ones already started, writes their outcomes and gives the rest back to the queue. A message given back has not been handled, and it doesn't use up one of its `MaxRetryCount` attempts.

This works as long as each message takes less than half of `LeaseTimeout`, including the time it waits for a rate limit or an open circuit breaker. If one message takes longer than the whole lease, another instance can claim and handle it at the same time, and the first instance's outcome is then not written. With several busy instances such a message can be handled again and again. The endpoint logs a Warning, `longer than its lease`, whenever a batch took longer than its lease: raise `LeaseTimeout`.

### Ordering

NymBroker does **not** guarantee end-to-end ordering. A retry can be delivered after later messages; competing consumers and parallel processing can complete messages in a different order; filesystem enumeration and database polling are not a global ordering contract. Azure Service Bus, Amazon SQS and the SQL endpoints with `MaxConcurrentCalls` greater than one explicitly permit concurrent handling. If order matters, partition or serialize work at the application/transport level and make retries safe.

## Endpoint capability matrix

“Durable” describes the endpoint's backing store, not every configuration or failure mode. Database and broker durability also depend on the server's persistence and recovery configuration.

| Endpoint | Data durability | Multi-node suitability | Native dead-letter support | Recommended use and limitations |
|---|---|---|---|---|
| **Memory** | No; held only in process memory. | No. | No; failures can go to the broker dead-letter endpoint. | Tests and transient in-process work. A restart loses queued items, and a consumed item is not redelivered after failure. |
| **File** | Files persist according to the local filesystem and storage configuration. | No shared-directory coordination guarantee; use one consumer instance per input directory. | No; failures can go to the broker dead-letter endpoint. | File drops and simple integrations. Inputs are renamed to `.processed` before handling, so handler failures are not automatically retried; filesystem order is not guaranteed. |
| **SQLite** | Yes for a file database, subject to SQLite settings and storage. Default WAL with `Synchronous.Normal` survives an application crash, but the latest commits can be lost on power loss; use `Full` for stricter durability. `:memory:` is volatile. | **Single host only**; do not use as a multi-node shared queue or place the database on a shared network filesystem. | Yes; terminal failures are kept as `Failed` rows (default `UseNativeDeadLetter = true`). | Local/single-host applications and edge devices. SQLite locking and a local database are not a substitute for a shared multi-node queue. |
| **PostgreSQL** | Yes, subject to PostgreSQL durability configuration. | Yes; multiple instances can claim rows safely. | Yes; terminal failures are retained as `Failed` rows (default enabled). | Shared durable queues for deployments already using PostgreSQL. |
| **MySQL** | Yes, subject to InnoDB durability configuration (`innodb_flush_log_at_trx_commit = 1`, the default). | Yes; multiple instances can claim rows safely (`SKIP LOCKED`). | Yes; terminal failures are retained as `Failed` rows (default enabled). | Shared durable queues for deployments already using MySQL 8.0+ or MariaDB 10.6+. |
| **SQL Server** | Yes, subject to SQL Server durability configuration. | Yes; multiple instances can claim rows safely. | Yes; terminal failures are retained as `Failed` rows (default enabled). | Shared durable queues for deployments already using SQL Server. |
| **RabbitMQ** | Yes by default: durable queues, persistent messages, and `PostAsync` returns once RabbitMQ has confirmed the message. If the queue was deleted meanwhile, it is declared again and the message is sent once more, with a warning in the log. `DurablePublish = false` turns the last two off for speed, and messages can then be lost on a broker restart, a failed connection or a deleted queue without the caller knowing. | Yes, with a shared broker and suitable queue topology. | Only if the queue has a dead-letter exchange configured; poison messages are rejected without requeue. | Existing RabbitMQ deployments. By default a failed message is requeued once; another failure is rejected. Configure a dead-letter exchange if rejected messages must be retained. |
| **Amazon SQS** | Yes; backed by the managed SQS queue. | Yes; multiple consumers can receive from the same queue. | Through the queue's redrive policy for retried messages; messages that can never succeed go to the broker dead-letter endpoint (SQS cannot dead-letter on request). | Managed AWS queues, standard or FIFO. Standard queues can deliver a message more than once and out of order; FIFO queues keep order per message group. |
| **HTTP** (send only) | Not applicable: nothing is stored; a request is retried for transient failures, then the source message is retried. | Yes; any number of senders. | No; it is a destination, so the source's dead-lettering applies. | REST APIs and webhooks. At least once: a retry after a lost response sends the request again, so the receiver should deduplicate on `Idempotency-Key`. |
| **Azure Service Bus** | Yes; backed by the managed Service Bus entity. | Yes; multiple consumers can use the same queue or subscription. | Yes; the entity's dead-letter queue is used (default enabled). | Managed Azure queues and topics. Delivery is lock-based; parallel calls and lock expiry can cause concurrent or repeated handling. |

**Split messages and several instances.** "Multi-node suitability" is about whole messages. A message posted with `splitThresholdBytes` is reassembled in memory by the instance that receives its parts, and parts already received are completed in the queue. When several instances consume one queue, the parts of one message can land on different instances and are never reassembled: the message is lost after 2 hours. Don't split messages sent to a queue that several instances consume; keep them under the transport's size limit instead ([Sending messages](sending-messages.md)).

Retry limits, `UseNativeDeadLetter = false`, the broker's dead-letter endpoint and duplicate detection (which store suits one host or several) are in [Reliability](reliability.md).
