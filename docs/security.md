# Production security

[← User guide](user-guide.md)

Out of the box, NymBroker is set up for the local Docker containers in `scripts/`: plaintext RabbitMQ, a SQL Server connection that skips certificate verification, and well-known passwords. Before production, every transport needs an encrypted, verified connection, a least-privilege identity, and secrets from a secret store. This page shows how for each endpoint, and what else can leak.

> **Trace context.** Envelopes carry the sender's W3C `traceParent` / `traceState` ([Observability](observability.md#trace-context-across-messages)). If messages leave your trust boundary, turn it off with `.ConfigureTracing(o => o.PropagateTraceContext = false)`.

> **Connection strings have no default.** Every SQL Server, PostgreSQL, MySQL and SQLite endpoint and store requires `ConnectionString`: registration throws an `ArgumentException` naming the endpoint when it is missing, so a forgotten setting never falls back to a local server. The connection strings in the samples and `scripts/` are for the local Docker containers (well-known passwords, `TrustServerCertificate=True`); don't copy them to production. `RabbitMqSettings` still defaults to `localhost` with `guest` / `guest` and no TLS, like the RabbitMQ client: RabbitMQ accepts `guest` only from the local machine, but always set the connection settings explicitly in production.

## Checklist

- [ ] Every connection is encrypted **and** verifies the server certificate (no `TrustServerCertificate=True`, no SSL mode below `VerifyFull`, `UseTls = true` for RabbitMQ).
- [ ] Secrets come from a secret store or a managed identity, not from `queuesettings.json` or source control.
- [ ] Each application identity has only the permissions it needs; the queue tables are created by a deployment step, not by the app (`AutoCreateTable = false`).
- [ ] Only trusted producers can write to the queues the broker consumes.
- [ ] Payload logging (`AddMessageLoggingFilter`) is off, and File dead-letter / wire-tap folders are access-controlled.
- [ ] The health endpoint is not public.
- [ ] The [dashboard](dashboard.md), if you use it, requires authorization (or stays local-only), and payloads are off or redacted.
- [ ] The app runs on the latest .NET 11 patch runtime (see [Untrusted producers](#untrusted-producers)).
- [ ] Payloads that pass through a service you don't fully trust (a shared broker, a partner's queue, a long-lived dead-letter queue) are [protected](#payload-protection), with keys from a secret store.

## Secrets

- Keep connection strings and passwords out of `queuesettings.json` and the repository. Read endpoint configuration from `IConfiguration` so secrets can come from environment variables, [user secrets](https://learn.microsoft.com/aspnet/core/security/app-secrets) during development, or Azure Key Vault / your platform's secret store in production:

  ```csharp
  builder.Services.AddNymBroker()
      .ApplyConfiguration(BrokerConfigurationReader.Read(builder.Configuration))   // section "NymBroker"
      .WithSqlServer()
      .Build();
  ```

  With the default configuration providers, an environment variable such as `NymBroker__Endpoints__0__Config__connectionString` overrides the value from `appsettings.json`.
- Prefer identities over passwords where the service supports them: a managed identity for Azure Service Bus and Azure SQL (below), Windows integrated authentication for on-premises SQL Server.
- A `TokenCredential` can only be set in code (`AzureServiceBusSettings.Credential` is `[JsonIgnore]`), so it never ends up in a config file. The same goes for `AwsSqsSettings.Credentials`.

## RabbitMQ

Turn on TLS and use the broker's TLS port:

```csharp
.AddRabbitMqEndPoint("Orders", new RabbitMqSettings
{
    HostName        = "rabbit.prod.example.com",
    Port            = 5671,                                  // AMQPS
    UseTls          = true,
    User            = "orders-service",
    Password        = builder.Configuration["Rabbit:Password"],
    VirtualHost     = "orders",
    ReadQueueName   = "orders.in"
}, EndpointMode.ReadOnly)                                    // consumes only, so no WriteQueueName
```

| Setting | Meaning |
|---|---|
| `UseTls` | Connect over TLS. The server certificate is **always verified**: it must chain to a CA the machine trusts, be valid, and match the server name. There is no setting to turn verification off. |
| `TlsServerName` | The name the certificate must match. Defaults to `HostName`; set it when you connect by IP address or through an alias that isn't in the certificate. |
| `ClientCertificatePath`, `ClientCertificatePassword` | A PKCS#12 (`.pfx`) client certificate for mutual TLS, when the broker requires one. Keep the password in the secret store. |

- **Certificate trust:** if the broker's certificate comes from a private CA, install that CA in the machine's trust store (on Linux containers: copy it to `/usr/local/share/ca-certificates/` and run `update-ca-certificates` in the image). Don't work around a trust error by weakening verification.
- **Identity:** create a user per application with permissions only on its own virtual host and queues. RabbitMQ's built-in `guest` user only works from localhost, so the default settings fail against a remote broker by design.
- **Dead letters:** configure a dead-letter exchange on each consumed queue; otherwise rejected messages are dropped (see [Reliability](reliability.md)).
- TLS on the broker side: [RabbitMQ TLS support](https://www.rabbitmq.com/docs/ssl).

## SQL Server

Microsoft.Data.SqlClient (7.x in NymBroker) encrypts by default (`Encrypt=Mandatory`) and verifies the server certificate — unless the connection string turns verification off. The local development containers' connection string does exactly that with `TrustServerCertificate=True`; **never deploy it**. It keeps the traffic encrypted but stops the client from checking *who* it is talking to, so a machine in the middle can read and change every message.

```text
Server=tcp:sql.prod.example.com,1433;Database=orders;User ID=nymbroker_orders;Password=<from secret store>;Encrypt=Mandatory;TrustServerCertificate=False
```

| Keyword | Production value |
|---|---|
| `Encrypt` | `Mandatory` (the default) or `Strict` (TDS 8.0, SQL Server 2022 and Azure SQL; the certificate is always verified and `TrustServerCertificate` has no effect). Never `False` / `Optional`. |
| `TrustServerCertificate` | `False` (the default). Fix a certificate error by fixing the certificate, not with this flag. |
| `HostNameInCertificate` | Only when you connect through an alias that isn't in the certificate's subject alternative names. It changes the expected name; it does not skip the trust or expiry checks. |
| `ServerCertificate` | Optional pinning: the path of the expected server certificate (`.cer`, PEM or DER). Must be updated on every certificate renewal. |

**Certificate:** the server certificate must include the name clients connect with in its subject alternative names, and its issuing CA must be trusted on every client host and container. An enterprise CA is not automatically trusted inside a Linux container.

**Identity:**

- Azure SQL with a managed identity — no password at all:

  ```text
  Server=tcp:<server>.database.windows.net,1433;Database=orders;Authentication=Active Directory Managed Identity;Encrypt=Strict
  ```

  SqlClient 7 moved the built-in Microsoft Entra ID modes into a separate package: add `Microsoft.Data.SqlClient.Extensions.Azure` at the same version as `Microsoft.Data.SqlClient` to your application.
- On-premises: Windows integrated authentication (`Integrated Security=true`) or a SQL login whose password comes from the secret store. Never `sa`.

**Permissions:** create the queue table (and the idempotency and schedule tables) in a deployment step with a privileged identity, then run the application with `AutoCreateTable = false` and only these rights:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON dbo.orders_queue TO nymbroker_orders;                -- DELETE: removing old rows
GRANT SELECT, INSERT, UPDATE, DELETE ON dbo.nymbroker_idempotency TO nymbroker_orders;   -- only with AddSqlServerIdempotency
GRANT SELECT, INSERT, UPDATE ON dbo.nymbroker_schedule TO nymbroker_orders;                 -- only with AddSqlServerScheduleStore
GRANT SELECT, INSERT, UPDATE, DELETE ON dbo.nymbroker_outbox TO nymbroker_orders;       -- only with AddSqlServerOutbox
```

Queue listeners also need `SELECT, DELETE` on `<table>_deferred`, and whoever posts deferred messages needs `INSERT` on it ([Deferred messages table](endpoints-and-configuration.md#deferred-messages-table)).

`DELETE` on the queue table is what lets a listener [remove old rows](endpoints-and-configuration.md#removing-old-rows). To run without it, set `CompletedRetention` and `FailedRetention` to `TimeSpan.Zero` and clean up some other way; otherwise an error is logged at every cleanup.

Producers that only post need `INSERT`. With `AutoCreateTable = true` the identity additionally needs `CREATE TABLE` / `ALTER` rights on the schema.

References: [Encryption and certificate validation](https://learn.microsoft.com/sql/connect/ado-net/encryption-and-certificate-validation), [Microsoft Entra authentication with SqlClient](https://learn.microsoft.com/sql/connect/ado-net/sql/azure-active-directory-authentication), [SqlClient security best practices](https://learn.microsoft.com/sql/connect/ado-net/sql/application-security-scenarios-sql-server).

## PostgreSQL

Npgsql's default `SSL Mode=Prefer` neither requires encryption nor verifies the certificate, and `Require` encrypts without verifying. Use `VerifyFull`:

```text
Host=pg.prod.example.com;Database=orders;Username=nymbroker_orders;Password=<from secret store>;SSL Mode=VerifyFull
```

- `VerifyFull` requires TLS and checks both the certificate chain and the host name. If the server's CA is not in the machine's trust store, point to it with `Root Certificate=/path/ca.crt` (or the `PGSSLROOTCERT` environment variable).
- Client certificates: `SSL Certificate`, `SSL Key` and `SSL Password`.
- **Permissions:** as for SQL Server — create the tables in a deployment step, run with `AutoCreateTable = false`, and grant `SELECT, INSERT, UPDATE, DELETE` on the queue table (plus `DELETE` on the idempotency table; `SELECT, INSERT, UPDATE` on the schedule table; `SELECT, INSERT, UPDATE, DELETE` on the outbox table). `LISTEN` / `NOTIFY` (`UseNotifications`) need no extra grant. The `<table>_deferred` rights are the same as for SQL Server.

Reference: [Npgsql security and encryption](https://www.npgsql.org/doc/security.html).

## MySQL

MySqlConnector's default `SslMode=Preferred` encrypts when the server offers TLS but **does not verify the certificate**, and falls back to plaintext. Require a verified connection:

```text
Server=mysql.prod.example.com;Database=orders;User ID=nymbroker_orders;Password=<from secret store>;SslMode=VerifyFull
```

- `VerifyFull` requires TLS and checks the certificate chain and the host name (`VerifyCA` skips the host name). If the server's CA is not in the machine's trust store, add `SslCa=/path/ca.pem`. Client certificates: `SslCert` and `SslKey`.
- Don't add `AllowPublicKeyRetrieval=True` outside local development: it lets a man in the middle supply the key used to encrypt the password.
- **Permissions:** create the tables in a deployment step, run with `AutoCreateTable = false`, and grant `SELECT, INSERT, UPDATE, DELETE` on the queue table (plus `DELETE` on the idempotency table; `SELECT, INSERT, UPDATE` on the schedule table):

  ```sql
  GRANT SELECT, INSERT, UPDATE, DELETE ON orders.nymbroker_messages TO 'nymbroker_orders'@'%';
  GRANT SELECT, INSERT, DELETE ON orders.nymbroker_messages_deferred TO 'nymbroker_orders'@'%';
  GRANT SELECT, INSERT, UPDATE, DELETE ON orders.nymbroker_idempotency TO 'nymbroker_orders'@'%';   -- only with AddMySqlIdempotency
  GRANT SELECT, INSERT, UPDATE ON orders.nymbroker_schedule TO 'nymbroker_orders'@'%';                 -- only with AddMySqlScheduleStore
  GRANT SELECT, INSERT, UPDATE, DELETE ON orders.nymbroker_outbox TO 'nymbroker_orders'@'%';     -- only with AddMySqlOutbox
  ```

Reference: [MySqlConnector connection options](https://mysqlconnector.net/connection-options/).

## Azure Service Bus

Connections always use TLS with certificate verification; nothing to configure. What matters is the credential:

- **Prefer a managed identity** over a connection string:

  ```csharp
  .AddAzureServiceBusEndPoint("Orders", new AzureServiceBusSettings
  {
      FullyQualifiedNamespace = "orders-prod.servicebus.windows.net",
      Credential              = new DefaultAzureCredential(),   // Azure.Identity, referenced by your app
      QueueName               = "orders"
  })
  ```

  Assign the identity the **Azure Service Bus Data Sender** and/or **Data Receiver** role on the queue or topic, not the whole namespace.
- If you must use a connection string, use a shared access policy scoped to the entity with only `Send` or `Listen` rights — never `RootManageSharedAccessKey` (the emulator's key) or `Manage`.

## Amazon SQS

Connections use HTTPS with certificate verification; nothing to configure (only point `ServiceUrl` at an `http://` address for local development). What matters is the identity:

- **Use an IAM role** (EC2 instance profile, ECS task role, EKS service account) and leave `Credentials` unset: the AWS SDK's default chain picks it up. Never put access keys in `queuesettings.json`.
- Grant only what the endpoint uses, on the queue's ARN. A producer needs `sqs:SendMessage` (plus `sqs:GetQueueUrl` when you set `QueueName`, and `sqs:GetQueueAttributes` for the health check); a consumer needs `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility` and `sqs:GetQueueAttributes`.
- Turn on server-side encryption (SSE-SQS or SSE-KMS) for queues that carry personal or confidential data; with KMS, the role also needs `kms:Decrypt` and `kms:GenerateDataKey` on the key.

## HTTP

- Use `https://` URLs; the server certificate is always verified (there is no setting to turn that off). Plain `http://` is for local development only.
- **Signing.** With `SigningSecret` set, every request carries `X-NymBroker-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>` over `"<t>." + body`. The receiver recomputes it with the same secret, compares in constant time and rejects timestamps more than a few minutes old (replays) — [NymBroker.WebhookSample](../samples/NymBroker.WebhookSample) has a verifier. Use a long random secret per receiver and rotate it like a password.
- API keys and tokens go in `Headers` or, better, in a handler added through `AddHttpEndPoint`'s client configuration (refreshing OAuth tokens). Header values are never logged; keep them out of `queuesettings.json` — load them from a secret store.
- **Redirects** are not followed unless `MaxRedirects` is above 0. When they are, the endpoint never follows `https` to `http`, and it sends `Headers` only to the scheme, host and port of `Url`. Handlers added through the client configuration run on every hop, so an auth handler should check the request's host before it adds a token.
- **Receiving:** authenticate every webhook (signature or API key) before storing anything, limit the body size, and answer quickly (store, then `202`).

## SQLite

SQLite has no network or authentication: whoever can open the file can read and change the queue.

- Put the database file in a directory only the application's account can read and write; never on a network share.
- The payloads are stored unencrypted. Use an encrypted disk if the messages contain personal or confidential data.

## Payload protection

TLS protects a message on the wire, but the queue, table, file or broker it rests in still holds the plaintext. `ProtectPayloads` encrypts the envelope's `message` field for the endpoints you name, with authenticated encryption (AES-GCM), so a changed payload is detected as well. Everything else in the envelope stays readable — id, correlation id, message type, address, timestamps and trace context — so routing, idempotency, expiry, dead-lettering and tracing work as before.

```csharp
builder.Services.AddNymBroker()
    .WithRabbitMq()
    .ProtectPayloads(
        sp => new AesGcmPayloadProtector(new AesGcmPayloadProtectorOptions { CurrentKeyId = "2026-11" }
            .AddKeyFromBase64("2026-11", configuration["NymBroker:Keys:2026-11"]!)),   // from a secret store
        o => o.ForEndpoints("PartnerOut")          // encrypt what the broker sends there
              .RequireOnReceive("PartnerIn"))      // and refuse plaintext arriving here
    .Build();
```

A protected envelope looks like this (the `protection` block is added only to protected envelopes):

```json
{ "id": "…", "correlationId": "…", "address": { "to": "PartnerOut" }, "messageType": "orders.created",
  "created": "…", "protection": { "alg": "AES-GCM", "kid": "2026-11" }, "message": "<Base64 nonce | ciphertext | tag>" }
```

- **Sending.** Every envelope the broker sends to a listed endpoint is protected: posts, batches, deferred posts, routes, topics, wire taps, dead letters and outbox sends. Split messages are compressed before they are protected, and each part is protected on its own. An envelope that is protected already (a wire-tapped or dead-lettered copy of a protected message) is sent unchanged. Envelopes to endpoints you don't list stay plaintext, so in-process Memory hops cost nothing.
- **Receiving.** A protected payload is decrypted on **every** endpoint, before filters, routes and consumers see it. Plaintext is accepted unless the endpoint is in `RequireOnReceive`, so senders can be switched over one by one.
- **Failures** are dead-lettered, with the received bytes, so the copy stays encrypted:
  - `PayloadUnprotectFailed`: unknown key id, wrong key, tampered payload, a payload moved into another envelope (the id, correlation id and type are authenticated with it), another algorithm, or no protector configured.
  - `PayloadNotProtected`: plaintext on a `RequireOnReceive` endpoint.
- **Keys.** 128-, 192- or 256-bit AES keys, identified by a key id that travels in the envelope (it must not be secret). Generate one with `Convert.ToBase64String(RandomNumberGenerator.GetBytes(32))`. Every receiver needs every key that may still be in a queue.
- **Rotation.**
  1. Add the new key to every receiver's key ring.
  2. Make it `CurrentKeyId` on the senders.
  3. Remove the old key once no message encrypted with it is left (also in dead-letter queues you may replay).
- **Your own algorithm or key service.** Implement `IPayloadProtector` (`Protect` / `Unprotect` with the associated data the broker passes in) and register it with `ProtectPayloads(sp => …, …)`.

[NymBroker.PayloadProtectionSample](../samples/NymBroker.PayloadProtectionSample) runs this against a SQLite queue and checks the outcome: the stored rows, a key rotation, and the three ways a message is refused. Run it with `dotnet run --project samples/NymBroker.PayloadProtectionSample`.

What it does not cover:

- An endpoint with an output transformer can't be protected: its bytes are not an envelope. An endpoint with an input transformer can't require protection: it receives a foreign format. `Build()` throws for both.
- Raw posts (`PostRawAsync`) to a protected endpoint must be NymBroker envelopes; anything else throws.
- An HTTP endpoint with `BodyFormat = Payload` sends only the `message` field. For a protected endpoint that is the Base64 ciphertext without its key id, so keep the default `Envelope` format there.
- The [outbox](transactional-outbox.md) table holds the plaintext envelope (it is your application's database); the dispatcher protects it when it sends.
- The `deadLetter` block (reason, exception message) is not encrypted, so keep personal data out of exception messages.
- The [dashboard](dashboard.md) shows the Base64 ciphertext of protected payloads. It has no keys.

## What else can leak

| Where | What | Protect by |
|---|---|---|
| `AddMessageLoggingFilter()` | Logs every message **with its payload** at `Debug` | Don't enable it in production, or make sure `Debug` logs of category `NymBroker` aren't collected |
| File endpoints used as dead-letter or wire-tap targets | Full message envelopes, written as JSON files | Restrict the folder's permissions; clean it up on a schedule |
| SQL queue tables | Payloads, plus exception messages in `last_error` | Database permissions; old rows are [deleted after 30 / 90 days](endpoints-and-configuration.md#removing-old-rows) by default, so set shorter times if your data rules require it |
| Health endpoint (`AddNymBroker` health check) | Endpoint names and connection error messages | Don't expose `/health` publicly; map it on an internal port or require authorization |
| Metrics and traces | Endpoint, topic, message-type and consumer names — never payloads | Nothing extra; they are safe to export |
| [Dashboard](dashboard.md) (`NymBroker.Dashboard`) | The system's shape, queue contents, `last_error` texts, and payloads when `ShowPayloads` is on | See [Dashboard](#dashboard) |

## Dashboard

`NymBroker.Dashboard` is read-only, but it shows your endpoints, routes and queue contents.

- **Require authorization**: `app.MapNymBrokerDashboard().RequireAuthorization("Operations")`. Always do this when a reverse proxy runs in front of the app. Without a policy the dashboard answers only loopback requests for `localhost` or a loopback address, and refuses those that show signs of a proxy, but a proxy on the same machine that adds no header and rewrites `Host` can't be detected. Don't set `AllowAnonymousRemoteAccess` on a network others can reach.
- **Payloads** are hidden outside Development. If you turn them on (`ShowPayloads = true`), mask personal data with `RedactPayload`. Envelope fields and `last_error` are always shown, so keep personal data out of exception messages.
- Every response has a strict `Content-Security-Policy` (nothing is loaded from elsewhere), `X-Frame-Options: DENY` and `X-Content-Type-Options: nosniff`; API responses are not cached.

Details: [Dashboard → Security](dashboard.md#security).

## Replaying and removing failed messages

`INymBroker.GetQueueReplayer` moves failed SQL queue messages back to pending, and `GetQueueFailedRemover` deletes them ([reliability](reliability.md#inspecting-and-replaying)). Replay runs consumers' side effects again and removal discards a message for good, so treat both as operator actions:

- Expose them only behind your admin authorization (for example the same policy as the dashboard), never to the producers or consumers of the queue.
- Grant them separately: `IQueueInspector` is read-only, and `IQueueReplayer` and `IQueueFailedRemover` are separate interfaces, so a support tool can show failed messages without being able to replay or delete them, or replay without deleting.
- Every call is logged at `Warning` with the endpoint and message ids. Add the operator to the log with a logging scope (`using (logger.BeginScope(new Dictionary<string, object> { ["Operator"] = user }))`) and keep those logs as your audit trail.
- The database account needs `UPDATE` and `DELETE` on the queue table, which a listener already has.

## Untrusted producers

The broker processes whatever arrives on the endpoints it listens to. Anyone who can write to a queue can make consumers run, and can send split-message parts that never complete — the broker keeps incomplete parts in memory for up to two hours. Restrict write access to the transport (database permissions, RabbitMQ and Service Bus rights) to trusted producers, and validate message contents in consumers like any other input.

A split message may be at most 64 MiB once it is reassembled and decompressed (`LimitSplitMessageSize` changes this). The built-in decoders stop as soon as they pass the limit, so a few kilobytes of crafted data cannot expand until the process runs out of memory, and the message is dead-lettered as `MessageTooLarge`. Keep the limit as low as your largest real message. A custom `ICompressor` decompresses in full before the broker can check the size, so it has to cap its own output.

The envelope's `messageType` selects only among the types the application registered (by a consumer, route or topic). The broker never resolves it with reflection, and it deserializes a payload only when a consumer or subscriber takes that type. A sender therefore cannot make the receiver load an assembly or construct a type of its choosing. Up to 0.31.0 an assembly-qualified name was resolved with `Type.GetType` and deserialized before the consumer lookup (GHSA-766x-968x-vxgc).

The broker decompresses incoming split messages with .NET's Brotli or Zstandard decoder (whichever codec the parts name, so both are reachable whatever compressor the receiver is configured with). Both are part of the .NET runtime, not of a NuGet package. A flaw in that decoder can be reached by anyone who can write to a queue the broker listens to (for example [CVE-2026-111497](https://msrc.microsoft.com/update-guide/vulnerability/CVE-2026-111497), an out-of-bounds write fixed in .NET 10.0.14). Updating NymBroker does not fix such flaws: keep the runtime on your hosts and in your container images on the latest .NET 11 patch. `dotnet list package --vulnerable` does not report runtime vulnerabilities.
