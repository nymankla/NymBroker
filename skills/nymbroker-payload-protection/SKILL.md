---
name: nymbroker-payload-protection
description: Encrypt NymBroker message payloads at rest with ProtectPayloads and AES-GCM (AesGcmPayloadProtector) for chosen endpoints, require encrypted messages on receiving endpoints, rotate keys safely, and handle PayloadUnprotectFailed / PayloadNotProtected dead letters; or plug in a custom IPayloadProtector (Key Vault, KMS). Use when the user wants to encrypt messages, protect personal or confidential data in a queue, table, broker, partner queue or dead-letter queue, end-to-end / message-level encryption, key rotation, or asks why messages are dead-lettered with a payload protection reason.
---

# Payload protection (message-level encryption)

TLS protects a message on the wire; the queue table, broker, file or dead-letter queue it rests in still holds plaintext. `ProtectPayloads` encrypts the envelope's `message` field with authenticated AES-GCM for the endpoints you name. Id, correlation id, message type, address, timestamps and trace context stay readable, so routing, duplicate detection, expiry, dead-lettering and tracing keep working.

Needs NymBroker 0.28.0 or later. Types are in namespace `NymBroker.Core.Protection` (core package). Docs: https://github.com/nymankla/NymBroker/blob/master/docs/security.md#payload-protection · sample: https://github.com/nymankla/NymBroker/tree/master/samples/NymBroker.PayloadProtectionSample

## 1. Decide

From the code and the user (ask what is unclear):

- **Which endpoints carry sensitive payloads** through storage someone else can read: a shared broker, a partner's queue, SQL queue tables others can query, long-lived dead-letter queues. In-process Memory hops don't need it.
- **Who receives them.** Every receiving app needs the keys. A non-NymBroker receiver cannot decrypt — don't protect endpoints read by other systems unless they implement the same format.
- **Where keys come from**: a secret store (Key Vault, AWS Secrets Manager, user secrets in development). Never in `appsettings.json` or source control.
- **Conflicts** (all make `Build()` throw or misbehave): an endpoint with an **output transformer** can't be protected; one with an **input transformer** can't require protection; an HTTP endpoint with `BodyFormat = Payload` would send only the ciphertext without its key id — keep `Envelope` there.

## 2. Configure

```csharp
using NymBroker.Core.Protection;

builder.Services.AddNymBroker()
    // … endpoints …
    .ProtectPayloads(
        sp => new AesGcmPayloadProtector(new AesGcmPayloadProtectorOptions { CurrentKeyId = "2026-11" }
            .AddKeyFromBase64("2026-11", builder.Configuration["NymBroker:Keys:2026-11"]!)),
        o => o.ForEndpoints("PartnerOut", "Orders")     // encrypt everything the broker sends there
              .RequireOnReceive("PartnerIn"))           // dead-letter plaintext arriving here
    .Build();
```

- Keys: 128-, 192- or 256-bit AES. Generate one with `Convert.ToBase64String(RandomNumberGenerator.GetBytes(32))` and store it in the secret store. The key id travels in the envelope and is not secret; a date-like id (`"2026-11"`) makes rotation easy to follow.
- Sending: posts, batches, deferred posts, routes, topics, wire taps, dead letters and outbox sends to a listed endpoint are protected. Split messages are compressed first, then each part is protected. An already-protected envelope is sent unchanged.
- Receiving: a protected payload is decrypted on **every** endpoint before filters, routes and consumers — consumers need no changes. Plaintext is accepted unless the endpoint is in `RequireOnReceive`.
- `PostRawAsync` to a protected endpoint must be a NymBroker envelope; anything else throws.

## 3. Roll out

To switch an existing flow without losing messages:

1. Deploy the key ring to **all receivers** first (no `ForEndpoints` change needed for them to decrypt).
2. Add the endpoint to `ForEndpoints` on the senders.
3. When no plaintext is left in the queue, add it to `RequireOnReceive` on the receivers.

## 4. Rotate a key

1. Add the new key to every receiver's ring (`.AddKeyFromBase64("2027-05", …)` alongside the old one).
2. Set `CurrentKeyId = "2027-05"` on the senders.
3. Remove the old key once no message encrypted with it remains — including in dead-letter queues and failed SQL rows you may still replay.

Load the key list from configuration so rotation is a configuration change, not a code change.

## 5. Failures

Failures are dead-lettered with the received (still encrypted) bytes, reason in namespace `NymBroker.Core.Endpoint.DeadLetterReasons`:

| Reason | Cause |
|---|---|
| `PayloadUnprotectFailed` | Unknown key id (receiver missing a key), wrong key, tampered payload, payload moved into another envelope, other algorithm, or no protector configured on the receiver |
| `PayloadNotProtected` | Plaintext on a `RequireOnReceive` endpoint |

After fixing the key ring, replay them (see **nymbroker-dead-letters**).

## 6. What stays readable

Tell the user:

- The transactional **outbox table** holds the plaintext envelope (it's the app's own database); it is encrypted when the dispatcher sends.
- The `deadLetter` block (reason, exception message) is not encrypted — keep personal data out of exception messages.
- Envelope metadata (message type, ids, addresses) is visible. Don't put secrets in message type names or correlation ids.
- The dashboard shows only the Base64 ciphertext.
- Logging filters (`AddMessageLoggingFilter`) log after decryption — keep them off in production.

## 7. Custom protector

For a key service (Azure Key Vault, AWS KMS envelope encryption) implement `IPayloadProtector`: `Algorithm` (written to `protection.alg`; a receiver only decrypts a matching algorithm), `ProtectedPayload Protect(payload, associatedData)` and `byte[] Unprotect(ProtectedPayload, associatedData)`. Authenticate the associated data the broker passes in, so the payload stays bound to its envelope, and make the class thread-safe. Register it with `ProtectPayloads(sp => new MyProtector(…), o => …)`. Both methods are **synchronous** and run per message: fetch and cache data keys at startup (envelope encryption: unwrap a data key with KMS / Key Vault once, encrypt locally), never call the key service per message.

## 8. Finish

`dotnet build`. Verify with a SQLite or Memory test: post to a protected endpoint, read the stored bytes and check the `message` field is not plaintext and has a `protection` block; check the consumer still receives the message; check plaintext to a `RequireOnReceive` endpoint is dead-lettered with `PayloadNotProtected`. List for the user which endpoints are protected and where the keys must be deployed.
