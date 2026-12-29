---
paths:
  - "NymBroker.Core/Protection/**"
  - "NymBroker.Core/Impl/EndpointProtection.cs"
  - "NymBroker.Core/Factory/NymBrokerBuilder.Protection.cs"
  - "NymBroker.Core/Factory/BuildValidator.cs"
---

## Payload protection (`Protection/`, `EndpointProtection`, #135)

`ProtectPayloads(protector | factory, o => o.ForEndpoints(…).RequireOnReceive(…))` registers one `IPayloadProtector` singleton. `Build()` validates (`BuildValidator`): the names must be registered endpoints, a protected endpoint can't have an output transformer, and a required one can't have an input transformer. The blueprint replays it as `SetPayloadProtection`.

- **Send.** `SendAsync` / `SendBatchAsync` / `SendDeferredAsync` go through `ToEndpointFormat`, which calls either the output transformer or `EndpointProtection.ProtectFor`. `PayloadEnvelope.Protect`:
  - re-writes the envelope through `JsonDocument`, keeping the other properties in order;
  - writes a `protection` {alg, kid} block in place of `message`, then `message` as Base64;
  - returns an envelope that already has `protection` unchanged (wire-tap and dead-letter copies of received bytes);
  - throws `InvalidOperationException` for non-envelope bytes.
- **Associated data** = id + correlationId (16 bytes each, `Guid.TryWriteBytes`) + UTF-8 messageType.
- **Receive.** `Decode` → `EndpointProtection.UnprotectReceived`. A `RawMessageContext` with the internal `Protection` set (deserialized from the DTO) is decrypted in place and `Protection` is cleared. Plaintext on a required endpoint throws. Both cases raise the internal `PayloadProtectionException(reason)`, which `DeadLetterUndecodableAsync` maps to its reason. A reassembled split message is decoded with `reassembled: true`, so the requirement is not checked again; its parts were.
- **Order.** Compress and split come first, on plaintext, and each part envelope is protected after that.
- **Plaintext elsewhere.** The outbox stores plaintext and is protected at dispatch. The output transformer's `Transform` sees no decrypted payload, which never happens because the combination is rejected.
- **`AesGcmPayloadProtector`.** Data = 12-byte nonce | ciphertext | 16-byte tag. A new `AesGcm` per call, because instances are not documented as thread-safe.
