---
name: nymbroker-webhooks
description: Send and receive webhooks / HTTP calls with NymBroker. Sending — the send-only HTTP endpoint (package NymBroker.Endpoint.Http, AddHttpEndPoint): URL, method, headers, HMAC signing, Envelope vs Payload body, retries, Idempotency-Key, auth handlers, and making delivery reliable with a durable queue or the transactional outbox. Receiving — an ASP.NET Core endpoint that authenticates the request (signature with replay protection or API key), stores the body in a durable queue with PostRawAsync and answers 202, with duplicate detection and input transformers for another system's JSON. Use when the user wants to call a partner's REST API or webhook for each message, notify an external system, expose a webhook receiver, verify X-NymBroker-Signature, or integrate a SaaS (payment, shop, CRM) webhook.
---

# Webhooks and HTTP with NymBroker

The HTTP endpoint only **sends**: each message posted or routed to it becomes one request. Receiving belongs in the app's own ASP.NET Core endpoint, which hands the body to a durable queue.

Docs: https://github.com/nymankla/NymBroker/blob/master/docs/endpoints-and-configuration.md#http-notes · https://github.com/nymankla/NymBroker/blob/master/docs/security.md#http · sample (both directions, self-checking): https://github.com/nymankla/NymBroker/tree/master/samples/NymBroker.WebhookSample

## 1. Find out what is needed

- **Direction**: sending (section 2), receiving (section 3), or both.
- **Who is on the other side**: another NymBroker app (send the whole envelope, sign it) or a third-party API with its own JSON (send only the payload, or use an output transformer).
- **Authentication**: HMAC signature (`SigningSecret`), API key header, or OAuth tokens (a `DelegatingHandler`).
- **Must the call survive outages / happen with a database write?** Then put a durable queue or the outbox in front (section 2.2).

## 2. Sending

### 2.1 Register the endpoint

```csharp
// dotnet add package NymBroker.Endpoint.Http
using NymBroker.Endpoint.Http;

builder.Services.AddNymBroker()
    .AddHttpEndPoint("PartnerHook", new HttpSettings
    {
        Url              = "https://partner.example.com/hooks/orders",   // https in production; the certificate is always verified
        Method           = "POST",                                        // or PUT / PATCH
        BodyFormat       = HttpBodyFormat.Envelope,                       // Payload = only the message JSON, for third-party APIs
        SigningSecret    = builder.Configuration["Partner:SigningSecret"], // adds X-NymBroker-Signature
        Headers          = { ["X-Api-Key"] = builder.Configuration["Partner:ApiKey"]! },   // never logged
        Timeout          = TimeSpan.FromSeconds(30),                      // per attempt
        MaxRetryAttempts = 3,                                             // timeouts, network errors, 408, 429, 5xx
        RetryDelay       = TimeSpan.FromSeconds(1),                       // exponential with jitter; Retry-After honoured (≤ 60 s)
        HealthCheckUrl   = null,                                          // set to a GET URL to probe it in health checks
        MaxRedirects     = 0                                              // > 0: follow 301/302/307/308 with the same method and body
    }, client => client.AddHttpMessageHandler<PartnerAuthHandler>())     // optional: OAuth tokens, proxy
    .Build();
```

Or from configuration: type `"Http"` and `.WithHttp()`. Keep secrets out of `appsettings.json`.

Every request carries `Idempotency-Key` (= message id), `X-NymBroker-Message-Id`, `-Message-Type` and `-Correlation-Id`, so the receiver can drop repeats. A 2xx is success; other statuses throw `HttpRequestException` (400/401 at once, transient ones after the retries). A 3xx is a failure unless `MaxRedirects` > 0; never `https` → `http`, and `Headers` go only to the host of `Url`.

For a partner schema that differs from the message type, add an output transformer (**nymbroker-input-transformer** covers `IOutputTransformer`). For a rate-limited API add `LimitSendsTo("PartnerHook", …)` (**nymbroker-resilience**).

### 2.2 Make it reliable

`broker.PostAsync("PartnerHook", msg)` from a web request ties the request to the remote server: if it is down, the call throws and the message is gone. Instead:

- **Durable queue + route** — the queue retries a failed call and eventually dead-letters it:

  ```csharp
  .AddSqlServerEndPoint("PartnerQueue", queueSettings)        // any durable transport
  .AddHttpEndPoint("PartnerHook", httpSettings)
  .AddRoute<OrderCreated>(r => r.To("PartnerHook").WhenFrom("PartnerQueue"))
  // …
  await broker.PostAsync("PartnerQueue", order, ct);          // durable at once
  ```

  A source with redelivery retries even a permanent 400 until its retry limit; set the queue's `MaxRetryCount` accordingly.

- **Transactional outbox** — when the call must happen together with a database write: `outbox.PostAsync("PartnerHook", order, tx.GetDbTransaction(), ct)` (**nymbroker-outbox**).

## 3. Receiving

Never run the consumer inside the request. Authenticate, store durably, answer `202`:

```csharp
builder.Services.AddNymBroker()
    .AddSqlServerEndPoint("WebhookInbox", inboxSettings)          // durable queue the consumer reads
    .AddSqlServerIdempotency(idempotencySettings)                  // senders retry: drop repeats by message id
    .AddConsumer<OrderReceivedConsumer>()
    .Build();

app.MapPost("/hooks/orders", async (HttpRequest request, INymBroker broker, CancellationToken ct) =>
{
    var body = await ReadBodyAsync(request, maxBytes: 1024 * 1024, ct);           // bounded; null if too large
    if (body is null) return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
    if (!WebhookSignature.IsValid(request.Headers["X-NymBroker-Signature"], body, secret, DateTimeOffset.UtcNow))
        return Results.Unauthorized();                                              // before storing anything

    await broker.PostRawAsync("WebhookInbox", body, ct);
    return Results.Accepted();
});
```

**Signature format** (from `SigningSecret`): `X-NymBroker-Signature: t=<unix seconds>,v1=<lowercase hex HMAC-SHA256(secret, "<t>." + body)>`. The verifier must:

- recompute over the **raw body bytes** (not re-serialized JSON),
- compare with `CryptographicOperations.FixedTimeEquals`,
- reject timestamps more than ~5 minutes from now (replay protection).

Copy `WebhookSignature` and `ReadBodyAsync` from the sample's `Program.cs` rather than writing them from scratch. For an API key, compare it with `FixedTimeEquals` too.

**Another system's JSON** (Stripe, Shopify, a CRM): post it to an endpoint with an `IInputTransformer` that maps it to your message type (**nymbroker-input-transformer**). Derive the message id deterministically from the sender's event id (e.g. the first 16 bytes of SHA-256 of `"shop:" + orderNo`) so the sender's own retries are dropped as duplicates.

Also: limit the body size, don't log bodies or auth headers, require HTTPS, and answer quickly (store, then `202`). A webhook route is usually anonymous to the app's normal auth, so the signature or API key check is its only protection — never skip it in a non-production environment that is reachable from outside.

## 4. Finish

`dotnet build`. Test sending against a local receiver or a stub `HttpMessageHandler`; test receiving with `WebApplicationFactory`: a valid signature → 202 and the consumer runs; unsigned, wrong secret and an old timestamp → 401 and nothing consumed; the same envelope twice → consumed once. Tell the user where failed deliveries end up (the queue's dead letters, or failed outbox rows).
