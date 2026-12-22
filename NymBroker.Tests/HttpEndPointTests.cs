using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Impl;
using NymBroker.Core.Message;
using NymBroker.Endpoint.Http;

namespace NymBroker.Tests;

/// <summary>
/// Tests for <see cref="HttpEndPoint"/> (#77). All run without a server: a stub <see cref="HttpMessageHandler"/> records
/// the requests and returns scripted responses. The webhook sample covers a real round trip over Kestrel.
/// </summary>
public sealed class HttpEndPointTests
{
    private const string Url = "https://hooks.example.com/orders";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static byte[] Envelope(Guid id, Guid correlation, string payloadJson = """{"orderId":"A-1","amount":12.5}""", string messageType = "orders.created")
        => Encoding.UTF8.GetBytes($$"""{"id":"{{id}}","correlationId":"{{correlation}}","messageType":"{{messageType}}","created":"2026-01-01T00:00:00Z","message":{{payloadJson}}}""");

    // =====================================================================
    // Settings
    // =====================================================================

    public static TheoryData<string, HttpSettings> InvalidSettings => new()
    {
        { "no url", new HttpSettings() },
        { "relative url", new HttpSettings { Url = "/hooks" } },
        { "ftp url", new HttpSettings { Url = "ftp://example.com/x" } },
        { "GET", new HttpSettings { Url = Url, Method = "GET" } },
        { "zero timeout", new HttpSettings { Url = Url, Timeout = TimeSpan.Zero } },
        { "negative retries", new HttpSettings { Url = Url, MaxRetryAttempts = -1 } },
        { "bad health url", new HttpSettings { Url = Url, HealthCheckUrl = "health" } },
        { "empty secret", new HttpSettings { Url = Url, SigningSecret = "" } },
        { "invalid header name", new HttpSettings { Url = Url, Headers = { ["X Api Key"] = "v" } } },
        { "negative redirects", new HttpSettings { Url = Url, MaxRedirects = -1 } },
    };

    [Theory]
    [MemberData(nameof(InvalidSettings))]
    public void Settings_Invalid_Throw(string _, HttpSettings settings)
    {
        var ex = Assert.Throws<InvalidOperationException>(() => settings.Validate("Hook"));
        Assert.Contains("'Hook'", ex.Message);
    }

    [Fact]
    public void AddHttpEndPoint_InvalidSettings_ThrowsAtRegistration()
        => Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddNymBroker().AddHttpEndPoint("Hook", new HttpSettings()));

    // =====================================================================
    // Request shape
    // =====================================================================

    [Fact]
    public async Task Envelope_IsPostedUnchanged_WithIdempotencyAndMetadataHeaders()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, Headers = { ["X-Api-Key"] = "secret-key" } });
        var id = Guid.NewGuid();
        var correlation = Guid.NewGuid();
        var envelope = Envelope(id, correlation);

        await ep.PostAsync(envelope, Ct);

        var request = Assert.Single(handler.Requests);
        Assert.Equal(HttpMethod.Post, request.Method);
        Assert.Equal(Url, request.Uri.ToString());
        Assert.Equal(envelope, request.Body);
        Assert.Equal("application/json", request.ContentType);
        Assert.Equal(id.ToString(), request.Headers["Idempotency-Key"]);
        Assert.Equal(id.ToString(), request.Headers["X-NymBroker-Message-Id"]);
        Assert.Equal("orders.created", request.Headers["X-NymBroker-Message-Type"]);
        Assert.Equal(correlation.ToString(), request.Headers["X-NymBroker-Correlation-Id"]);
        Assert.Equal("secret-key", request.Headers["X-Api-Key"]);
    }

    [Fact]
    public async Task PayloadFormat_SendsOnlyTheMessagePart()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, BodyFormat = HttpBodyFormat.Payload, Method = "put" });

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid(), """{"orderId":"A-1","lines":[1,2]}"""), Ct);

        var request = Assert.Single(handler.Requests);
        Assert.Equal(HttpMethod.Put, request.Method);
        Assert.Equal("""{"orderId":"A-1","lines":[1,2]}""", Encoding.UTF8.GetString(request.Body));
        Assert.True(request.Headers.ContainsKey("Idempotency-Key"));   // metadata still travels in headers
    }

    [Theory]
    [InlineData(HttpBodyFormat.Envelope)]
    [InlineData(HttpBodyFormat.Payload)]
    public async Task RawBytes_AreSentUnchanged_WithoutEnvelopeHeaders(HttpBodyFormat format)
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, BodyFormat = format });
        byte[] raw = [0x00, 0xFF, 0x10];

        await ep.PostAsync(raw, Ct);

        var request = Assert.Single(handler.Requests);
        Assert.Equal(raw, request.Body);
        Assert.Equal("application/octet-stream", request.ContentType);
        Assert.False(request.Headers.ContainsKey("Idempotency-Key"));
    }

    [Fact]
    public async Task Signature_IsHmacSha256_OverTimestampAndBody()
    {
        const string secret = "whsec_test";
        var now = new DateTimeOffset(2026, 10, 12, 12, 0, 0, TimeSpan.Zero);
        var (ep, handler) = Create(new HttpSettings { Url = Url, SigningSecret = secret }, new FixedTime(now));
        var envelope = Envelope(Guid.NewGuid(), Guid.NewGuid());

        await ep.PostAsync(envelope, Ct);

        var signature = Assert.Single(handler.Requests).Headers["X-NymBroker-Signature"];
        var t = now.ToUnixTimeSeconds();
        var expected = Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), Encoding.UTF8.GetBytes($"{t}.").Concat(envelope).ToArray()));
        Assert.Equal($"t={t},v1={expected}", signature);
    }

    [Fact]
    public async Task NoSigningSecret_NoSignatureHeader()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url });
        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);
        Assert.False(Assert.Single(handler.Requests).Headers.ContainsKey("X-NymBroker-Signature"));
    }

    [Fact]
    public async Task BrokerHeaders_ReplaceConfiguredHeadersOfTheSameName()
    {
        var (ep, handler) = Create(new HttpSettings
        {
            Url = Url,
            SigningSecret = "whsec_test",
            Headers = { ["Idempotency-Key"] = "configured", ["X-NymBroker-Message-Id"] = "configured", ["X-NymBroker-Signature"] = "forged" },
        });
        var id = Guid.NewGuid();

        await ep.PostAsync(Envelope(id, Guid.NewGuid()), Ct);

        var request = Assert.Single(handler.Requests);
        Assert.Equal(id.ToString(), request.Headers["Idempotency-Key"]);
        Assert.Equal(id.ToString(), request.Headers["X-NymBroker-Message-Id"]);
        Assert.StartsWith("t=", request.Headers["X-NymBroker-Signature"]);
    }

    [Fact]
    public async Task RawJson_IsSentAs_ApplicationJson_WithoutEnvelopeHeaders()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url });

        await ep.PostAsync("[1,2]"u8.ToArray(), Ct);

        var request = Assert.Single(handler.Requests);
        Assert.Equal("application/json", request.ContentType);
        Assert.False(request.Headers.ContainsKey("Idempotency-Key"));
    }

    // =====================================================================
    // Responses, retries, errors
    // =====================================================================

    [Fact]
    public async Task ServerError_IsRetried_ThenSucceeds()
    {
        var logger = new CapturingLogger<HttpEndPoint>();
        var (ep, handler) = Create(new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero, Headers = { ["X-Api-Key"] = "never-logged" } }, logger: logger,
            responses: [HttpStatusCode.ServiceUnavailable, HttpStatusCode.BadGateway, HttpStatusCode.Accepted]);

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal(3, handler.Requests.Count);
        Assert.Equal(2, logger.Entries.Count(e => e.Level == LogLevel.Warning && e.Message.Contains("retrying")));
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("never-logged"));
    }

    [Fact]
    public async Task TransientFailures_ExhaustTheRetries_ThenThrowWithTheStatus()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero, MaxRetryAttempts = 2 },
            responses: [HttpStatusCode.InternalServerError]);

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));

        Assert.Equal(HttpStatusCode.InternalServerError, ex.StatusCode);
        Assert.Equal(3, handler.Requests.Count);   // first attempt + 2 retries
    }

    [Theory]
    [InlineData(HttpStatusCode.BadRequest)]
    [InlineData(HttpStatusCode.Unauthorized)]
    [InlineData(HttpStatusCode.NotFound)]
    [InlineData(HttpStatusCode.UnprocessableEntity)]
    public async Task PermanentClientError_IsNotRetried_AndThrows(HttpStatusCode status)
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero }, responses: [status]);

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));

        Assert.Equal(status, ex.StatusCode);
        Assert.Single(handler.Requests);
    }

    [Theory]
    [InlineData(HttpStatusCode.RequestTimeout)]
    [InlineData(HttpStatusCode.TooManyRequests)]
    public async Task RequestTimeoutAndTooManyRequests_AreRetried(HttpStatusCode status)
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero }, responses: [status, HttpStatusCode.OK]);

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task RetryAfter_IsHonoured()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero },
            responses: [HttpStatusCode.TooManyRequests, HttpStatusCode.OK], retryAfter: TimeSpan.FromSeconds(1));

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal(2, handler.Requests.Count);
        Assert.True(handler.Requests[1].At - handler.Requests[0].At >= TimeSpan.FromMilliseconds(900),
            $"second attempt after {handler.Requests[1].At - handler.Requests[0].At}");
    }

    [Fact]
    public async Task NetworkError_IsRetried()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero }, throwFirst: new HttpRequestException("connection refused"));

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task Timeout_IsRetried_ThenThrowsTimeoutException()
    {
        var handler = new StubHandler { Hang = true };
        var client = new HttpClient(handler) { Timeout = TimeSpan.FromMilliseconds(100) };
        var ep = new HttpEndPoint("Hook", new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero, MaxRetryAttempts = 1 }, client,
            new CapturingLogger<HttpEndPoint>());

        await Assert.ThrowsAsync<TimeoutException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task CallerCancellation_IsNotRetried()
    {
        var handler = new StubHandler { Hang = true };
        var ep = new HttpEndPoint("Hook", new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero }, new HttpClient(handler),
            new CapturingLogger<HttpEndPoint>());
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), cts.Token));
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task ZeroRetries_SendsOnce()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, MaxRetryAttempts = 0 }, responses: [HttpStatusCode.ServiceUnavailable]);
        await Assert.ThrowsAsync<HttpRequestException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));
        Assert.Single(handler.Requests);
    }

    // =====================================================================
    // Health check
    // =====================================================================

    [Fact]
    public async Task HealthCheck_WithoutProbeUrl_IsHealthy_AndCallsNothing()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url });
        Assert.True((await ep.HealthCheckAsync(TestContext.Current.CancellationToken)).IsHealthy);
        Assert.Empty(handler.Requests);
    }

    [Theory]
    [InlineData(HttpStatusCode.OK, true)]
    [InlineData(HttpStatusCode.ServiceUnavailable, false)]
    public async Task HealthCheck_ProbesTheHealthUrl(HttpStatusCode status, bool healthy)
    {
        var logger = new CapturingLogger<HttpEndPoint>();
        var (ep, handler) = Create(new HttpSettings { Url = Url, HealthCheckUrl = "https://hooks.example.com/health" }, logger: logger, responses: [status]);

        var result = (await ep.HealthCheckAsync(TestContext.Current.CancellationToken));

        Assert.Equal(healthy, result.IsHealthy);
        Assert.Equal(HttpMethod.Get, Assert.Single(handler.Requests).Method);
        Assert.Equal("https://hooks.example.com/health", handler.Requests[0].Uri.ToString());
        if (!healthy) Assert.Contains(logger.Entries, e => e.Level == LogLevel.Error);
    }

    // =====================================================================
    // Registration and the broker
    // =====================================================================

    [Fact]
    public async Task AddHttpEndPoint_UsesANamedHttpClient_WithTheTimeout_AndCustomHandlers()
    {
        var handler = new StubHandler();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .AddHttpEndPoint("Hook", new HttpSettings { Url = Url, Timeout = TimeSpan.FromSeconds(7) },
                client => client.ConfigurePrimaryHttpMessageHandler(() => handler))
            .Build();
        await using var sp = services.BuildServiceProvider();

        var ep = Assert.IsType<HttpEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Hook"));
        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Single(handler.Requests);
        Assert.Equal(EndpointMode.WriteOnly, ep.Mode);
        Assert.Equal(TimeSpan.FromSeconds(7), sp.GetRequiredService<IHttpClientFactory>().CreateClient("NymBroker.Http.Hook").Timeout);
    }

    [Fact]
    public async Task WithHttp_RegistersConfiguredEndpoint_IncludingEnumAndHeaders()
    {
        const string json = """
            {
              "NymBroker": {
                "Endpoints": [
                  { "name": "Hook1", "type": "http",
                    "config": { "url": "https://hooks.example.com/x", "method": "PUT", "bodyFormat": "Payload",
                                "timeout": "00:00:05", "headers": { "X-Api-Key": "k" } } }
                ]
              }
            }
            """;
        var path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, json);
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddNymBroker().LoadConfiguration(path).WithHttp().Build();
            await using var sp = services.BuildServiceProvider();

            Assert.IsType<HttpEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Hook1"));
            Assert.Equal(TimeSpan.FromSeconds(5), sp.GetRequiredService<IHttpClientFactory>().CreateClient("NymBroker.Http.Hook1").Timeout);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task SettingsChangedAfterConstruction_AreNotUsed()
    {
        var settings = new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero };
        var (ep, handler) = Create(settings);
        settings.Url = "ftp://elsewhere.example/x";

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal(Url, Assert.Single(handler.Requests).Uri.ToString());
    }

    [Fact]
    public void InvalidUrl_MessageOmitsUserInfoAndQuery()
    {
        var settings = new HttpSettings { Url = Url, HealthCheckUrl = "ftp://user:pw@hooks.example.com/health?token=secret" };

        var ex = Assert.Throws<InvalidOperationException>(() => settings.Validate("Hook"));

        Assert.Contains("ftp://hooks.example.com/health", ex.Message);
        Assert.DoesNotContain("secret", ex.Message);
        Assert.DoesNotContain("pw", ex.Message);
    }

    // =====================================================================
    // Redirects (#180)
    // =====================================================================

    [Fact]
    public async Task Redirect_ByDefault_IsAFailure_AndTheTargetIsNotPostedAsAGet()
    {
        await using var server = await RedirectServer.StartAsync();
        await using var sp = RegisteredEndpoint(new HttpSettings { Url = server.Address + "/redirect", MaxRetryAttempts = 0 });
        var ep = sp.GetRequiredKeyedService<IEndPoint>("Hook");

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));

        Assert.Equal(HttpStatusCode.Found, ex.StatusCode);
        Assert.Empty(server.Received);
    }

    [Fact]
    public async Task Redirect_WithMaxRedirects_IsFollowed_AsAPostWithTheBody()
    {
        await using var server = await RedirectServer.StartAsync();
        await using var sp = RegisteredEndpoint(new HttpSettings { Url = server.Address + "/redirect", MaxRetryAttempts = 0, MaxRedirects = 1 });
        var ep = sp.GetRequiredKeyedService<IEndPoint>("Hook");
        var envelope = Envelope(Guid.NewGuid(), Guid.NewGuid());

        await ep.PostAsync(envelope, Ct);

        var (method, body) = Assert.Single(server.Received);
        Assert.Equal("POST", method);
        Assert.Equal(envelope, body);
    }

    [Theory]
    [InlineData(HttpStatusCode.MovedPermanently)]
    [InlineData(HttpStatusCode.Found)]
    [InlineData(HttpStatusCode.TemporaryRedirect)]
    [InlineData(HttpStatusCode.PermanentRedirect)]
    public async Task Redirect_IsSentAgain_WithTheSameMethodBodyAndHeaders_AndANewSignature(HttpStatusCode status)
    {
        const string secret = "whsec_test";
        var now = new DateTimeOffset(2026, 10, 12, 12, 0, 0, TimeSpan.Zero);
        var (ep, handler) = Create(new HttpSettings { Url = Url, Method = "PUT", SigningSecret = secret, MaxRedirects = 1 }, new FixedTime(now),
            responses: [status, HttpStatusCode.OK], locations: ["https://hooks.example.com/v2/orders", null]);
        var id = Guid.NewGuid();
        var envelope = Envelope(id, Guid.NewGuid());

        await ep.PostAsync(envelope, Ct);

        Assert.Equal(2, handler.Requests.Count);
        var redirected = handler.Requests[1];
        Assert.Equal(HttpMethod.Put, redirected.Method);
        Assert.Equal("https://hooks.example.com/v2/orders", redirected.Uri.ToString());
        Assert.Equal(envelope, redirected.Body);
        Assert.Equal(id.ToString(), redirected.Headers["Idempotency-Key"]);
        var t = now.ToUnixTimeSeconds();
        var mac = Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), Encoding.UTF8.GetBytes($"{t}.").Concat(envelope).ToArray()));
        Assert.Equal($"t={t},v1={mac}", redirected.Headers["X-NymBroker-Signature"]);
    }

    [Fact]
    public async Task Redirect_RelativeLocation_IsResolvedAgainstTheCurrentUrl()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, MaxRedirects = 1 },
            responses: [HttpStatusCode.TemporaryRedirect, HttpStatusCode.OK], locations: ["/v2/orders", null]);

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal("https://hooks.example.com/v2/orders", handler.Requests[1].Uri.ToString());
    }

    [Fact]
    public async Task Redirect_PastTheLimit_ThrowsWithTheStatus_AndIsNotRetried()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, MaxRedirects = 2, RetryDelay = TimeSpan.Zero },
            responses: [HttpStatusCode.Found], locations: ["/again"]);

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));

        Assert.Equal(HttpStatusCode.Found, ex.StatusCode);
        Assert.Contains("redirect limit (2) reached", ex.Message);
        Assert.Equal(3, handler.Requests.Count);   // Url + 2 redirects, no retry
    }

    [Fact]
    public async Task Redirect_FromHttpsToHttp_IsRefused()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, MaxRedirects = 3 },
            responses: [HttpStatusCode.PermanentRedirect, HttpStatusCode.OK], locations: ["http://hooks.example.com/orders", null]);

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));

        Assert.Equal(HttpStatusCode.PermanentRedirect, ex.StatusCode);
        Assert.Contains("from https to http refused", ex.Message);
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task Redirect_FromHttpToHttps_IsFollowed()
    {
        var (ep, handler) = Create(new HttpSettings { Url = "http://hooks.example.com/orders", MaxRedirects = 1 },
            responses: [HttpStatusCode.PermanentRedirect, HttpStatusCode.OK], locations: [Url, null]);

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal(Url, handler.Requests[1].Uri.ToString());
    }

    [Theory]
    [InlineData("https://other.example.com/orders", false)]
    [InlineData("https://hooks.example.com:8443/orders", false)]
    [InlineData("/v2/orders", true)]
    public async Task Redirect_ConfiguredHeaders_GoOnlyToTheOriginOfUrl(string location, bool sent)
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, MaxRedirects = 1, Headers = { ["X-Api-Key"] = "secret-key" } },
            responses: [HttpStatusCode.TemporaryRedirect, HttpStatusCode.OK], locations: [location, null]);

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        var redirected = handler.Requests[1];
        Assert.Equal(sent, redirected.Headers.ContainsKey("X-Api-Key"));
        Assert.True(redirected.Headers.ContainsKey("Idempotency-Key"));
    }

    [Fact]
    public async Task Redirect_SeeOther_IsNotFollowed()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, MaxRedirects = 3 },
            responses: [HttpStatusCode.SeeOther, HttpStatusCode.OK], locations: ["/result", null]);

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct));

        Assert.Equal(HttpStatusCode.SeeOther, ex.StatusCode);
        Assert.Single(handler.Requests);
    }

    [Theory]
    [InlineData(HttpStatusCode.PermanentRedirect, true)]
    [InlineData(HttpStatusCode.MovedPermanently, true)]
    [InlineData(HttpStatusCode.Found, false)]
    [InlineData(HttpStatusCode.TemporaryRedirect, false)]
    public async Task Redirect_Permanent_LogsAWarning_WithoutTheQuery(HttpStatusCode status, bool warning)
    {
        var logger = new CapturingLogger<HttpEndPoint>();
        var (ep, _) = Create(new HttpSettings { Url = Url, MaxRedirects = 1 }, logger: logger,
            responses: [status, HttpStatusCode.OK], locations: ["https://hooks.example.com/v2/orders?token=secret", null]);

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        var warnings = logger.Entries.Where(e => e.Level == LogLevel.Warning).ToList();
        Assert.Equal(warning ? 1 : 0, warnings.Count);
        if (warning) Assert.Contains("https://hooks.example.com/v2/orders; update the configured URL", warnings[0].Message);
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("secret"));
    }

    [Fact]
    public async Task Redirect_ThenTransientFailure_TheRetryStartsAgainAtUrl()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, MaxRedirects = 1, RetryDelay = TimeSpan.Zero },
            responses: [HttpStatusCode.Found, HttpStatusCode.ServiceUnavailable, HttpStatusCode.OK], locations: ["/v2/orders", null]);

        await ep.PostAsync(Envelope(Guid.NewGuid(), Guid.NewGuid()), Ct);

        Assert.Equal([Url, "https://hooks.example.com/v2/orders", Url], handler.Requests.Select(r => r.Uri.ToString()));
    }

    [Fact]
    public async Task Redirect_HealthCheck_FollowsTheRedirect()
    {
        var (ep, handler) = Create(new HttpSettings { Url = Url, HealthCheckUrl = "https://hooks.example.com/health", MaxRedirects = 1 },
            responses: [HttpStatusCode.Found, HttpStatusCode.OK], locations: ["/healthz", null]);

        var result = await ep.HealthCheckAsync(Ct);

        Assert.True(result.IsHealthy);
        Assert.Equal(["https://hooks.example.com/health", "https://hooks.example.com/healthz"], handler.Requests.Select(r => r.Uri.ToString()));
        Assert.All(handler.Requests, r => Assert.Equal(HttpMethod.Get, r.Method));
    }

    [Fact]
    public void MaxRedirects_IsReadFromConfiguration()
    {
        var settings = System.Text.Json.JsonSerializer.Deserialize("""{ "url": "https://x.example.com", "maxRedirects": 2 }""", HttpJsonContext.Default.HttpSettings);
        Assert.Equal(2, settings!.MaxRedirects);
    }

    /// <summary>The endpoint as <c>AddHttpEndPoint</c> registers it, with the real handler (which follows no redirects).</summary>
    private static ServiceProvider RegisteredEndpoint(HttpSettings settings)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker().AddHttpEndPoint("Hook", settings).Build();
        return services.BuildServiceProvider();
    }

    /// <summary>Kestrel on a free port: POST <c>/redirect</c> answers 302 to <c>/target</c>, which records each method and body.</summary>
    private sealed class RedirectServer : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly List<(string Method, byte[] Body)> _received = [];

        private RedirectServer(WebApplication app) => _app = app;

        public string Address => _app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();

        public IReadOnlyList<(string Method, byte[] Body)> Received
        {
            get { lock (_received) return [.. _received]; }
        }

        public static async Task<RedirectServer> StartAsync()
        {
            var builder = WebApplication.CreateSlimBuilder();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            builder.Logging.ClearProviders();
            var server = new RedirectServer(builder.Build());
            server._app.MapPost("/redirect", () => Results.Redirect("/target"));
            server._app.MapMethods("/target", ["GET", "POST"], async (HttpContext ctx) =>
            {
                using var body = new MemoryStream();
                await ctx.Request.Body.CopyToAsync(body);
                lock (server._received) server._received.Add((ctx.Request.Method, body.ToArray()));
                return Results.Ok();
            });
            await server._app.StartAsync(Ct);
            return server;
        }

        public ValueTask DisposeAsync() => _app.DisposeAsync();
    }

    [MessageName("tests.http.order")]
    public sealed class HttpOrder { public string OrderId { get; set; } = ""; }

    [Fact]
    public async Task ThroughBroker_ARouteToTheHttpEndpoint_DeliversTheEnvelope_AndAFailureIsDeadLettered()
    {
        var handler = new StubHandler { Responses = [HttpStatusCode.BadRequest, HttpStatusCode.OK] };
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .AddMemoryEndPoint("In")
            .AddMemoryEndPoint("Dlq", mode: EndpointMode.WriteOnly)
            .WithDeadLetterEndpoint("Dlq")
            .AddHttpEndPoint("Hook", new HttpSettings { Url = Url, RetryDelay = TimeSpan.Zero },
                client => client.ConfigurePrimaryHttpMessageHandler(() => handler))
            .Build();
        await using var sp = services.BuildServiceProvider();
        var broker = sp.GetRequiredService<NymBrokerImpl>();
        broker.AddRoute<HttpOrder>(r => r.To("Hook"));

        // A route destination that throws (here: 400) on a source that can't redeliver (Memory) is dead-lettered.
        var first = await broker.ProcessAsync(Envelope(Guid.NewGuid(), Guid.NewGuid(), """{"orderId":"R-1"}""", "tests.http.order"), "In", Ct);
        var second = await broker.ProcessAsync(Envelope(Guid.NewGuid(), Guid.NewGuid(), """{"orderId":"R-2"}""", "tests.http.order"), "In", Ct);

        Assert.IsType<ProcessResult.Completed>(first.Value);
        Assert.IsType<ProcessResult.Completed>(second.Value);
        Assert.Equal(2, handler.Requests.Count);
        var deadLetters = new List<string>();
        await foreach (var item in ((MemoryQueueEndPoint)sp.GetRequiredKeyedService<IEndPoint>("Dlq")).ReadAsync(Ct)) deadLetters.Add(item);
        Assert.Contains("R-1", Assert.Single(deadLetters));
        Assert.Contains(DeadLetterReasons.RouteDeliveryFailed, deadLetters[0]);
    }

    [Fact]
    public async Task BrokerHealth_WithFailingProbe_IsUnhealthy()
    {
        var handler = new StubHandler { Responses = [HttpStatusCode.ServiceUnavailable] };
        var report = await BrokerHealthTestHelper.CheckAsync(b => b
            .AddHttpEndPoint("Hook", new HttpSettings { Url = Url, HealthCheckUrl = "https://hooks.example.com/health" },
                client => client.ConfigurePrimaryHttpMessageHandler(() => handler)));

        Assert.Equal(BrokerHealthStatus.Unhealthy, report.Status);
        Assert.Contains("Hook", report.Message);
    }

    // =====================================================================
    // helpers
    // =====================================================================

    private static (HttpEndPoint Endpoint, StubHandler Handler) Create(HttpSettings settings, TimeProvider? time = null,
        CapturingLogger<HttpEndPoint>? logger = null, HttpStatusCode[]? responses = null, TimeSpan? retryAfter = null, Exception? throwFirst = null,
        string?[]? locations = null)
    {
        var handler = new StubHandler { Responses = responses ?? [HttpStatusCode.OK], RetryAfter = retryAfter, ThrowFirst = throwFirst, Locations = locations ?? [] };
        var client = new HttpClient(handler);
        var ep = new HttpEndPoint("Hook", settings, () => client, logger ?? new CapturingLogger<HttpEndPoint>(), time ?? TimeProvider.System);
        return (ep, handler);
    }

    private sealed record RecordedRequest(HttpMethod Method, Uri Uri, byte[] Body, string? ContentType, Dictionary<string, string> Headers, DateTime At);

    /// <summary>
    /// Records each request and answers with the next scripted status (the last one repeats) and, where
    /// <see cref="Locations"/> has one at the same index (the last one repeats), a <c>Location</c> header.
    /// </summary>
    private sealed class StubHandler : HttpMessageHandler
    {
        private int _calls;
        public List<RecordedRequest> Requests { get; } = [];
        public HttpStatusCode[] Responses { get; init; } = [HttpStatusCode.OK];
        public string?[] Locations { get; init; } = [];
        public TimeSpan? RetryAfter { get; init; }
        public Exception? ThrowFirst { get; init; }
        public bool Hang { get; init; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var body = request.Content is null ? [] : await request.Content.ReadAsByteArrayAsync(ct);
            var headers = request.Headers.Concat(request.Content?.Headers ?? Enumerable.Empty<KeyValuePair<string, IEnumerable<string>>>())
                .ToDictionary(h => h.Key, h => string.Join(",", h.Value), StringComparer.OrdinalIgnoreCase);
            lock (Requests)
                Requests.Add(new RecordedRequest(request.Method, request.RequestUri!, body, request.Content?.Headers.ContentType?.MediaType, headers, DateTime.UtcNow));

            var call = Interlocked.Increment(ref _calls) - 1;
            if (Hang) await Task.Delay(Timeout.Infinite, ct);
            if (call == 0 && ThrowFirst is not null) throw ThrowFirst;

            var response = new HttpResponseMessage(Responses[Math.Min(call, Responses.Length - 1)]);
            if (RetryAfter is { } wait) response.Headers.RetryAfter = new RetryConditionHeaderValue(wait);
            if (Locations.Length > 0 && Locations[Math.Min(call, Locations.Length - 1)] is { } location)
                response.Headers.Location = new Uri(location, UriKind.RelativeOrAbsolute);
            return response;
        }
    }

    private sealed class FixedTime(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
