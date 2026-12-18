using System.Net;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Resilience;

namespace NymBroker.Endpoint.Http;

/// <summary>
/// Send-only HTTP endpoint: each posted message becomes one request to <see cref="HttpSettings.Url"/>. A 2xx response
/// is success. Timeouts, network errors, 408, 429 and 5xx are retried (<see cref="HttpSettings.MaxRetryAttempts"/>,
/// exponential backoff, <c>Retry-After</c> honoured); after the last attempt, or for any other status, an
/// <see cref="HttpRequestException"/> with its <see cref="HttpRequestException.StatusCode"/> is thrown. A route or topic
/// destination that throws makes the broker return Retry, so the source transport redelivers the message and finally
/// dead-letters it — also for permanent failures such as 400, which are retried until the source's retry limit.
/// </summary>
public sealed class HttpEndPoint : IEndPoint
{
    /// <summary>Longest <c>Retry-After</c> the endpoint waits for; a longer one is capped.</summary>
    internal static readonly TimeSpan MaxRetryAfter = TimeSpan.FromSeconds(60);

    private readonly string _name;
    private readonly HttpSettings _settings;
    private readonly Func<HttpClient> _createClient;
    private readonly ILogger<HttpEndPoint> _logger;
    private readonly RetryPolicy? _retryPolicy;
    private readonly TimeProvider _timeProvider;

    /// <param name="client">
    /// The <see cref="HttpClient"/> to send with — normally the named client <c>AddHttpEndPoint</c> registers with
    /// <c>IHttpClientFactory</c>. Its <see cref="HttpClient.Timeout"/> limits each request. Turn off automatic redirects on its
    /// handler (<c>AllowAutoRedirect = false</c>): with them on, a POST redirected with 301 or 302 is re-sent as a GET without
    /// its body. The endpoint follows redirects itself when <see cref="HttpSettings.MaxRedirects"/> is above 0.
    /// </param>
    public HttpEndPoint(string name, HttpSettings settings, HttpClient client, ILogger<HttpEndPoint> logger)
        : this(name, settings, () => client, logger, TimeProvider.System)
    {
    }

    internal HttpEndPoint(string name, HttpSettings settings, Func<HttpClient> createClient, ILogger<HttpEndPoint> logger, TimeProvider timeProvider)
    {
        _settings = settings.Snapshot();
        _settings.Validate(name);
        _name = name;
        _createClient = createClient;
        _logger = logger;
        _timeProvider = timeProvider;

        if (_settings.MaxRetryAttempts > 0)
        {
            _retryPolicy = new RetryPolicy(new RetryOptions
            {
                MaxRetryAttempts = _settings.MaxRetryAttempts,
                Delay = _settings.RetryDelay,
                MaxDelay = TimeSpan.FromSeconds(30),
                BackoffType = RetryBackoffType.Exponential,
                UseJitter = true,
                TimeProvider = timeProvider,
                ShouldHandle = IsTransient,
                OnRetry = args =>
                {
                    // Status and reason only: no body, no header values (they may hold secrets).
                    _logger.LogWarning("HTTP endpoint '{Name}': attempt {Attempt} failed ({Error}); retrying in {Delay}",
                        _name, args.AttemptNumber + 1, args.Exception.Message, args.Delay);
                    return ValueTask.CompletedTask;
                }
            });
        }
    }

    /// <summary>Always <see cref="EndpointMode.WriteOnly"/>: the endpoint only sends. Receive webhooks in your web app and pass them to <c>PostRawAsync</c>.</summary>
    public EndpointMode Mode => EndpointMode.WriteOnly;

    public async Task PostAsync(byte[] message, CancellationToken ct = default)
    {
        if (_retryPolicy is null)
        {
            await SendOnceAsync(message, null, ct);
            return;
        }

        TimeSpan? retryAfter = null;
        await _retryPolicy.ExecuteAsync(async token =>
        {
            if (retryAfter is { } wait)
                await Task.Delay(wait, _timeProvider, token);   // on top of the backoff: the server asked for at least this
            retryAfter = null;
            await SendOnceAsync(message, r => retryAfter = r, token);
        }, ct);
    }

    /// <summary>
    /// Sends one attempt, following redirects as <see cref="HttpSettings.MaxRedirects"/> allows. Returns normally on 2xx;
    /// otherwise throws (and reports a <c>Retry-After</c> through <paramref name="onRetryAfter"/>).
    /// </summary>
    private async Task SendOnceAsync(byte[] message, Action<TimeSpan?>? onRetryAfter, CancellationToken ct)
    {
        using var final = await SendFollowingRedirectsAsync(
            url => HttpRequestFactory.Create(_settings, message, _timeProvider.GetUtcNow(), url), new Uri(_settings.Url), ct);
        var response = final.Response;
        if (response.IsSuccessStatusCode)
            return;

        onRetryAfter?.Invoke(RetryAfter(response, _timeProvider.GetUtcNow()));
        throw new HttpRequestException(
            $"HTTP endpoint '{_name}': {_settings.Method.ToUpperInvariant()} returned {(int)response.StatusCode} {response.ReasonPhrase}{final.RefusedRedirect}.",
            null, response.StatusCode);
    }

    /// <summary>The response that ended the redirects, and why a redirect was not followed (empty, or <c>"; …"</c>).</summary>
    private sealed record FinalResponse(HttpResponseMessage Response, string RefusedRedirect) : IDisposable
    {
        public void Dispose() => Response.Dispose();
    }

    /// <summary>
    /// Sends the request <paramref name="createRequest"/> builds for <paramref name="start"/>, and again for each redirect
    /// target: <c>HttpClient</c> itself would re-send a POST redirected with 301 or 302 as a GET without its body, so its
    /// handler does not follow redirects and the endpoint does.
    /// </summary>
    private async Task<FinalResponse> SendFollowingRedirectsAsync(Func<Uri, HttpRequestMessage> createRequest, Uri start, CancellationToken ct)
    {
        var client = _createClient();
        var url = start;
        for (var hop = 0; ; hop++)
        {
            HttpResponseMessage response;
            using (var request = createRequest(url))
                response = await SendHopAsync(client, request, ct);

            if (RedirectTarget(response, url, hop, out var refused) is not { } next)
                return new FinalResponse(response, refused);

            LogRedirect(response, url, next);
            response.Dispose();
            url = next;
        }
    }

    private async Task<HttpResponseMessage> SendHopAsync(HttpClient client, HttpRequestMessage request, CancellationToken ct)
    {
        try
        {
            return await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
        }
        catch (TaskCanceledException ex) when (!ct.IsCancellationRequested)
        {
            // HttpClient.Timeout surfaces as a cancellation; make it a retryable failure, not a shutdown.
            throw new TimeoutException($"HTTP endpoint '{_name}': no response within {client.Timeout}.", ex);
        }
    }

    /// <summary>
    /// Where to send next, or null when <paramref name="response"/> is the result: not a redirect to follow (303 included),
    /// or a redirect refused, with the reason in <paramref name="refused"/>.
    /// </summary>
    private Uri? RedirectTarget(HttpResponseMessage response, Uri current, int hop, out string refused)
    {
        refused = "";
        if (_settings.MaxRedirects == 0 || !IsFollowedRedirect(response.StatusCode) || response.Headers.Location is not { } location)
            return null;
        if (hop >= _settings.MaxRedirects)
        {
            refused = $"; redirect limit ({_settings.MaxRedirects}) reached";
            return null;
        }

        // OriginalString: on Unix a relative "/path" parses as an absolute file URI.
        var next = new Uri(current, location.OriginalString);
        if (next.Scheme == Uri.UriSchemeHttps || (next.Scheme == Uri.UriSchemeHttp && current.Scheme == Uri.UriSchemeHttp))
            return next;
        refused = $"; redirect from {current.Scheme} to {next.Scheme} refused";
        return null;
    }

    /// <summary>The redirects that keep the method: 303 See Other asks for a GET of another resource, so it is a failure.</summary>
    private static bool IsFollowedRedirect(HttpStatusCode status) => status is HttpStatusCode.MovedPermanently or HttpStatusCode.Found
        or HttpStatusCode.TemporaryRedirect or HttpStatusCode.PermanentRedirect;

    /// <summary>A permanent redirect is a Warning, because the configured URL should change; URLs without user info or query.</summary>
    private void LogRedirect(HttpResponseMessage response, Uri from, Uri to)
    {
        var permanent = response.StatusCode is HttpStatusCode.MovedPermanently or HttpStatusCode.PermanentRedirect;
        _logger.Log(permanent ? LogLevel.Warning : LogLevel.Debug,
            "HTTP endpoint '{Name}': {Status} {Reason} from {From} to {To}{Advice}", _name, (int)response.StatusCode, response.ReasonPhrase,
            HttpSettings.DisplayUrl(from.ToString()), HttpSettings.DisplayUrl(to.ToString()), permanent ? "; update the configured URL" : "");
    }

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken cancellationToken = default)
    {
        if (_settings.HealthCheckUrl is not { } url)
            return Task.FromResult(HealthCheckResult.Healthy());

        return HealthCheckResult.FromProbeAsync("HTTP", _name, _logger, async ct =>
        {
            using var final = await SendFollowingRedirectsAsync(target => new HttpRequestMessage(HttpMethod.Get, target), new Uri(url), ct);
            var response = final.Response;
            if (!response.IsSuccessStatusCode)
                throw new HttpRequestException(
                    $"Health check GET {HttpSettings.DisplayUrl(url)} returned {(int)response.StatusCode} {response.ReasonPhrase}{final.RefusedRedirect}.",
                    null, response.StatusCode);
        }, cancellationToken: cancellationToken);
    }

    /// <summary>Timeouts, network errors, 408 Request Timeout, 429 Too Many Requests and 5xx are worth another attempt.</summary>
    internal static bool IsTransient(Exception ex) => ex switch
    {
        TimeoutException => true,
        HttpRequestException { StatusCode: null } => true,   // connection refused, DNS, TLS, reset
        HttpRequestException { StatusCode: { } status } => status is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests || (int)status >= 500,
        _ => false
    };

    private static TimeSpan? RetryAfter(HttpResponseMessage response, DateTimeOffset now)
    {
        if (response.StatusCode is not (HttpStatusCode.TooManyRequests or HttpStatusCode.ServiceUnavailable))
            return null;
        var header = response.Headers.RetryAfter;
        var wait = header?.Delta ?? (header?.Date is { } date ? date - now : null);
        if (wait is not { } w || w <= TimeSpan.Zero) return null;
        return w > MaxRetryAfter ? MaxRetryAfter : w;
    }
}
