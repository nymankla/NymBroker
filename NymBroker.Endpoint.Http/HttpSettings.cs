using System.Text.Json.Serialization;

namespace NymBroker.Endpoint.Http;

/// <summary>What the HTTP request body contains.</summary>
[JsonConverter(typeof(JsonStringEnumConverter<HttpBodyFormat>))]
public enum HttpBodyFormat
{
    /// <summary>The NymBroker envelope as-is (<c>application/json</c>) — for another NymBroker instance or a receiver that wants the metadata.</summary>
    Envelope,

    /// <summary>Only the envelope's <c>message</c> part — for a third-party API that expects its own JSON.</summary>
    Payload
}

public sealed class HttpSettings
{
    /// <summary>Absolute <c>http</c> or <c>https</c> URL every message is sent to.</summary>
    public string Url { get; set; } = "";

    /// <summary>HTTP method: <c>POST</c> (default), <c>PUT</c> or <c>PATCH</c>.</summary>
    public string Method { get; set; } = "POST";

    /// <summary>Extra request headers, e.g. an API key. Values are never logged.</summary>
    public Dictionary<string, string> Headers { get; set; } = [];

    /// <summary>Timeout per request attempt (sets the named <c>HttpClient</c>'s timeout).</summary>
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(30);

    public HttpBodyFormat BodyFormat { get; set; } = HttpBodyFormat.Envelope;

    /// <summary>
    /// When set, each request carries <c>X-NymBroker-Signature: t=&lt;unix seconds&gt;,v1=&lt;hex HMAC-SHA256&gt;</c> over
    /// <c>"&lt;t&gt;." + body</c>, so the receiver can verify the sender and reject replays. Keep it in a secret store.
    /// </summary>
    public string? SigningSecret { get; set; }

    /// <summary>Retries after a transient failure (timeout, network error, 408, 429, 5xx). 0 disables retries.</summary>
    public int MaxRetryAttempts { get; set; } = 3;

    /// <summary>First retry delay; doubles per attempt (with jitter), at most 30 seconds. A 429/503 <c>Retry-After</c> header is honoured up to 60 seconds.</summary>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// URL probed with GET by the health check (any 2xx is healthy). Unset: the endpoint reports healthy without a probe
    /// — the target URL itself is never called just to check health.
    /// </summary>
    public string? HealthCheckUrl { get; set; }

    /// <summary>
    /// Redirects followed per attempt (301, 302, 307 and 308), each sent again with the same method, body and headers.
    /// 0 (default): redirects are not followed and a 3xx response is a failure. A redirect from <c>https</c> to <c>http</c>
    /// is never followed, and <see cref="Headers"/> are sent only to the scheme, host and port of <see cref="Url"/>.
    /// </summary>
    public int MaxRedirects { get; set; }

    internal static readonly string[] AllowedMethods = ["POST", "PUT", "PATCH"];

    /// <summary>Throws <see cref="InvalidOperationException"/> describing the first invalid setting.</summary>
    internal void Validate(string endpointName)
    {
        if ((RequestProblem() ?? LimitProblem()) is { } problem)
            throw new InvalidOperationException($"HTTP endpoint '{endpointName}': {problem}");
    }

    /// <summary>What is wrong with the URLs, method, secret or header names, or null.</summary>
    private string? RequestProblem()
    {
        if (!IsHttpUrl(Url))
            return $"Url '{DisplayUrl(Url)}' must be an absolute http or https URL.";
        if (!AllowedMethods.Contains(Method.ToUpperInvariant()))
            return $"Method '{Method}' is not supported; use POST, PUT or PATCH.";
        if (HealthCheckUrl is not null && !IsHttpUrl(HealthCheckUrl))
            return $"HealthCheckUrl '{DisplayUrl(HealthCheckUrl)}' must be an absolute http or https URL.";
        if (SigningSecret is { Length: 0 })
            return "SigningSecret cannot be empty; leave it unset to disable signing.";
        return InvalidHeaderName() is { } invalid ? $"Header name '{invalid}' is not valid." : null;
    }

    /// <summary>What is wrong with the timeout, retry or redirect limits, or null.</summary>
    private string? LimitProblem()
    {
        if (Timeout <= TimeSpan.Zero)
            return "Timeout must be positive.";
        if (MaxRetryAttempts < 0)
            return "MaxRetryAttempts cannot be negative.";
        if (RetryDelay < TimeSpan.Zero)
            return "RetryDelay cannot be negative.";
        return MaxRedirects < 0 ? "MaxRedirects cannot be negative." : null;
    }

    private string? InvalidHeaderName()
    {
        foreach (var (name, value) in Headers)
        {
            using var content = new ByteArrayContent(Array.Empty<byte>());
            using var probe = new HttpRequestMessage { Content = content };
            if (!probe.Headers.TryAddWithoutValidation(name, value) && !content.Headers.TryAddWithoutValidation(name, value))
                return name;
        }
        return null;
    }

    /// <summary>A copy, so later changes to this object are not seen by an endpoint built from it.</summary>
    internal HttpSettings Snapshot() => new()
    {
        Url = Url,
        Method = Method,
        Headers = new Dictionary<string, string>(Headers),
        Timeout = Timeout,
        BodyFormat = BodyFormat,
        SigningSecret = SigningSecret,
        MaxRetryAttempts = MaxRetryAttempts,
        RetryDelay = RetryDelay,
        HealthCheckUrl = HealthCheckUrl,
        MaxRedirects = MaxRedirects,
    };

    /// <summary>The URL without user info, query or fragment, for messages: those can carry credentials or tokens.</summary>
    internal static string DisplayUrl(string? url)
        // .NET's ftp parser keeps '?' in the path, so the query is cut before parsing.
        => Uri.TryCreate(url?.Split('?', '#')[0], UriKind.Absolute, out var uri)
            ? $"{uri.Scheme}://{uri.Host}{(uri.IsDefaultPort ? "" : $":{uri.Port}")}{uri.AbsolutePath}"
            : "<not an absolute URL>";

    private static bool IsHttpUrl(string? url)
        => Uri.TryCreate(url, UriKind.Absolute, out var uri) && (uri.Scheme == Uri.UriSchemeHttp || uri.Scheme == Uri.UriSchemeHttps);
}
