using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace NymBroker.Endpoint.Http;

/// <summary>Builds the HTTP request for one message. Pure (apart from the clock passed in), so it is unit-tested directly.</summary>
internal static class HttpRequestFactory
{
    internal const string MessageIdHeader = "X-NymBroker-Message-Id";
    internal const string MessageTypeHeader = "X-NymBroker-Message-Type";
    internal const string CorrelationIdHeader = "X-NymBroker-Correlation-Id";
    internal const string IdempotencyKeyHeader = "Idempotency-Key";
    internal const string SignatureHeader = "X-NymBroker-Signature";

    /// <summary>
    /// What the request needs from the message bytes. The envelope fields and <c>Payload</c> are null when the bytes are not a
    /// NymBroker envelope; <c>IsJson</c> is whether the bytes are valid JSON at all.
    /// </summary>
    internal sealed record EnvelopeInfo(string? Id, string? MessageType, string? CorrelationId, byte[]? Payload, bool IsJson);

    /// <summary>
    /// Reads <c>id</c>, <c>messageType</c>, <c>correlationId</c> and the raw <c>message</c> of an envelope, parsing the bytes once.
    /// Bytes that are not a JSON object with a <c>message</c> property (e.g. raw input posted with <c>PostRawAsync</c>) give no envelope fields.
    /// </summary>
    internal static EnvelopeInfo ReadEnvelope(byte[] bytes)
    {
        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(bytes);
        }
        catch (JsonException)
        {
            return NotJson;
        }
        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object || !root.TryGetProperty("message", out var message))
                return NotAnEnvelope;
            return new EnvelopeInfo(
                StringOrNull(root, "id"),
                StringOrNull(root, "messageType"),
                StringOrNull(root, "correlationId"),
                Encoding.UTF8.GetBytes(message.GetRawText()),
                IsJson: true);
        }
    }

    private static readonly EnvelopeInfo NotJson = new(null, null, null, null, IsJson: false);
    private static readonly EnvelopeInfo NotAnEnvelope = new(null, null, null, null, IsJson: true);

    private static string? StringOrNull(JsonElement root, string name)
        => root.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String && value.GetString() is { Length: > 0 } s ? s : null;

    /// <summary>
    /// The request for one message, sent to <paramref name="url"/>: <see cref="HttpSettings.Url"/>, or the target of a
    /// redirect. The configured headers go only to the scheme, host and port of <see cref="HttpSettings.Url"/>, since
    /// they can hold an API key; the broker's own headers and the signature go everywhere.
    /// </summary>
    internal static HttpRequestMessage Create(HttpSettings settings, byte[] message, DateTimeOffset now, Uri url)
    {
        var envelope = ReadEnvelope(message);
        var body = settings.BodyFormat == HttpBodyFormat.Payload && envelope.Payload is { } payload ? payload : message;

        var request = new HttpRequestMessage(new HttpMethod(settings.Method.ToUpperInvariant()), url)
        {
            Content = new ByteArrayContent(body)
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue(envelope.IsJson ? "application/json" : "application/octet-stream");

        if (IsSameOrigin(url, new Uri(settings.Url)))
            AddConfiguredHeaders(request, settings.Headers);
        AddEnvelopeHeaders(request, envelope);

        if (settings.SigningSecret is { } secret)
            SetHeader(request, SignatureHeader, Sign(secret, now.ToUnixTimeSeconds(), body));

        return request;
    }

    /// <summary>Same scheme, host and port.</summary>
    internal static bool IsSameOrigin(Uri a, Uri b)
        => Uri.Compare(a, b, UriComponents.SchemeAndServer, UriFormat.SafeUnescaped, StringComparison.OrdinalIgnoreCase) == 0;

    private static void AddConfiguredHeaders(HttpRequestMessage request, IEnumerable<KeyValuePair<string, string>> headers)
    {
        foreach (var (name, value) in headers)
        {
            if (!request.Headers.TryAddWithoutValidation(name, value))
                request.Content!.Headers.TryAddWithoutValidation(name, value);   // e.g. a custom Content-* header
        }
    }

    /// <summary>The envelope's id (also as <c>Idempotency-Key</c>), type and correlation id, where present.</summary>
    private static void AddEnvelopeHeaders(HttpRequestMessage request, EnvelopeInfo envelope)
    {
        if (envelope.Id is { } id)
        {
            SetHeader(request, MessageIdHeader, id);
            SetHeader(request, IdempotencyKeyHeader, id);
        }
        if (envelope.MessageType is { } type)
            SetHeader(request, MessageTypeHeader, type);
        if (envelope.CorrelationId is { } correlation)
            SetHeader(request, CorrelationIdHeader, correlation);
    }

    /// <summary>Sets a header the broker owns, replacing a configured header of the same name instead of sending both.</summary>
    private static void SetHeader(HttpRequestMessage request, string name, string value)
    {
        request.Headers.Remove(name);
        request.Headers.TryAddWithoutValidation(name, value);
    }

    /// <summary><c>t=&lt;timestamp&gt;,v1=&lt;lowercase hex HMAC-SHA256(secret, "&lt;timestamp&gt;." + body)&gt;</c>.</summary>
    internal static string Sign(string secret, long timestamp, byte[] body)
    {
        var prefix = Encoding.UTF8.GetBytes($"{timestamp}.");
        var signed = new byte[prefix.Length + body.Length];
        prefix.CopyTo(signed, 0);
        body.CopyTo(signed, prefix.Length);
        var mac = HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), signed);
        return $"t={timestamp},v1={Convert.ToHexStringLower(mac)}";
    }
}
