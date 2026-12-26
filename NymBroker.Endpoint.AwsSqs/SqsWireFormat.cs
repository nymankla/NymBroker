using System.Security.Cryptography;
using System.Buffers;
using System.Text;
using System.Text.Json;
using System.Text.Unicode;
using Amazon.SQS.Model;

namespace NymBroker.Endpoint.AwsSqs;

/// <summary>
/// Bytes ↔ SQS message body. An SQS body is a string limited to XML-safe characters. NymBroker envelopes (UTF-8 JSON)
/// are sent as text, unchanged; anything else is Base64 with the <see cref="EncodingAttribute"/> message attribute, so
/// every byte[] round-trips.
/// </summary>
internal static class SqsWireFormat
{
    internal const string EncodingAttribute = "nymbroker-encoding";
    internal const string Base64 = "base64";

    /// <summary>Conservative per-request limit for SendMessageBatch, valid on every SQS-compatible server.</summary>
    internal const int MaxBatchBytes = 256 * 1024;
    internal const int MaxBatchEntries = 10;

    internal const string DefaultMessageGroupId = "nymbroker";

    internal static (string Body, bool IsBase64) Encode(byte[] bytes)
    {
        if (Utf8.IsValid(bytes) && IsAllowedInSqs(bytes))
        {
            return (Encoding.UTF8.GetString(bytes), false);
        }
        return (Convert.ToBase64String(bytes), true);
    }

    internal static byte[] Decode(Message message)
        => message.MessageAttributes is { } attributes
           && attributes.TryGetValue(EncodingAttribute, out var encoding)
           && encoding.StringValue == Base64
            ? Convert.FromBase64String(message.Body)
            : Encoding.UTF8.GetBytes(message.Body);

    /// <summary>SQS accepts #x9 | #xA | #xD | #x20–#xD7FF | #xE000–#xFFFD | #x10000–#x10FFFF.</summary>
    internal static bool IsAllowedInSqs(ReadOnlySpan<byte> utf8)
    {
        while (!utf8.IsEmpty)
        {
            var status = Rune.DecodeFromUtf8(utf8, out var rune, out var consumed);
            if (status != OperationStatus.Done)
                return false;

            if (!IsAllowedInSqs(rune))
                return false;

            utf8 = utf8[consumed..];
        }

        return true;
    }

    private static bool IsAllowedInSqs(Rune rune)
    {
        var value = rune.Value;
        return value is 0x9 or 0xA or 0xD
               || (value >= 0x20 && value <= 0xD7FF)
               || (value >= 0xE000 && value <= 0xFFFD)
               || (value >= 0x10000 && value <= 0x10FFFF);
    }

    internal static Dictionary<string, MessageAttributeValue>? Attributes(bool isBase64)
        => isBase64
            ? new() { [EncodingAttribute] = new MessageAttributeValue { DataType = "String", StringValue = Base64 } }
            : null;

    /// <summary>
    /// FIFO group and deduplication ids: the group from the setting or the envelope's <c>correlationId</c>, the
    /// deduplication id from the envelope's <c>id</c>. Bytes that are not an envelope use a SHA-256 of the body.
    /// </summary>
    internal static (string GroupId, string DeduplicationId) FifoIds(byte[] bytes, string? configuredGroupId)
    {
        var (id, correlationId) = ReadIds(bytes);
        return (configuredGroupId ?? NonEmpty(correlationId) ?? DefaultMessageGroupId,
                NonEmpty(id) ?? Convert.ToHexString(SHA256.HashData(bytes)));
    }

    /// <summary>The envelope's top-level <c>id</c> and <c>correlationId</c>; null for what isn't there, or isn't JSON.</summary>
    private static (string? Id, string? CorrelationId) ReadIds(byte[] bytes)
    {
        string? id = null, correlationId = null;
        try
        {
            var reader = new Utf8JsonReader(bytes);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject) return (null, null);

            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
                ReadIdProperty(ref reader, ref id, ref correlationId);
        }
        catch (JsonException)
        {
            // Not JSON: the caller falls back to the hash and the default group.
        }
        return (id, correlationId);
    }

    /// <summary>Reads one property's value, keeping it if it is the string <c>id</c> or <c>correlationId</c>.</summary>
    private static void ReadIdProperty(ref Utf8JsonReader reader, ref string? id, ref string? correlationId)
    {
        var isId = reader.ValueTextEquals("id"u8);
        var isCorrelation = !isId && reader.ValueTextEquals("correlationId"u8);
        reader.Read();
        if (!(isId || isCorrelation) || reader.TokenType != JsonTokenType.String)
        {
            reader.Skip();
            return;
        }

        if (isId) id = reader.GetString();
        else correlationId = reader.GetString();
    }

    private static string? NonEmpty(string? value)
        => string.IsNullOrEmpty(value) || value == Guid.Empty.ToString() ? null : value;

    /// <summary>Splits messages into SendMessageBatch requests of at most 10 entries and <see cref="MaxBatchBytes"/>, in order.</summary>
    internal static IEnumerable<List<(byte[] Original, string Body, bool IsBase64)>> Chunk(IReadOnlyList<byte[]> messages)
    {
        var chunk = new List<(byte[], string, bool)>(MaxBatchEntries);
        var size = 0;
        foreach (var message in messages)
        {
            var (body, isBase64) = Encode(message);
            var bytes = Encoding.UTF8.GetByteCount(body);
            if (chunk.Count == MaxBatchEntries || (chunk.Count > 0 && size + bytes > MaxBatchBytes))
            {
                yield return chunk;
                chunk = new List<(byte[], string, bool)>(MaxBatchEntries);
                size = 0;
            }
            chunk.Add((message, body, isBase64));
            size += bytes;
        }
        if (chunk.Count > 0) yield return chunk;
    }
}
