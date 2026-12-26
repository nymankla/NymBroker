using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Message;
using NymBroker.Core.Splitter;

namespace NymBroker.Core.Impl;

/// <summary>How a posted message is split: at most <paramref name="ThresholdBytes"/> per written envelope (null = never split).</summary>
internal readonly record struct SplitRule(int? ThresholdBytes, bool Compress);

/// <summary>Splits a message that is too large for its endpoint into the envelopes of its parts.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class MessageSplitter(
    EndpointProtection protection,
    MessageTracing tracing,
    ISplitter splitter,
    ICompressor compressor,
    TimeProvider time,
    ILogger logger)
{
    /// <summary>
    /// The envelope(s) to write for one serialized message: the message itself, or — when it is larger than
    /// <paramref name="threshold"/> as written — its (optionally compressed) <see cref="SplitMessage"/> parts,
    /// in order, each at most that size. With payload protection they are returned protected, and the send path leaves
    /// them as they are, so the size that is checked is the size written (#187).
    /// </summary>
    public List<byte[]> Split(string name, byte[] message, int threshold, bool compress)
    {
        var whole = protection.ProtectFor(name, message);
        if (whole.Length <= threshold) return [whole];

        var (payload, compressionName) = compress ? TryCompress(message) : (message, null);
        var parts = SplitToFit(new PartTarget(name, compressionName, time.GetUtcNow().UtcDateTime), payload, splitThresholdBytes: threshold);

        logger.LogDebug(
            "Splitting message of {Size} bytes ({PayloadSize} bytes after compression) into {Count} part(s) for endpoint '{Endpoint}' (threshold={Threshold} bytes, compression={Compression})",
            message.Length, payload.Length, parts.Count, name, threshold, compressionName ?? "none");
        return parts;
    }

    /// <summary>Where the parts of one split message go, and what every part of it shares.</summary>
    private readonly record struct PartTarget(string Endpoint, string? Compression, DateTime Created);

    /// <summary>
    /// The written parts of the payload, each at most <paramref name="splitThresholdBytes"/> bytes: envelope, Base64, JSON escaping
    /// and payload protection included. The chunk size starts from the cost of an empty part and Base64's 4 bytes per 3,
    /// and shrinks by the overshoot while escaping or protection still makes a part too large.
    /// </summary>
    private List<byte[]> SplitToFit(PartTarget target, byte[] payload, int splitThresholdBytes)
    {
        // An empty part with the widest counters: what every part costs besides its body.
        var overhead = WirePart(target, new SplitMessage
        {
            CorrelationId = Guid.NewGuid(), CorrelationSequence = int.MaxValue, GroupSize = int.MaxValue, Body = "", Compression = target.Compression
        }).Length;

        for (var chunk = (splitThresholdBytes - overhead) / 4 * 3; chunk >= 3;)
        {
            var parts = SplitPayload(payload, chunk, target.Compression).Select(part => WirePart(target, part)).ToList();
            var largest = parts.Max(static part => part.Length);
            if (largest <= splitThresholdBytes) return parts;
            chunk = (int)((long)chunk * (splitThresholdBytes - overhead) / (largest - overhead)) / 3 * 3 - 3;
        }
        throw new ArgumentOutOfRangeException(nameof(splitThresholdBytes), splitThresholdBytes,
            $"A split threshold of {splitThresholdBytes} bytes is too small for endpoint '{target.Endpoint}': the envelope of one part takes {overhead} bytes, so the threshold must be at least {overhead + 4}.");
    }

    /// <summary>One part as it is written to the endpoint: its envelope, protected when the endpoint protects payloads.</summary>
    private byte[] WirePart(PartTarget target, SplitMessage part)
        => protection.ProtectFor(target.Endpoint, tracing.SerializeOutgoing(new MessageContext<SplitMessage>
        {
            Message = part,
            Address = EndpointAddress.Create(target.Endpoint),
            Created = target.Created
        }));

    /// <summary>The compressed bytes and the codec name, or the original bytes and null when compression doesn't make them smaller (e.g. already-compressed or binary data).</summary>
    private (byte[] Payload, string? CompressionName) TryCompress(byte[] message)
    {
        var compressed = compressor.Compress(message);
        return compressed.Length < message.Length ? (compressed, compressor.Name) : (message, null);
    }

    /// <summary>Splits the payload into <see cref="SplitMessage"/> parts of at most <paramref name="chunkBytes"/> raw bytes, each tagged with the compression used.</summary>
    private List<SplitMessage> SplitPayload(byte[] payload, int chunkBytes, string? compressionName)
    {
        var parts = splitter.Split(payload, new DefaultSplitCondition(chunkBytes)).ToList();
        if (parts.Count == 0)
        {
            // Compression alone brought the payload under the threshold, so the splitter saw nothing to do. It still
            // has to travel as a SplitMessage carrier (compressed bytes aren't valid JSON on their own): one part.
            parts.Add(new SplitMessage
            {
                CorrelationId = Guid.NewGuid(),
                CorrelationSequence = 0,
                GroupSize = 1,
                Body = Convert.ToBase64String(payload)
            });
        }

        if (compressionName != null)
            foreach (var part in parts) part.Compression = compressionName;
        return parts;
    }
}
