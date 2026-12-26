using System.Buffers.Text;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Message;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;

namespace NymBroker.Core.Impl;

/// <summary>Receiving a split message: its parts, and the whole once they have all arrived.</summary>
/// <param name="logger">The broker's logger: the log category stays the broker's, because applications filter on it.</param>
internal sealed class SplitMessageReceiver(
    MessageDecoder decoder,
    IAggregator aggregator,
    ICompressor compressor,
    EndpointRegistry endpoints,
    EndpointProtection protection,
    ILogger logger)
{
    /// <summary>Default for <see cref="MaxBytes"/>: 64 MiB.</summary>
    public const int DefaultMaxBytes = 64 * 1024 * 1024;

    /// <summary>The largest split message, after reassembly and decompression, that is processed (configuration time).</summary>
    public int MaxBytes { get; set; } = DefaultMaxBytes;

    /// <summary><see cref="MessageDecoder.TryReadPayload"/> for a split message's part, whose body must also be Base64.</summary>
    public bool TryReadPart(RawMessageContext context, [NotNullWhen(true)] out SplitMessage? part, out DeadLetterCause unreadable)
    {
        part = decoder.TryReadPayload(context, typeof(SplitMessage), out var payload, out unreadable) ? (SplitMessage)payload : null;
        if (part is null) return false;
        if (part.Body is not null && Base64.IsValid(part.Body)) return true;

        unreadable = new DeadLetterCause(DeadLetterReasons.PayloadDeserializationFailed,
            $"The body of part {part.CorrelationSequence} of split message {part.CorrelationId} is not valid Base64", null);
        return false;
    }

    /// <summary>Adds a part; returns the reassembled bytes when it completes its message, otherwise null.</summary>
    public Task<byte[]?> AddAsync(SplitMessage part, IMessageContext context, CancellationToken ct) => aggregator.AddAsync(part, context, ct);

    /// <summary>Keeps the reassembled message for the redelivery of its last part.</summary>
    public void KeepForRetry(Guid correlationId, byte[] reassembled) => aggregator.KeepForRetry(correlationId, reassembled);

    /// <summary>
    /// Whether the source writes <c>WholeMessage</c> over the failed part, so that a replay finds the whole message. A queue
    /// table does; RabbitMQ and Service Bus dead-letter the received bytes and can't change them.
    /// </summary>
    public bool SourceKeepsWhole(ProcessingRun run)
        => run is { NativeDeadLetter: true, Source: { } source } && endpoints.TryGetValue(source, out var endpoint) && endpoint is IQueueReplayer;

    /// <summary>
    /// The failure with the whole message: the received bytes are only its last part, and the other parts are already
    /// settled, so a dead letter of the part alone could never be replayed (#254).
    /// </summary>
    public ProcessResult WithWholeMessage(ProcessResult result, byte[] whole, ProcessingRun run) => result switch
    {
        ProcessResult.Completed => result,
        ProcessResult.Retry retry => retry with { WholeMessage = ToStore(whole, run) },
        ProcessResult.DeadLetter dead => dead with { WholeMessage = ToStore(whole, run) }
    };

    /// <summary>The message as its source may store it: encrypted if its parts were. Null (logged) when that fails; then only the last part is kept.</summary>
    private byte[]? ToStore(byte[] whole, ProcessingRun run)
    {
        if (!run.PartsWereProtected) return whole;
        try
        {
            return protection.Protect(run.Source!, whole);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "A failed split message from {Source} could not be protected again, so only its last part is kept if it is dead-lettered; it can't be replayed", run.Source);
            return null;
        }
    }

    /// <summary>
    /// Puts the reassembled bytes, decompressed if the parts say so, in <paramref name="decoded"/>. Returns null, or the
    /// reason to dead-letter instead: a codec this receiver can't decode, or a message over the split message limit. The
    /// built-in codecs stop decompressing at the limit, because the bytes come from the transport (a decompression bomb).
    /// </summary>
    public DeadLetterCause? Decode(SplitMessage split, byte[] reassembled, out byte[] decoded)
    {
        decoded = reassembled;
        if (string.IsNullOrEmpty(split.Compression))
            return reassembled.Length > MaxBytes ? TooLarge() : null;

        if (BuiltInCompressors.ForDecoding(split.Compression, compressor) is not { } codec)
            return new DeadLetterCause(DeadLetterReasons.UnknownCompression, $"Unknown compression '{split.Compression}'", null);
        try
        {
            decoded = codec is IBoundedDecompressor bounded
                ? bounded.Decompress(reassembled, MaxBytes)
                : codec.Decompress(reassembled);
        }
        catch (DecompressedTooLargeException)
        {
            return TooLarge();
        }
        catch (Exception ex)
        {
            // Corrupt or truncated data does not heal: a Retry would redeliver only this part and lose the group (#186).
            // Any exception type, since a custom ICompressor throws its own; the caller logs it with the cause.
            return new DeadLetterCause(DeadLetterReasons.DecompressionFailed,
                $"Split message {split.CorrelationId} ({split.GroupSize} parts) could not be decompressed with '{split.Compression}': {ex.Message}", ex);
        }
        return decoded.Length > MaxBytes ? TooLarge() : null;

        DeadLetterCause TooLarge() => new(DeadLetterReasons.MessageTooLarge,
            $"Split message is larger than {MaxBytes} bytes (LimitSplitMessageSize)", null);
    }
}
