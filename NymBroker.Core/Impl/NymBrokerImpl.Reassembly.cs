using System.Buffers.Text;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Protection;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;

namespace NymBroker.Core.Impl;

/// <summary>Receiving a split message: its parts, and the whole once they have all arrived.</summary>
internal sealed partial class NymBrokerImpl
{
    /// <summary><see cref="TryReadPayload"/> for a split message's part, whose body must also be Base64.</summary>
    private bool TryReadSplitPart(RawMessageContext context, [NotNullWhen(true)] out SplitMessage? part, out DeadLetterCause unreadable)
    {
        part = TryReadPayload(context, typeof(SplitMessage), out var payload, out unreadable) ? (SplitMessage)payload : null;
        if (part is null) return false;
        if (part.Body is not null && Base64.IsValid(part.Body)) return true;

        unreadable = new DeadLetterCause(DeadLetterReasons.PayloadDeserializationFailed,
            $"The body of part {part.CorrelationSequence} of split message {part.CorrelationId} is not valid Base64", null);
        return false;
    }

    private async Task<ProcessResult> ProcessSplitPartAsync(byte[] raw, SplitMessage split, RawMessageContext context, ProcessingRun run, CancellationToken ct)
    {
        // Earlier parts are Completed; the part that completes the group carries the reassembled message's result.
        var reassembled = await _aggregator.AddAsync(split, context, ct);
        if (reassembled == null) return ProcessResult.Completed.Instance;

        if (DecodeReassembled(split, reassembled, out var decoded) is { } rejected)
        {
            _logger.LogError(rejected.Exception, "Reassembled split message {CorrelationId} cannot be processed: {Reason} ({Description})",
                split.CorrelationId, rejected.Reason, rejected.Description);
            run.RecordFailure();
            return await DeadLetterAsync(raw, run, rejected, ct);
        }

        run.PartsWereProtected = context.WasProtected;
        return await ProcessReassembledAsync(split.CorrelationId, reassembled, decoded, run, ct);
    }

    /// <summary>
    /// The whole message, as part of the same run: one received message, one processing duration. It is kept in memory for a
    /// Retry, because the source redelivers only the last part.
    /// </summary>
    private async Task<ProcessResult> ProcessReassembledAsync(Guid correlationId, byte[] reassembled, byte[] decoded, ProcessingRun run, CancellationToken ct)
    {
        var sourceKeepsWhole = KeepsWholeMessage(run);
        run.BrokerKeepsDeadLetter = !sourceKeepsWhole && _endpoints.DeadLetterName is not null;

        ProcessResult result;
        try
        {
            result = await ProcessDecodingAsync(decoded, Decode(decoded, run.Source, reassembled: true), run, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            result = FailedUnexpectedly(ex, run);   // here, not in ProcessAsync, so that it gets the whole message too
        }
        catch
        {
            _aggregator.KeepForRetry(correlationId, reassembled);
            throw;
        }

        if (result is ProcessResult.Retry)
            _aggregator.KeepForRetry(correlationId, reassembled);
        return sourceKeepsWhole ? WithWholeMessage(result, decoded, run) : result;
    }

    /// <summary>
    /// Whether the source writes <c>WholeMessage</c> over the failed part, so that a replay finds the whole message. A queue
    /// table does; RabbitMQ and Service Bus dead-letter the received bytes and can't change them.
    /// </summary>
    private bool KeepsWholeMessage(ProcessingRun run)
        => run is { NativeDeadLetter: true, Source: { } source } && _endpoints.TryGetValue(source, out var endpoint) && endpoint is IQueueReplayer;

    /// <summary>
    /// The failure with the whole message: the received bytes are only its last part, and the other parts are already
    /// settled, so a dead letter of the part alone could never be replayed (#254).
    /// </summary>
    private ProcessResult WithWholeMessage(ProcessResult result, byte[] whole, ProcessingRun run) => result switch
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
            return PayloadEnvelope.Protect(whole, _payloadProtector!, run.Source!);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "A failed split message from {Source} could not be protected again, so only its last part is kept if it is dead-lettered; it can't be replayed", run.Source);
            return null;
        }
    }

    /// <summary>
    /// Puts the reassembled bytes, decompressed if the parts say so, in <paramref name="decoded"/>. Returns null, or the
    /// reason to dead-letter instead: a codec this receiver can't decode, or a message over the split message limit. The
    /// built-in codecs stop decompressing at the limit, because the bytes come from the transport (a decompression bomb).
    /// </summary>
    private DeadLetterCause? DecodeReassembled(SplitMessage split, byte[] reassembled, out byte[] decoded)
    {
        decoded = reassembled;
        if (string.IsNullOrEmpty(split.Compression))
            return reassembled.Length > _maxSplitMessageBytes ? TooLarge() : null;

        if (BuiltInCompressors.ForDecoding(split.Compression, _compressor) is not { } codec)
            return new DeadLetterCause(DeadLetterReasons.UnknownCompression, $"Unknown compression '{split.Compression}'", null);
        try
        {
            decoded = codec is IBoundedDecompressor bounded
                ? bounded.Decompress(reassembled, _maxSplitMessageBytes)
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
        return decoded.Length > _maxSplitMessageBytes ? TooLarge() : null;

        DeadLetterCause TooLarge() => new(DeadLetterReasons.MessageTooLarge,
            $"Split message is larger than {_maxSplitMessageBytes} bytes (LimitSplitMessageSize)", null);
    }
}
