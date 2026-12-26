using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Serialize;
using NymBroker.Core.Transform;

namespace NymBroker.Core.Impl;

/// <summary>
/// The received bytes decoded before processing starts: exactly one of the cases, so a <c>switch</c> over it is
/// checked for completeness. <c>default</c> holds no case and is never produced.
/// </summary>
internal union Decoding(Decoding.Decoded, Decoding.Dropped, Decoding.Undecodable, Decoding.TransformerFailed)
{
    /// <summary>The envelope was read; processing continues with it.</summary>
    public sealed record Decoded(RawMessageContext Context);

    /// <summary>The input transformer returned null: the message is completed without processing.</summary>
    public sealed record Dropped
    {
        public static readonly Dropped Instance = new();
    }

    /// <summary>The bytes are not a readable envelope (or could not be decrypted): dead-lettered.</summary>
    public sealed record Undecodable(Exception Error);

    /// <summary>The input transformer threw; rethrown once processing has started, so the message is retried.</summary>
    public sealed record TransformerFailed(ExceptionDispatchInfo Failure);

    /// <summary>The decoded context, for continuing the sender's trace before processing starts; null otherwise.</summary>
    public RawMessageContext? Context => this switch
    {
        Decoded d => d.Context,
        _ => null
    };
}

/// <summary>Reads received bytes: the envelope, with the input transformers, and its payload as a message type.</summary>
internal sealed class MessageDecoder(MessageSerializerJson serializer, EndpointProtection protection)
{
    private FrozenDictionary<string, IInputTransformer> _endpointTransformers = Registry.Empty<IInputTransformer>();
    private IInputTransformer? _globalInputTransformer;

    public bool HasGlobalTransformer => _globalInputTransformer is not null;

    public bool HasTransformer(string endpoint) => _endpointTransformers.ContainsKey(endpoint);

    /// <summary>Adds the input transformer of an endpoint, or the global one when <paramref name="endpoint"/> is null (configuration time).</summary>
    public void AddTransformer(IInputTransformer transformer, string? endpoint)
    {
        if (endpoint == null)
            _globalInputTransformer = transformer;
        else
            _endpointTransformers = Registry.With(_endpointTransformers, endpoint, transformer);
    }

    /// <summary>
    /// Decodes the raw bytes with the source's input transformer, the global one, or the envelope serializer, and then
    /// decrypts a protected payload. Never throws.
    /// </summary>
    /// <param name="reassembled">The bytes are a reassembled split message, whose parts were checked for protection.</param>
    public Decoding Decode(byte[] raw, string? sourceEndpoint, bool reassembled = false)
    {
        var transformer = sourceEndpoint != null && _endpointTransformers.TryGetValue(sourceEndpoint, out var epT)
            ? epT
            : _globalInputTransformer;

        if (transformer != null)
        {
            try
            {
                return transformer.Transform(raw.AsSpan(), sourceEndpoint) is { } transformed
                    ? new Decoding.Decoded(transformed)
                    : Decoding.Dropped.Instance;
            }
            catch (Exception ex) { return new Decoding.TransformerFailed(ExceptionDispatchInfo.Capture(ex)); }
        }

        try
        {
            var context = serializer.DeserializeRaw(raw.AsSpan());
            protection.UnprotectReceived(context, sourceEndpoint, reassembled);
            return new Decoding.Decoded(context);
        }
        catch (Exception ex) { return new Decoding.Undecodable(ex); }
    }

    /// <summary>
    /// Reads the payload as <paramref name="messageType"/>. If that fails, or the payload is null, returns false and the
    /// reason to dead-letter: the same bytes fail the same way on a redelivery (#256). Any exception type, because the
    /// message type's own constructor or converter may throw.
    /// </summary>
    public bool TryReadPayload(RawMessageContext context, Type messageType, [NotNullWhen(true)] out object? message, out DeadLetterCause unreadable)
    {
        unreadable = default;
        try
        {
            message = serializer.DeserializeMessageObjectRegistered(context, messageType);
            if (message is not null) return true;
            unreadable = new DeadLetterCause(DeadLetterReasons.PayloadDeserializationFailed, $"The payload is null, not a {messageType.Name}", null);
        }
        catch (Exception ex)
        {
            message = null;
            unreadable = new DeadLetterCause(DeadLetterReasons.PayloadDeserializationFailed,
                $"The payload could not be read as {messageType.Name}: {ex.Message}", ex);
        }
        return false;
    }
}
