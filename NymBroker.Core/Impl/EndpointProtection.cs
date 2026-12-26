using System.Collections.Frozen;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Message;
using NymBroker.Core.Protection;
using NymBroker.Core.Serialize;

namespace NymBroker.Core.Impl;

/// <summary>Payload protection (#135): the payload of envelopes sent to the listed endpoints is encrypted; received ones are decrypted.</summary>
internal sealed class EndpointProtection
{
    private IPayloadProtector? _protector;
    private FrozenSet<string> _protectedEndpoints = FrozenSet<string>.Empty;
    private FrozenSet<string> _requiredOnReceive = FrozenSet<string>.Empty;

    /// <summary>Turns protection on (configuration time).</summary>
    public void Configure(IPayloadProtector protector, IEnumerable<string> protectedEndpoints, IEnumerable<string> requiredOnReceive)
    {
        ArgumentNullException.ThrowIfNull(protector);
        _protector = protector;
        _protectedEndpoints = protectedEndpoints.ToFrozenSet(StringComparer.OrdinalIgnoreCase);
        _requiredOnReceive = requiredOnReceive.ToFrozenSet(StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>Messages sent to the endpoint are protected.</summary>
    public bool Protects(string name) => _protectedEndpoints.Contains(name);

    /// <summary>The envelope with its payload protected when <paramref name="name"/> is a protected endpoint; otherwise the same bytes.</summary>
    public byte[] ProtectFor(string name, byte[] envelope)
        => _protector is { } protector && Protects(name)
            ? PayloadEnvelope.Protect(envelope, protector, name)
            : envelope;

    /// <summary>
    /// The envelope protected for <paramref name="name"/>, whether or not it is a protected endpoint: for a message put
    /// together from encrypted parts, which only a broker with a protector can have read.
    /// </summary>
    public byte[] Protect(string name, byte[] envelope) => PayloadEnvelope.Protect(envelope, _protector!, name);

    /// <summary>
    /// Decrypts a protected payload, or rejects plaintext on an endpoint that requires protection. A reassembled split
    /// message is not checked for the requirement: its parts were.
    /// </summary>
    /// <exception cref="PayloadProtectionException">The message must be dead-lettered.</exception>
    public void UnprotectReceived(IMessageContext context, string? sourceEndpoint, bool reassembled)
    {
        if (context is RawMessageContext { Protection: not null } raw)
        {
            PayloadEnvelope.Unprotect(raw, _protector);
            return;
        }

        if (!reassembled && sourceEndpoint is not null && _requiredOnReceive.Contains(sourceEndpoint))
            throw new PayloadProtectionException(DeadLetterReasons.PayloadNotProtected,
                $"Endpoint '{sourceEndpoint}' requires protected payloads, and this one is plaintext.");
    }
}
