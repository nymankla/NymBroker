using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using NymBroker.Core.Protection;

namespace NymBroker.Core.Factory;

public sealed partial class NymBrokerBuilder
{
    /// <summary>
    /// Protects the payload of envelopes sent to the endpoints named in <see cref="PayloadProtectionOptions.ForEndpoints(string[])"/>
    /// with <paramref name="protector"/>, e.g. an <see cref="AesGcmPayloadProtector"/>, and decrypts protected payloads on
    /// every endpoint. The rest of the envelope stays readable. A message that cannot be decrypted is dead-lettered
    /// (<see cref="Endpoint.DeadLetterReasons.PayloadUnprotectFailed"/>). One protector per broker; the last call wins.
    /// </summary>
    public NymBrokerBuilder ProtectPayloads(IPayloadProtector protector, Action<PayloadProtectionOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(protector);
        return ProtectPayloads(_ => protector, configure);
    }

    /// <summary>
    /// As <see cref="ProtectPayloads(IPayloadProtector, Action{PayloadProtectionOptions})"/>, with the protector created from
    /// DI once (singleton), e.g. with keys from a secret store.
    /// </summary>
    public NymBrokerBuilder ProtectPayloads(Func<IServiceProvider, IPayloadProtector> factory, Action<PayloadProtectionOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new PayloadProtectionOptions();
        configure(options);

        _services.RemoveAll<IPayloadProtector>();
        _services.AddSingleton(factory);
        _registrations.PayloadProtection = options;
        return this;
    }
}
