using System.Security.Cryptography;
using NymBroker.Core.Protection;

namespace NymBroker.PayloadProtectionSample;

/// <summary>
/// Stands in for a secret store. In production the keys come from Key Vault, the environment or user secrets, never
/// from source code; here each run makes new random 256-bit keys.
/// </summary>
internal sealed class KeyStore
{
    public const string October = "2026-10";
    public const string November = "2026-11";
    public const string Stolen = "stolen";   // a key billing was never given

    private readonly Dictionary<string, string> _keys = new()
    {
        [October] = NewKey(),
        [November] = NewKey(),
        [Stolen] = NewKey(),
    };

    /// <summary>Encrypts with <paramref name="currentKeyId"/> and can also decrypt with <paramref name="olderKeyIds"/>.</summary>
    public AesGcmPayloadProtector Protector(string currentKeyId, params string[] olderKeyIds)
    {
        var options = new AesGcmPayloadProtectorOptions { CurrentKeyId = currentKeyId };
        foreach (var keyId in olderKeyIds.Prepend(currentKeyId))
            options.AddKeyFromBase64(keyId, _keys[keyId]);
        return new AesGcmPayloadProtector(options);
    }

    private static string NewKey() => Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
}
