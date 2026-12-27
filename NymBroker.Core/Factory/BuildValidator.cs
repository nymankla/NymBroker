using NymBroker.Core.Factory.Configuration;
using NymBroker.Core.Protection;

namespace NymBroker.Core.Factory;

/// <summary>
/// The checks in <see cref="NymBrokerBuilder.Build"/>: the settings that name endpoints must name registered ones, and
/// must fit together. What needs the endpoints themselves is checked by <see cref="Impl.ConfigurationValidator"/> at start.
/// </summary>
/// <param name="configuration">The configuration loaded into the builder, or null.</param>
internal sealed class BuildValidator(BrokerRegistrations registrations, BrokerConfiguration? configuration)
{
    /// <summary>Throws <see cref="InvalidOperationException"/> for the first check that fails.</summary>
    public void Validate()
    {
        ValidateConfiguredEndpoints();
        ValidateHealthCheck();
        ValidateSendLimits();
        if (registrations.PayloadProtection is { } protection)
        {
            ValidateProtectedEndpoints(protection);
            ValidateNoOutputTransformers(protection);
            ValidateNoInputTransformers(protection);
        }
        ValidateQueueMonitoring();
    }

    /// <summary>
    /// Every endpoint of the loaded configuration must have been registered: File and Memory by the configuration itself,
    /// the others by their package's <c>With…()</c> call (or <see cref="NymBrokerBuilder.RegisterEndpoint"/>). Otherwise a
    /// misspelt type or a missing <c>With…()</c> would drop the endpoint without an error.
    /// </summary>
    private void ValidateConfiguredEndpoints()
    {
        var missing = (configuration?.Endpoints ?? []).Where(ep => !IsRegistered(ep.Name)).Select(ep => $"'{ep.Name}' (type '{ep.Type}')");
        ThrowIfAny(missing, names =>
            $"The configuration declares endpoint(s) that nothing registered: {names}. " +
            "Call the endpoint package's With…() extension (e.g. WithSqlServer()) after loading the configuration, " +
            "or correct the endpoint's Type.");
    }

    private void ValidateHealthCheck()
        => ThrowIfAny(Unregistered(registrations.HealthCheck.NonCriticalEndpoints), names =>
            $"ConfigureHealthCheck marks unknown endpoint(s) as non-critical: {names}. " +
            "Register the endpoint, or remove it from NonCritical(...).");

    private void ValidateSendLimits()
        => ThrowIfAny(Unregistered(registrations.SendLimits.Keys), names =>
            $"LimitSendsTo names unknown endpoint(s): {names}. Register the endpoint, or remove the limit.");

    private void ValidateQueueMonitoring()
        => ThrowIfAny(Unregistered(registrations.QueueMonitoring?.DeadLetterThresholds.Keys ?? []), names =>
            $"MonitorQueues has a dead-letter threshold for unknown endpoint(s): {names}. Register the endpoint, or remove the threshold.");

    private void ValidateProtectedEndpoints(PayloadProtectionOptions protection)
        => ThrowIfAny(
            Unregistered(protection.ProtectedEndpoints.Concat(protection.RequiredOnReceive)).Distinct(StringComparer.OrdinalIgnoreCase),
            names => $"ProtectPayloads names unknown endpoint(s): {names}. Register the endpoint, or remove it from the protection options.");

    /// <summary>An output transformer's bytes are not an envelope, so there is no payload field to protect.</summary>
    private void ValidateNoOutputTransformers(PayloadProtectionOptions protection)
        => ThrowIfAny(
            protection.ProtectedEndpoints.Where(n => registrations.OutputTransformers.Any(t => IsSame(t.Endpoint, n))),
            names => $"Endpoint(s) {names} have an output transformer and cannot protect payloads: the transformed bytes are not a NymBroker envelope.");

    /// <summary>An input transformer reads a foreign format that never carries a protected NymBroker payload.</summary>
    private void ValidateNoInputTransformers(PayloadProtectionOptions protection)
        => ThrowIfAny(
            protection.RequiredOnReceive.Where(n => registrations.InputTransformers.Any(t => t.Endpoint is null || IsSame(t.Endpoint, n))),
            names => $"Endpoint(s) {names} have an input transformer and cannot require protected payloads: they do not receive NymBroker envelopes.");

    private bool IsRegistered(string endpoint) => registrations.Endpoints.Contains(endpoint, StringComparer.OrdinalIgnoreCase);

    private IEnumerable<string> Unregistered(IEnumerable<string> endpoints) => endpoints.Where(n => !IsRegistered(n));

    private static bool IsSame(string endpoint, string other) => string.Equals(endpoint, other, StringComparison.OrdinalIgnoreCase);

    private static void ThrowIfAny(IEnumerable<string> endpoints, Func<string, string> message)
    {
        var names = endpoints.ToList();
        if (names.Count > 0) throw new InvalidOperationException(message(string.Join(", ", names)));
    }
}
