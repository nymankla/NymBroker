using NymBroker.Core.Endpoint.HealthCheck;

namespace NymBroker.Core.Endpoint;

public interface IEndPoint
{
    EndpointMode Mode => EndpointMode.ReadWrite;
    Task PostAsync(byte[] message, CancellationToken ct = default);

    /// <summary>
    /// Checks the endpoint; the broker's <c>CheckHealthAsync</c> calls this. Must not block the calling thread: an endpoint
    /// that contacts a server typically returns <see cref="HealthCheckResult.FromProbeAsync"/>, and one with nothing to
    /// contact returns <c>Task.FromResult(HealthCheckResult.Healthy())</c>. The broker passes no cancellable token, since
    /// several callers can share one running check, so the check must limit its own time, as <c>FromProbeAsync</c> does.
    /// </summary>
    Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default);

    /// <summary>The blocking form of <see cref="HealthCheckAsync"/>; it holds the calling thread until the check finishes.</summary>
    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Sends several envelopes, in order. The default posts them one by one; transports that can send many messages
    /// per round trip or transaction override it. Each element is a complete envelope and is received on its own.
    /// </summary>
    async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        foreach (var message in messages)
            await PostAsync(message, ct);
    }
}
