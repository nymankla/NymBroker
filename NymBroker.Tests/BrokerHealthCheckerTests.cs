using Microsoft.Extensions.Logging.Abstractions;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Impl;

namespace NymBroker.Tests;

/// <summary><see cref="BrokerHealthChecker"/> on its own, without a broker (#259).</summary>
public sealed class BrokerHealthCheckerTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private sealed class CheckedEndPoint(Func<Task<IHealthCheckResult>> check) : IEndPoint
    {
        public Task PostAsync(byte[] message, CancellationToken ct = default) => Task.CompletedTask;
        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => check();
    }

    private readonly EndpointRegistry _endpoints = new();
    private readonly BrokerHealthChecker _checker;

    public BrokerHealthCheckerTests() => _checker = new BrokerHealthChecker(_endpoints, NullLogger.Instance);

    private void Add(string name, Func<Task<IHealthCheckResult>> check) => _endpoints.Add(name, new CheckedEndPoint(check));

    private static Task<IHealthCheckResult> Healthy() => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());

    [Fact]
    public async Task EveryEndpointIsReported_ByName_AndAThrowingCheckIsUnhealthy()
    {
        Add("b", Healthy);
        Add("a", () => throw new IOException("no route to host"));

        var report = await _checker.CheckAsync(started: true, Ct);

        Assert.Equal(BrokerHealthStatus.Unhealthy, report.Status);
        Assert.Equal([("a", BrokerHealthStatus.Unhealthy, "no route to host"), ("b", BrokerHealthStatus.Healthy, null)],
            report.Endpoints.Select(e => (e.Name, e.Status, e.Message)));
    }

    [Fact]
    public async Task NotStarted_IsUnhealthy_WithHealthyEndpoints()
    {
        Add("a", Healthy);

        var report = await _checker.CheckAsync(started: false, Ct);

        Assert.False(report.BrokerStarted);
        Assert.Equal(BrokerHealthStatus.Unhealthy, report.Status);
    }

    [Fact]
    public async Task ACheckThatHangs_TimesOut_AndIsNotStartedASecondTime()
    {
        var answer = new TaskCompletionSource<IHealthCheckResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = 0;
        Add("slow", () => { Interlocked.Increment(ref started); return answer.Task; });
        _checker.Options = new BrokerHealthCheckOptions { Timeout = TimeSpan.FromMilliseconds(50) }.NonCritical("slow");

        Assert.Equal(BrokerHealthStatus.Degraded, (await _checker.CheckAsync(started: true, Ct)).Status);
        Assert.Equal(BrokerHealthStatus.Degraded, (await _checker.CheckAsync(started: true, Ct)).Status);
        Assert.Equal(1, started);

        answer.SetResult(HealthCheckResult.Healthy());
        await TestWait.UntilAsync(async () => (await _checker.CheckAsync(started: true, Ct)).Status == BrokerHealthStatus.Healthy, TimeSpan.FromSeconds(10));
    }
}
