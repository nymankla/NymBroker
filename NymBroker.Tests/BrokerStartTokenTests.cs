using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Impl;

namespace NymBroker.Tests;

/// <summary>The token given to <c>StartAsync</c> cancels the start, not the started broker (#257).</summary>
public sealed class BrokerStartTokenTests : IAsyncDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Keeps the token it is started with, as the built-in endpoints do by linking it into their own.</summary>
    private sealed class ListeningEndPoint(Action? onStart = null) : IEndPointEventDriven
    {
        public CancellationToken StartToken { get; private set; }
        public int Stops { get; private set; }

        public Task PostAsync(byte[] message, CancellationToken ct = default) => Task.CompletedTask;
        public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken ct = default) => Task.FromResult<IHealthCheckResult>(HealthCheckResult.Healthy());

        public Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
        {
            StartToken = ct;
            onStart?.Invoke();
            return Task.CompletedTask;
        }

        public Task StopListeningAsync()
        {
            Stops++;
            return Task.CompletedTask;
        }
    }

    private readonly ServiceProvider _services = new ServiceCollection().BuildServiceProvider();
    private readonly NymBrokerImpl _broker;

    public BrokerStartTokenTests() => _broker = TestBroker.Create(_services);

    public async ValueTask DisposeAsync()
    {
        await _broker.StopAsync(CancellationToken.None);
        await _services.DisposeAsync();
    }

    [Fact]
    public async Task TokenCancelledAfterTheStart_DoesNotStopTheListenersOrTheSchedules()
    {
        var endpoint = new ListeningEndPoint();
        _broker.AddEndpoint("In", endpoint);
        using var ticks = new SemaphoreSlim(0);
        _broker.AddScheduledAction(TimeSpan.FromMilliseconds(20), _ => { ticks.Release(); return Task.CompletedTask; });
        using var start = new CancellationTokenSource();
        await _broker.StartAsync(start.Token);

        await start.CancelAsync();
        while (await ticks.WaitAsync(0, Ct)) { }   // forget the runs before the cancellation

        Assert.False(endpoint.StartToken.IsCancellationRequested);
        await Task.Delay(1, endpoint.StartToken);   // a listener may go on using the token
        Assert.True(await ticks.WaitAsync(TimeSpan.FromSeconds(10), Ct));
        Assert.True(await ticks.WaitAsync(TimeSpan.FromSeconds(10), Ct));
    }

    [Fact]
    public async Task TokenCancelledDuringTheStart_CancelsIt_AndStopsWhatHasStarted()
    {
        using var start = new CancellationTokenSource();
        var endpoint = new ListeningEndPoint(onStart: start.Cancel);
        _broker.AddEndpoint("In", endpoint);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _broker.StartAsync(start.Token));

        Assert.Equal(1, endpoint.Stops);
        Assert.False((await _broker.CheckHealthAsync(Ct)).BrokerStarted);
    }
}
