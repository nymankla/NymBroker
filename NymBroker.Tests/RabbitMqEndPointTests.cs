using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Outbox;
using NymBroker.Endpoint.RabbitMq;
using NymBroker.Outbox.Sqlite;
using RabbitMQ.Client;

namespace NymBroker.Tests;

/// <summary>
/// Stopping the RabbitMQ listener (#73). The integration tests run only when NYMBROKER_RABBITMQ_HOST is set
/// (e.g. "localhost" with scripts/setup-rabbitmq.ps1); the unreachable-host test always runs.
/// </summary>
public sealed class RabbitMqEndPointTests : IAsyncLifetime
{
    private const string HostVariable = "NYMBROKER_RABBITMQ_HOST";
    private static readonly string? Host = Environment.GetEnvironmentVariable(HostVariable);
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);
    /// <summary>For waits on a resubscribe after the server closed the channel: slow when the whole suite runs (#128).</summary>
    private static readonly TimeSpan RecoveryTimeout = TimeSpan.FromSeconds(30);

    // Unique per test instance so tests can run in parallel against one broker.
    private readonly string _queue = $"nymbroker.test.{Guid.NewGuid():N}";
    private readonly List<RabbitMqEndPoint> _endpoints = [];

    // --- Always runs ---

    [Fact]
    public async Task StopListening_WhileReconnecting_EndsTheReconnectLoop()
    {
        var logger = new CapturingLogger<RabbitMqEndPoint>();
        var ep = CreateEndPoint(logger, port: 1);   // nothing listens on port 1: every connect attempt fails

        await ep.StartListeningAsync((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), TestContext.Current.CancellationToken);
        // One attempt takes the reconnect delay plus the failed connect (about 2 s for a refused localhost port on
        // Windows), so measure it instead of assuming it.
        await WaitUntilAsync(() => ReconnectWarnings(logger) >= 1);
        var attemptTimer = System.Diagnostics.Stopwatch.StartNew();
        await WaitUntilAsync(() => ReconnectWarnings(logger) >= 2);
        var oneAttempt = attemptTimer.Elapsed;

        await ep.StopListeningAsync().WaitAsync(Timeout, TestContext.Current.CancellationToken);
        var warningsAtStop = ReconnectWarnings(logger);
        await Task.Delay(oneAttempt * 2 + TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken);

        Assert.Equal(warningsAtStop, ReconnectWarnings(logger));
    }

    [Fact]
    public void ConnectionFactory_Tls_IsOffByDefault()
    {
        var ssl = RabbitMqConnections.CreateConnectionFactory(new RabbitMqSettings()).Ssl;

        Assert.False(ssl.Enabled);
    }

    [Fact]
    public void ConnectionFactory_Tls_VerifiesTheServerCertificate()
    {
        var factory = RabbitMqConnections.CreateConnectionFactory(new RabbitMqSettings
        {
            HostName = "rabbit.internal",
            Port = 5671,
            UseTls = true,
            ClientCertificatePath = "client.pfx",
            ClientCertificatePassword = "secret"
        });

        Assert.True(factory.Ssl.Enabled);
        Assert.Equal("rabbit.internal", factory.Ssl.ServerName);   // defaults to HostName
        Assert.Equal(System.Net.Security.SslPolicyErrors.None, factory.Ssl.AcceptablePolicyErrors);   // nothing tolerated
        Assert.Null(factory.Ssl.CertificateValidationCallback);
        Assert.Equal("client.pfx", factory.Ssl.CertPath);
        Assert.Equal("secret", factory.Ssl.CertPassphrase);
        Assert.Equal(5671, factory.Port);
    }

    [Fact]
    public void ConnectionFactory_Tls_ServerNameOverride()
    {
        var ssl = RabbitMqConnections.CreateConnectionFactory(new RabbitMqSettings
        {
            HostName = "10.0.0.5", UseTls = true, TlsServerName = "rabbit.example.com"
        }).Ssl;

        Assert.Equal("rabbit.example.com", ssl.ServerName);
    }

    [Fact]
    public Task StopListening_WhileDisposing_Succeeds()
        => OverlappingStopContract.CallWhileDisposing_Succeeds(CreateUnreachable, static ep => ep.StopListeningAsync());

    [Fact]
    public Task Dispose_TwiceAtOnce_Succeeds()
        => OverlappingStopContract.CallWhileDisposing_Succeeds(CreateUnreachable, static ep => ep.DisposeAsync().AsTask());

    [Fact]
    public Task AfterDispose_StopAndDisposeDoNothing_AndStartThrows()
        => OverlappingStopContract.AfterDispose_StopAndDisposeDoNothing_AndStartThrows(CreateUnreachable());

    [Fact]
    public async Task Dispose_WhilePostsWaitForAConnection_MakesThemFailAtOnce()
    {
        // Each post that waited made a connection attempt of its own first, and the dispose waited for them all.
        var ep = CreateUnreachable();
        var posts = Enumerable.Range(0, 5).Select(_ => ep.PostAsync("m"u8.ToArray(), TestContext.Current.CancellationToken)).ToArray();

        await ep.DisposeAsync().AsTask().WaitAsync(Timeout, TestContext.Current.CancellationToken);

        // Only the first may already have been connecting.
        foreach (var waiting in posts.Skip(1))
            await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting);
        Assert.NotNull(await Record.ExceptionAsync(() => posts[0]));
    }

    /// <summary>The dispose waited until the attempt timed out.</summary>
    [Fact]
    public async Task Dispose_WhileAPostIsConnecting_EndsTheAttempt()
    {
        var ct = TestContext.Current.CancellationToken;
        using var silentServer = new TcpListener(IPAddress.Loopback, 0);
        silentServer.Start();
        var ep = new RabbitMqEndPoint("RabbitTest", new RabbitMqSettings
        {
            HostName = "127.0.0.1", Port = ((IPEndPoint)silentServer.LocalEndpoint).Port, ReadQueueName = "q", WriteQueueName = "q"
        }, new CapturingLogger<RabbitMqEndPoint>());
        var post = ep.PostAsync("m"u8.ToArray(), CancellationToken.None);
        using var connection = await silentServer.AcceptTcpClientAsync(ct).AsTask().WaitAsync(Timeout, ct);

        await Task.Delay(300, ct);   // the client waits for the server's first answer now

        // The client takes 5 seconds to close a cancelled connection that the server doesn't answer on.
        await ep.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10), ct);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => post.WaitAsync(Timeout, ct));
    }

    private static RabbitMqEndPoint CreateUnreachable() => new("RabbitTest",
        new RabbitMqSettings { HostName = "127.0.0.1", Port = 1, ReadQueueName = "q", WriteQueueName = "q", ReconnectDelaySeconds = 1 }, new CapturingLogger<RabbitMqEndPoint>());

    // --- Integration ---

    [Fact]
    public async Task StopListening_WhileHandlerRuns_WaitsAndAcksTheMessage()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;

        await ep.StartListeningAsync(async (_, _) =>
        {
            Interlocked.Increment(ref calls);
            started.TrySetResult();
            await release.Task;   // ignores the token on purpose: the handler finishes after stop has begun
            return ProcessResult.Completed.Instance;
        }, TestContext.Current.CancellationToken);
        await ep.PostAsync("in-flight"u8.ToArray(), TestContext.Current.CancellationToken);
        await started.Task.WaitAsync(Timeout, TestContext.Current.CancellationToken);

        var stop = ep.StopListeningAsync();
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.False(stop.IsCompleted, "StopListeningAsync must wait for the running handler.");

        release.SetResult();
        await stop.WaitAsync(Timeout, TestContext.Current.CancellationToken);

        Assert.Equal(1, Volatile.Read(ref calls));
        Assert.Equal(0u, await ReadyMessageCountAsync());   // acked, not requeued by the channel close
    }

    [Fact]
    public async Task StopListening_TwiceAtOnce_BothSucceedAndTheEndpointStartsAgain()
    {
        // The first stop disposed the listener while the second still waited for the server to cancel the consumer; the
        // second then threw ObjectDisposedException. Several rounds, because it depends on which one the server answers first.
        RequireRabbitMq();
        const int rounds = 20;
        var ep = CreateEndPoint();
        var handled = 0;

        for (var round = 1; round <= rounds; round++)
        {
            await ep.StartListeningAsync((_, _) =>
            {
                Interlocked.Increment(ref handled);
                return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
            }, TestContext.Current.CancellationToken);
            await ep.PostAsync([(byte)round], TestContext.Current.CancellationToken);
            await WaitUntilAsync(() => Volatile.Read(ref handled) >= round);

            await Task.WhenAll(ep.StopListeningAsync(), ep.StopListeningAsync()).WaitAsync(Timeout, TestContext.Current.CancellationToken);
            Assert.Null(ep.ConsumeChannel);
        }

        Assert.Equal(rounds, Volatile.Read(ref handled));
        Assert.Equal(0u, await ReadyMessageCountAsync());
    }

    [Fact]
    public async Task StopListening_StillWaitingWhenTheEndpointStartsAgain_LeavesTheNewListenerRunning()
    {
        // The second stop asked for the first listener to end, not for the one started when the first stop returned.
        RequireRabbitMq();
        const int rounds = 20;
        var ep = CreateEndPoint();
        var handled = 0;
        Task StartAsync() => ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);

        await StartAsync();
        for (var round = 1; round <= rounds; round++)
        {
            var first = ep.StopListeningAsync();
            var second = ep.StopListeningAsync();
            await first.WaitAsync(Timeout, TestContext.Current.CancellationToken);
            await StartAsync();
            await second.WaitAsync(Timeout, TestContext.Current.CancellationToken);

            await ep.PostAsync([(byte)round], TestContext.Current.CancellationToken);
            await WaitUntilAsync(() => Volatile.Read(ref handled) >= round);
        }
    }

    [Fact]
    public async Task StopListening_WhileDisposing_BothWaitForTheRunningHandler()
    {
        RequireRabbitMq();
        var logger = new CapturingLogger<RabbitMqEndPoint>();
        var ep = CreateEndPoint(logger);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await ep.StartListeningAsync(async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;   // ignores the token on purpose: the handler finishes after both stops have begun
            return ProcessResult.Completed.Instance;
        }, TestContext.Current.CancellationToken);
        await ep.PostAsync("in-flight"u8.ToArray(), TestContext.Current.CancellationToken);
        await started.Task.WaitAsync(Timeout, TestContext.Current.CancellationToken);

        var dispose = ep.DisposeAsync().AsTask();
        var stop = ep.StopListeningAsync();
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.False(dispose.IsCompleted, "DisposeAsync must wait for the running handler.");
        Assert.False(stop.IsCompleted, "StopListeningAsync must wait for the running handler.");

        release.SetResult();
        await Task.WhenAll(dispose, stop).WaitAsync(Timeout, TestContext.Current.CancellationToken);

        Assert.DoesNotContain(logger.Entries, e => e.Level >= LogLevel.Warning);   // the channel was flushed and closed once
        Assert.Equal(0u, await ReadyMessageCountAsync());
    }

    [Fact]
    public async Task StopAwaitedByAConsumer_ReturnsAndTheMessageIsCompleted()
    {
        RequireRabbitMq();
        await StopFromHandlerContract.AwaitedStop_ReturnsAndTheBrokerStops(CreateEndPoint());
        Assert.Equal(0u, await ReadyMessageCountAsync());
    }

    [Fact]
    public async Task RestartAwaitedByAConsumer_BrokerRunsAgain()
    {
        RequireRabbitMq();
        await StopFromHandlerContract.AwaitedRestart_TheBrokerRunsAgain(CreateEndPoint());
    }

    [Fact]
    public async Task StartListening_WhileDisposeWaitsForAnotherStop_Throws()
    {
        // The dispose returned with the new listener still running.
        RequireRabbitMq();
        var ep = CreateEndPoint();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await ep.StartListeningAsync(async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;
            return ProcessResult.Completed.Instance;
        }, TestContext.Current.CancellationToken);
        await ep.PostAsync("in-flight"u8.ToArray(), TestContext.Current.CancellationToken);
        await started.Task.WaitAsync(Timeout, TestContext.Current.CancellationToken);

        var stop = ep.StopListeningAsync();
        var dispose = ep.DisposeAsync().AsTask();
        release.SetResult();
        await stop.WaitAsync(Timeout, TestContext.Current.CancellationToken);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => ep.StartListeningAsync(
            (_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), TestContext.Current.CancellationToken));
        await dispose.WaitAsync(Timeout, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Dispose_TwiceAtOnce_WithOpenChannels_Succeeds()
    {
        RequireRabbitMq();
        for (var round = 0; round < 10; round++)
        {
            var logger = new CapturingLogger<RabbitMqEndPoint>();
            var ep = CreateEndPoint(logger);
            await ep.StartListeningAsync((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), TestContext.Current.CancellationToken);
            await ep.PostAsync("m"u8.ToArray(), TestContext.Current.CancellationToken);

            await Task.WhenAll(ep.DisposeAsync().AsTask(), ep.DisposeAsync().AsTask()).WaitAsync(Timeout, TestContext.Current.CancellationToken);
            Assert.DoesNotContain(logger.Entries, e => e.Level >= LogLevel.Warning);
        }
    }

    [Fact]
    public async Task DisposeWhoseStopFails_SettlesTheMessage_AndClosesTheConnection()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint();

        await OverlappingStopContract.StopThatFails_StillWaitsForTheHandler(ep, static ep => ep.DisposeAsync().AsTask());

        Assert.False(ep.PublishConnection!.IsOpen);
        Assert.Equal(0u, await ReadyMessageCountAsync());
    }

    [Fact]
    public async Task PostThatOverlapsTheDispose_LeavesNoChannelOpen()
    {
        // On the builder's shared connection, which stays open, so an abandoned channel does too.
        RequireRabbitMq();
        await using var connections = RabbitMqConnections.Shared(new CapturingLogger<RabbitMqEndPoint>());
        var settings = new RabbitMqSettings { HostName = Host!, ReadQueueName = _queue, WriteQueueName = _queue };
        await connections.GetAsync(settings, RabbitMqConnectionRole.Publish, TestContext.Current.CancellationToken);

        for (var round = 0; round < 10; round++)
        {
            var ep = new RabbitMqEndPoint("RabbitTest", settings, new CapturingLogger<RabbitMqEndPoint>(), EndpointMode.ReadWrite, connections);
            var post = ep.PostAsync("m"u8.ToArray(), TestContext.Current.CancellationToken);
            await ep.DisposeAsync().AsTask().WaitAsync(Timeout, TestContext.Current.CancellationToken);

            // The post may have been sent just before the dispose, or have failed because of it.
            _ = await Record.ExceptionAsync(() => post.WaitAsync(Timeout, TestContext.Current.CancellationToken));
            Assert.False(ep.PublishChannel?.IsOpen == true, "The post left its channel open.");
            var late = await Assert.ThrowsAsync<ObjectDisposedException>(() => ep.PostAsync("late"u8.ToArray(), TestContext.Current.CancellationToken));
            Assert.Contains(nameof(RabbitMqEndPoint), late.ObjectName);
        }
    }

    [Fact]
    public async Task StopListening_AcksThePendingBatch()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint(batchAckSize: 10);
        var handled = 0;

        await ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);
        for (var i = 0; i < 3; i++)
            await ep.PostAsync([(byte)i], TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => Volatile.Read(ref handled) == 3);

        await ep.StopListeningAsync().WaitAsync(Timeout, TestContext.Current.CancellationToken);

        Assert.Equal(0u, await ReadyMessageCountAsync());   // 3 < BatchAckSize: before #73 all three were redelivered
    }

    [Fact]
    public async Task PartialAckBatch_IsAckedWhenTrafficPauses()
    {
        // #214: with BatchAckSize 10, three handled messages stayed unacked until more traffic came; a channel drop in
        // that time requeued them and they were handled twice.
        RequireRabbitMq();
        var ep = CreateEndPoint(batchAckSize: 10);
        var handled = 0;

        await ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);
        for (var i = 0; i < 3; i++)
            await ep.PostAsync([(byte)i], TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => Volatile.Read(ref handled) == 3);
        await Task.Delay(RabbitMqConsumer.IdleAckFlush * 3, TestContext.Current.CancellationToken);

        var closed = ep.ConsumeChannel!;
        await CloseChannelFromServerAsync(ep);
        await WaitUntilAsync(() => ep.ConsumeChannel is { IsOpen: true } channel && channel != closed, RecoveryTimeout);
        await Task.Delay(TimeSpan.FromSeconds(1), TestContext.Current.CancellationToken);   // room for a redelivery to arrive

        Assert.Equal(3, Volatile.Read(ref handled));
        Assert.Equal(0u, await ReadyMessageCountAsync());
    }

    [Fact]
    public async Task UseTls_AgainstThePlaintextPort_DoesNotConnect()
    {
        // Proves UseTls really reaches the connection: the container's 5672 speaks plain AMQP, so the TLS handshake fails.
        RequireRabbitMq();
        var logger = new CapturingLogger<RabbitMqEndPoint>();
        var ep = new RabbitMqEndPoint("RabbitTls",
            new RabbitMqSettings { HostName = Host!, Port = 5672, UseTls = true, ReadQueueName = _queue, ReconnectDelaySeconds = 1 }, logger,
            EndpointMode.ReadOnly);
        _endpoints.Add(ep);

        await ep.StartListeningAsync((_, _) => Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance), TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => ReconnectWarnings(logger) > 0);

        Assert.False((await ep.HealthCheckAsync(TestContext.Current.CancellationToken)).IsHealthy);
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("connected to"));
    }

    [Fact]
    public async Task StopThenStart_ReceivesAgain()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint();
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Func<byte[], CancellationToken, Task<ProcessResult>> handler = (_, _) =>
        {
            received.TrySetResult();
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        };

        await ep.StartListeningAsync(handler, TestContext.Current.CancellationToken);
        await ep.StopListeningAsync().WaitAsync(Timeout, TestContext.Current.CancellationToken);
        await ep.StartListeningAsync(handler, TestContext.Current.CancellationToken);
        await ep.PostAsync("after-restart"u8.ToArray(), TestContext.Current.CancellationToken);

        await received.Task.WaitAsync(Timeout, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ServerClosesTheChannel_SubscribesAgainAndKeepsConsuming()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint();
        var handled = 0;

        await ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);
        await ep.PostAsync("before"u8.ToArray(), TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => Volatile.Read(ref handled) == 1);

        await CloseChannelFromServerAsync(ep);
        await ep.PostAsync("after"u8.ToArray(), TestContext.Current.CancellationToken);

        // ">=": the close can win the race with the ack of "before", which then comes back too.
        await WaitUntilAsync(() => Volatile.Read(ref handled) >= 2, RecoveryTimeout);
    }

    [Fact]
    public async Task ChannelClosesWhileHandlerRuns_MessageIsDeliveredAgainOnTheNewChannel()
    {
        RequireRabbitMq();
        var logger = new CapturingLogger<RabbitMqEndPoint>();
        var ep = CreateEndPoint(logger);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;

        await ep.StartListeningAsync(async (_, _) =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                started.TrySetResult();
                await release.Task;
            }
            return ProcessResult.Completed.Instance;
        }, TestContext.Current.CancellationToken);
        await ep.PostAsync("slow"u8.ToArray(), TestContext.Current.CancellationToken);
        await started.Task.WaitAsync(Timeout, TestContext.Current.CancellationToken);

        await CloseChannelFromServerAsync(ep);
        release.SetResult();

        await WaitUntilAsync(() => Volatile.Read(ref calls) == 2, RecoveryTimeout);
        await WaitUntilAsync(() => ep.ConsumeChannel?.IsOpen == true && logger.Entries.Any(e => e.Message.Contains("could not settle")), RecoveryTimeout);
        await ep.StopListeningAsync().WaitAsync(Timeout, TestContext.Current.CancellationToken);
        Assert.Equal(0u, await ReadyMessageCountAsync());
    }

    [Fact]
    public async Task ChannelClosesWithAnotherMessageQueuedBehindTheHandler_SubscribesAgain()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new ConcurrentQueue<string>();

        await ep.PostAsync("slow"u8.ToArray(), TestContext.Current.CancellationToken);
        await ep.PostAsync("next"u8.ToArray(), TestContext.Current.CancellationToken);
        await ep.StartListeningAsync(async (raw, _) =>
        {
            received.Enqueue(Encoding.UTF8.GetString(raw));
            if (started.TrySetResult())
                await release.Task;
            return ProcessResult.Completed.Instance;
        }, TestContext.Current.CancellationToken);
        await started.Task.WaitAsync(Timeout, TestContext.Current.CancellationToken);
        await WaitUntilAsync(async () => await ReadyMessageCountAsync() == 0);   // "next" has been delivered too

        await CloseChannelFromServerAsync(ep);
        await Task.Delay(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);   // the listener now waits for the handler, ahead of "next"
        release.SetResult();

        // Both come back on the new channel; "next" was never handled on the old one, because that channel had closed.
        await WaitUntilAsync(() => received.Count == 3, RecoveryTimeout);
        Assert.Equal(["slow", "slow", "next"], received);
    }

    [Fact]
    public async Task ConsumerCancelledByServer_SubscribesAgain()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint();
        var handled = 0;

        await ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);
        await ep.PostAsync("before"u8.ToArray(), TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => Volatile.Read(ref handled) == 1);

        await using (var connection = await new ConnectionFactory { HostName = Host! }.CreateConnectionAsync(TestContext.Current.CancellationToken))
        await using (var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken))
            await channel.QueueDeleteAsync(_queue, cancellationToken: TestContext.Current.CancellationToken);

        // Posts are dropped until the listener has declared the queue again, so keep posting.
        await WaitUntilAsync(async () =>
        {
            await ep.PostAsync("after"u8.ToArray(), TestContext.Current.CancellationToken);
            return Volatile.Read(ref handled) >= 2;
        }, TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task ConnectionLostAfterAChannelClose_RecoversWithOneConsumer()
    {
        RequireRabbitMq();
        var name = $"RabbitRecovery{Guid.NewGuid():N}";
        var ep = CreateEndPoint(name: name);
        var handled = 0;

        await ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);
        await ep.PostAsync("first"u8.ToArray(), TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => Volatile.Read(ref handled) == 1);
        await CloseChannelFromServerAsync(ep);
        await ep.PostAsync("second"u8.ToArray(), TestContext.Current.CancellationToken);
        // ">=": the close can win the race with the ack of "first", which then comes back too.
        await WaitUntilAsync(() => Volatile.Read(ref handled) >= 2, RecoveryTimeout);
        await Task.Delay(TimeSpan.FromSeconds(1), TestContext.Current.CancellationToken);   // let a redelivered "first" land
        var beforeConnectionLoss = Volatile.Read(ref handled);

        await CloseConnectionFromServerAsync($"NymBroker {name}");

        // The client library recovers a lost connection by itself; the closed channel must not come back with it.
        await WaitUntilAsync(async () =>
        {
            // A post can fail while the connection is down; that is not what this test is about.
            try { await ep.PostAsync("third"u8.ToArray(), TestContext.Current.CancellationToken); }
            catch (RabbitMQ.Client.Exceptions.OperationInterruptedException) { }
            return Volatile.Read(ref handled) > beforeConnectionLoss;
        }, TimeSpan.FromSeconds(60));
        await Task.Delay(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        Assert.Equal(1u, await ConsumerCountAsync());
    }

    [Fact]
    public async Task PrefetchCount_LeavesTheRestOfTheBacklogInTheQueue()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint(prefetchCount: 5);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        for (var i = 0; i < 20; i++)
            await ep.PostAsync([(byte)i], TestContext.Current.CancellationToken);
        await ep.StartListeningAsync(async (_, _) =>
        {
            await release.Task;
            return ProcessResult.Completed.Instance;
        }, TestContext.Current.CancellationToken);

        try
        {
            await WaitUntilAsync(async () => await ReadyMessageCountAsync() == 15);
            await Task.Delay(300, TestContext.Current.CancellationToken);
            Assert.Equal(15u, await ReadyMessageCountAsync());
        }
        finally
        {
            release.SetResult();   // or disposing the endpoint waits for the handler forever
        }
    }

    [Fact]
    public async Task BatchAckSizeAbovePrefetchCount_DoesNotStall()
    {
        RequireRabbitMq();
        var ep = CreateEndPoint(batchAckSize: 50, prefetchCount: 5);
        var handled = 0;

        for (var i = 0; i < 20; i++)
            await ep.PostAsync([(byte)i], TestContext.Current.CancellationToken);
        await ep.StartListeningAsync((_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.FromResult<ProcessResult>(ProcessResult.Completed.Instance);
        }, TestContext.Current.CancellationToken);

        await WaitUntilAsync(() => Volatile.Read(ref handled) == 20);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(65536)]
    public void PrefetchCount_OutOfRange_Throws(int prefetchCount)
    {
        var ex = Assert.Throws<InvalidOperationException>(() => new RabbitMqEndPoint("Rabbit",
            new RabbitMqSettings { PrefetchCount = prefetchCount }, new CapturingLogger<RabbitMqEndPoint>()));

        Assert.Contains("PrefetchCount", ex.Message);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void ReconnectDelaySeconds_BelowOne_Throws(int seconds)
    {
        // #218: 0 made the unlimited reconnect policy retry without any delay while the broker was down.
        var ex = Assert.Throws<InvalidOperationException>(() => new RabbitMqEndPoint("Rabbit",
            new RabbitMqSettings { ReadQueueName = "q", WriteQueueName = "q", ReconnectDelaySeconds = seconds }, new CapturingLogger<RabbitMqEndPoint>()));

        Assert.Contains("ReconnectDelaySeconds must be at least 1", ex.Message);
        Assert.Contains("'Rabbit'", ex.Message);
    }

    public static TheoryData<EndpointMode, string?, string?, string> MissingQueueNames => new()
    {
        { EndpointMode.ReadWrite, "q", null, "WriteQueueName" },
        { EndpointMode.ReadWrite, null, "q", "ReadQueueName" },
        { EndpointMode.WriteOnly, "q", " ", "WriteQueueName" },
        { EndpointMode.ReadOnly, "", "q", "ReadQueueName" },
    };

    [Theory]
    [MemberData(nameof(MissingQueueNames))]
    public void QueueName_TheModeNeeds_IsMissing_Throws(EndpointMode mode, string? readQueue, string? writeQueue, string missing)
    {
        // #215: an empty name made RabbitMQ declare a server-named queue, so posts vanished and the listener received nothing.
        var settings = new RabbitMqSettings { ReadQueueName = readQueue ?? "", WriteQueueName = writeQueue ?? "" };

        var ex = Assert.Throws<InvalidOperationException>(() => new RabbitMqEndPoint("Rabbit", settings, new CapturingLogger<RabbitMqEndPoint>(), mode));

        Assert.Contains(missing, ex.Message);
        Assert.Contains("'Rabbit'", ex.Message);
    }

    [Theory]
    [InlineData(EndpointMode.ReadOnly)]
    [InlineData(EndpointMode.WriteOnly)]
    public async Task QueueName_TheModeDoesNotUse_MayBeEmpty(EndpointMode mode)
    {
        var settings = new RabbitMqSettings
        {
            ReadQueueName = mode == EndpointMode.ReadOnly ? "q" : "",
            WriteQueueName = mode == EndpointMode.WriteOnly ? "q" : ""
        };

        await using var ep = new RabbitMqEndPoint("Rabbit", settings, new CapturingLogger<RabbitMqEndPoint>(), mode);

        Assert.Equal(mode, ep.Mode);
    }

    // --- Helpers ---

    /// <summary>An ack for an unknown tag makes the server close the channel, the same way its consumer timeout does.</summary>
    private static async Task CloseChannelFromServerAsync(RabbitMqEndPoint ep)
    {
        var channel = ep.ConsumeChannel!;
        await channel.BasicAckAsync(999_999, multiple: false, TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => !channel.IsOpen);
    }

    private static HttpClient ManagementClient()
    {
        var client = new HttpClient { BaseAddress = new Uri($"http://{Host}:15672/api/") };
        client.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
            "Basic", Convert.ToBase64String("guest:guest"u8.ToArray()));
        return client;
    }

    private static async Task CloseConnectionFromServerAsync(string connectionName)
    {
        using var client = ManagementClient();
        string? serverName = null;
        // The management API lists a new connection only after its next statistics update.
        await WaitUntilAsync(async () =>
        {
            using var json = System.Text.Json.JsonDocument.Parse(await client.GetStringAsync("connections", TestContext.Current.CancellationToken));
            serverName = json.RootElement.EnumerateArray()
                .Where(c => c.TryGetProperty("user_provided_name", out var n) && n.GetString() == connectionName)
                .Select(c => c.GetProperty("name").GetString())
                .FirstOrDefault();
            return serverName is not null;
        }, TimeSpan.FromSeconds(30));

        (await client.DeleteAsync($"connections/{Uri.EscapeDataString(serverName!)}", TestContext.Current.CancellationToken)).EnsureSuccessStatusCode();
    }

    private async Task<uint> ConsumerCountAsync()
    {
        await using var connection = await new ConnectionFactory { HostName = Host! }.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        return (await channel.QueueDeclarePassiveAsync(_queue, TestContext.Current.CancellationToken)).ConsumerCount;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PostBatch_ArrivesInOrder(bool durablePublish)
    {
        RequireRabbitMq();
        var ep = CreateEndPoint(durablePublish: durablePublish);
        var messages = Enumerable.Range(0, 2_000).Select(i => Encoding.UTF8.GetBytes(i.ToString())).ToList();

        await ep.PostBatchAsync(messages, TestContext.Current.CancellationToken);

        await using var connection = await new ConnectionFactory { HostName = Host! }.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        for (var i = 0; i < messages.Count; i++)
        {
            var received = await channel.BasicGetAsync(_queue, autoAck: true, TestContext.Current.CancellationToken);
            Assert.NotNull(received);
            Assert.Equal(i.ToString(), Encoding.UTF8.GetString(received.Body.Span));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Post_IsPersistent_UnlessDurablePublishIsOff(bool durablePublish)
    {
        RequireRabbitMq();
        var ep = CreateEndPoint(durablePublish: durablePublish);

        await ep.PostAsync("{}"u8.ToArray(), TestContext.Current.CancellationToken);

        await using var connection = await new ConnectionFactory { HostName = Host! }.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        var received = await channel.BasicGetAsync(_queue, autoAck: true, TestContext.Current.CancellationToken);
        Assert.NotNull(received);
        Assert.Equal(durablePublish, received.BasicProperties.Persistent);
    }

    // --- #272: RabbitMQ confirms a message to a queue that doesn't exist, unless it was published as mandatory ---

    private async Task DeleteQueueAsync()
    {
        await using var connection = await new ConnectionFactory { HostName = Host! }.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        await channel.QueueDeleteAsync(_queue, cancellationToken: TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Post_AfterTheQueueWasDeleted_DeclaresItAgain_AndArrives()
    {
        RequireRabbitMq();
        var logger = new CapturingLogger<RabbitMqEndPoint>();
        var ep = CreateEndPoint(logger);
        await ep.PostAsync("lost with the queue"u8.ToArray(), TestContext.Current.CancellationToken);
        await DeleteQueueAsync();

        await ep.PostAsync("first"u8.ToArray(), TestContext.Current.CancellationToken);
        await ep.PostAsync("second"u8.ToArray(), TestContext.Current.CancellationToken);

        Assert.Equal(["first", "second"], await GetAllAsync());
        var warning = Assert.Single(logger.Entries, e => e.Level >= LogLevel.Warning);   // the second post finds the queue
        Assert.Contains($"queue '{_queue}' does not exist any more", warning.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task PostBatch_AfterTheQueueWasDeleted_DeclaresItAgain_AndArrivesInOrder()
    {
        RequireRabbitMq();
        var logger = new CapturingLogger<RabbitMqEndPoint>();
        var ep = CreateEndPoint(logger);
        await ep.PostAsync("lost with the queue"u8.ToArray(), TestContext.Current.CancellationToken);
        await DeleteQueueAsync();
        var messages = Enumerable.Range(0, 200).Select(i => i.ToString()).ToList();

        await ep.PostBatchAsync([.. messages.Select(Encoding.UTF8.GetBytes)], TestContext.Current.CancellationToken);

        Assert.Equal(messages, await GetAllAsync());
        Assert.Single(logger.Entries, e => e.Level >= LogLevel.Warning);
    }

    /// <summary>The outbox removes a row when its send succeeded, so a send that lost the message lost it for good.</summary>
    [Fact]
    public async Task OutboxMessage_AfterTheQueueWasDeleted_Arrives()
    {
        RequireRabbitMq();
        var ct = TestContext.Current.CancellationToken;
        using var db = new SqliteTestDb.TempFile();
        await using var services = new ServiceCollection().BuildServiceProvider();
        await using var store = new SqliteOutboxStore(new SqliteOutboxSettings { ConnectionString = db.ConnectionString }, NullLogger<SqliteOutboxStore>.Instance);
        var ep = CreateEndPoint(new CapturingLogger<RabbitMqEndPoint>());
        var broker = TestBroker.Create(services);
        broker.AddEndpoint("Out", ep);
        await ep.PostAsync("lost with the queue"u8.ToArray(), ct);
        await using (var connection = await SqliteTestDb.OpenAsync(db.ConnectionString))
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            await new Core.Outbox.Outbox(broker, store).PostAsync("Out", new OutboxTests.OrderPlaced { OrderId = 272 }, transaction, ct);
            await transaction.CommitAsync(ct);
        }
        await DeleteQueueAsync();

        var dispatcher = new OutboxDispatcher(store, broker, new OutboxOptions(), NullLogger<OutboxDispatcher>.Instance);
        Assert.Equal(1, await dispatcher.DispatchBatchAsync(ct));

        Assert.Contains("272", Assert.Single(await GetAllAsync()), StringComparison.Ordinal);
    }

    // Guard: a post beside the first one must not use the new channel before its queue has been declared.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConcurrentFirstPosts_AllArriveInTheNewQueue(bool durablePublish)
    {
        RequireRabbitMq();
        var logger = new CapturingLogger<RabbitMqEndPoint>();
        var ep = CreateEndPoint(logger, durablePublish: durablePublish);
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var posts = Enumerable.Range(0, 50).Select(async i =>
        {
            await start.Task;
            await Task.Delay(i / 5, TestContext.Current.CancellationToken);
            await ep.PostAsync(Encoding.UTF8.GetBytes(i.ToString()), TestContext.Current.CancellationToken);
        }).ToList();

        start.SetResult();
        await Task.WhenAll(posts);

        await WaitUntilAsync(async () => await ReadyMessageCountAsync() == 50);
        Assert.DoesNotContain(logger.Entries, e => e.Level >= LogLevel.Warning);
    }

    private async Task<List<string>> GetAllAsync()
    {
        await using var connection = await new ConnectionFactory { HostName = Host! }.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        var bodies = new List<string>();
        while (await channel.BasicGetAsync(_queue, autoAck: true, TestContext.Current.CancellationToken) is { } received)
            bodies.Add(Encoding.UTF8.GetString(received.Body.Span));
        return bodies;
    }

    // --- #138: the builder's endpoints share connections ---

    [Fact]
    public async Task BuilderEndpoints_ShareOneConnectionRegistry_DirectEndpointsHaveTheirOwn()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .AddRabbitMqEndPoint("A", new RabbitMqSettings { ReadQueueName = "a", WriteQueueName = "a" })
            .AddRabbitMqEndPoint("B", new RabbitMqSettings { ReadQueueName = "b", WriteQueueName = "b" })
            .Build();
        await using var sp = services.BuildServiceProvider();

        var a = Assert.IsType<RabbitMqEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("A"));
        var b = Assert.IsType<RabbitMqEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("B"));

        Assert.Same(a.Connections, b.Connections);
        await using var direct = new RabbitMqEndPoint("C", new RabbitMqSettings { ReadQueueName = "c", WriteQueueName = "c" }, new CapturingLogger<RabbitMqEndPoint>());
        Assert.NotSame(a.Connections, direct.Connections);
    }

    [Fact]
    public void ConnectionKey_SeparatesBrokersAndRoles_AndHidesThePassword()
    {
        var settings = new RabbitMqSettings { HostName = "mq", Password = "s3cret" };

        var publish = RabbitMqConnections.Key(settings, RabbitMqConnectionRole.Publish);

        Assert.DoesNotContain("s3cret", publish);
        Assert.NotEqual(publish, RabbitMqConnections.Key(settings, RabbitMqConnectionRole.Consume));
        Assert.NotEqual(publish, RabbitMqConnections.Key(new RabbitMqSettings { HostName = "mq", Password = "other" }, RabbitMqConnectionRole.Publish));
        Assert.Equal(publish, RabbitMqConnections.Key(new RabbitMqSettings { HostName = "mq", Password = "s3cret", ReadQueueName = "x" }, RabbitMqConnectionRole.Publish));
    }

    [Fact]
    public async Task ClosedPublishChannel_IsDisposed_WhenItIsReplaced()
    {
        // #216: a closed publish channel was replaced and dropped without being disposed.
        RequireRabbitMq();
        var ep = CreateEndPoint();
        await ep.PostAsync("{}"u8.ToArray(), TestContext.Current.CancellationToken);
        var first = ep.PublishChannel!;

        await first.CloseAsync(TestContext.Current.CancellationToken);
        await ep.PostAsync("{}"u8.ToArray(), TestContext.Current.CancellationToken);

        Assert.NotSame(first, ep.PublishChannel);
        Assert.True(IsDisposed(first));
    }

    /// <summary>
    /// The client has no public way to tell a disposed channel from a closed one, so this reads its private flag. If an
    /// upgrade of RabbitMQ.Client renames it, this fails with the message below rather than passing silently.
    /// </summary>
    private static bool IsDisposed(IChannel channel)
    {
        var field = channel.GetType().GetField("_disposed", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        Assert.True(field is not null, $"{channel.GetType()} has no _disposed field any more: find another way to observe disposal.");
        return (bool)field.GetValue(channel)!;
    }

    [Fact]
    public async Task TwoEndpointsOnOneRegistry_PublishOnOneConnection_AndAreBothHealthy()
    {
        RequireRabbitMq();
        await using var connections = RabbitMqConnections.Shared(new CapturingLogger<RabbitMqConnections>());
        var settings = new RabbitMqSettings { HostName = Host!, ReadQueueName = _queue, WriteQueueName = _queue };
        await using var first = new RabbitMqEndPoint("First", settings, new CapturingLogger<RabbitMqEndPoint>(), EndpointMode.ReadWrite, connections);
        await using var second = new RabbitMqEndPoint("Second", settings, new CapturingLogger<RabbitMqEndPoint>(), EndpointMode.ReadWrite, connections);

        await first.PostAsync("{}"u8.ToArray(), TestContext.Current.CancellationToken);
        await second.PostAsync("{}"u8.ToArray(), TestContext.Current.CancellationToken);

        Assert.NotNull(first.PublishConnection);
        Assert.Same(first.PublishConnection, second.PublishConnection);
        Assert.Equal("NymBroker publish", first.PublishConnection!.ClientProvidedName);
        Assert.True((await first.HealthCheckAsync(TestContext.Current.CancellationToken)).IsHealthy);
        Assert.True((await second.HealthCheckAsync(TestContext.Current.CancellationToken)).IsHealthy);
        Assert.Equal(2u, await ReadyMessageCountAsync());

        await first.DisposeAsync();   // an endpoint on a shared registry leaves the connection open for the others
        Assert.True(second.PublishConnection!.IsOpen);
    }

    private static void RequireRabbitMq()
        => Assert.SkipUnless(!string.IsNullOrWhiteSpace(Host),
            $"Set {HostVariable} to run RabbitMQ integration tests (scripts/setup-rabbitmq.ps1).");

    private RabbitMqEndPoint CreateEndPoint(CapturingLogger<RabbitMqEndPoint>? logger = null, int? port = null, int batchAckSize = 1,
        int prefetchCount = 100, string name = "RabbitTest", bool durablePublish = true)
    {
        var settings = new RabbitMqSettings
        {
            HostName = port is null ? Host! : "127.0.0.1",
            Port = port ?? 5672,
            ReadQueueName = _queue,
            WriteQueueName = _queue,
            BatchAckSize = batchAckSize,
            PrefetchCount = prefetchCount,
            ReconnectDelaySeconds = 1,
            DurablePublish = durablePublish
        };
        var ep = new RabbitMqEndPoint(name, settings, logger ?? new CapturingLogger<RabbitMqEndPoint>());
        _endpoints.Add(ep);
        return ep;
    }

    private static int ReconnectWarnings(CapturingLogger<RabbitMqEndPoint> logger)
        => logger.Entries.Count(e => e.Level == LogLevel.Warning && e.Message.Contains("reconnecting"));

    private async Task<uint> ReadyMessageCountAsync()
    {
        await using var connection = await new ConnectionFactory { HostName = Host! }.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        return (await channel.QueueDeclarePassiveAsync(_queue, TestContext.Current.CancellationToken)).MessageCount;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? Timeout);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in time.");
            await Task.Delay(25, TestContext.Current.CancellationToken);
        }
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? Timeout);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in time.");
            await Task.Delay(100, TestContext.Current.CancellationToken);
        }
    }

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var ep in _endpoints)
            await ep.DisposeAsync();

        if (string.IsNullOrWhiteSpace(Host)) return;
        await using var connection = await new ConnectionFactory { HostName = Host }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeleteAsync(_queue);
    }
}
