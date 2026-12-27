using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Factory;
using NymBroker.Core.Idempotency;
using NymBroker.Core.Outbox;
using NymBroker.Core.Splitter;
using NymBroker.Idempotency.Sqlite;

namespace NymBroker.Tests;

/// <summary>What the builder registers in the service collection (#286).</summary>
public sealed class BrokerServicesTests
{
    private readonly ServiceCollection _services = [];

    private IEnumerable<Type?> HostedServices => _services.Where(d => d.ServiceType == typeof(IHostedService)).Select(d => d.ImplementationType);

    // The host starts them in this order and stops them in reverse: neither may run without the broker.
    [Fact]
    public void OutboxDispatcherAndQueueMonitor_ComeAfterTheBroker()
    {
        BrokerServices.AddBroker(_services, new BrokerRegistrations(_services) { Outbox = true, QueueMonitoring = new QueueMonitoringOptions() });

        Assert.Equal([typeof(NymBrokerHostedService), typeof(OutboxDispatcher), typeof(QueueMonitorService)], HostedServices);
    }

    [Fact]
    public void WithoutOutboxAndMonitoring_OnlyTheBrokerIsHosted()
    {
        BrokerServices.AddBroker(_services, new BrokerRegistrations(_services));

        Assert.Equal([typeof(NymBrokerHostedService)], HostedServices);
    }

    [Fact]
    public void Compressor_RegisteredByTheApplication_IsKept()
    {
        _services.AddSingleton<ICompressor, BrotliCompressor>();

        BrokerServices.AddBroker(_services, new BrokerRegistrations(_services));

        Assert.Equal(typeof(BrotliCompressor), Assert.Single(_services, d => d.ServiceType == typeof(ICompressor)).ImplementationType);
    }

    [Fact]
    public void Replace_TheLastRegistrationWins()
    {
        var (first, second) = (new InMemoryIdempotencyStore(TimeSpan.FromHours(1)), new InMemoryIdempotencyStore(TimeSpan.FromHours(1)));
        BrokerServices.Replace<IIdempotencyStore>(_services, _ => first);
        BrokerServices.Replace<IIdempotencyStore>(_services, _ => second);

        using var provider = _services.BuildServiceProvider();
        Assert.Same(second, Assert.Single(provider.GetServices<IIdempotencyStore>()));
    }

    [Fact]
    public void ReplaceCleanup_LeavesOneServicePerStoreType_WithTheLastSettings()
    {
        BrokerServices.ReplaceCleanup<SqliteIdempotencyStore>(_services, TimeSpan.FromMinutes(1), "first");
        BrokerServices.ReplaceCleanup<SqliteIdempotencyStore>(_services, TimeSpan.FromMinutes(2), "second");

        Assert.Equal([typeof(IdempotencyCleanupService<SqliteIdempotencyStore>)], HostedServices);
        using var provider = _services.BuildServiceProvider();
        Assert.Equal(new IdempotencyCleanupOptions<SqliteIdempotencyStore>(TimeSpan.FromMinutes(2), "second"),
            Assert.Single(provider.GetServices<IdempotencyCleanupOptions<SqliteIdempotencyStore>>()));
    }

    [Fact]
    public void ReplaceCleanup_WithoutAnInterval_RemovesTheEarlierService()
    {
        BrokerServices.ReplaceCleanup<SqliteIdempotencyStore>(_services, TimeSpan.FromMinutes(1), "first");
        BrokerServices.ReplaceCleanup<SqliteIdempotencyStore>(_services, TimeSpan.Zero, "second");

        Assert.Empty(_services);
    }
}
