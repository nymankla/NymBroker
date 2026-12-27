using System.Text.Json.Serialization;
using NymBroker.Core.Aggregator;
using NymBroker.Core.DI;
using NymBroker.Core.Idempotency;
using NymBroker.Core.Impl;
using NymBroker.Core.Outbox;
using NymBroker.Core.PubSub;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace NymBroker.Core.Factory;

/// <summary>What <see cref="NymBrokerBuilder"/> registers in the service collection for the broker itself and its stores.</summary>
internal static class BrokerServices
{
    /// <summary>Registers the broker, configured from a copy of <paramref name="registrations"/> as they are now, and its hosted services.</summary>
    public static void AddBroker(IServiceCollection services, BrokerRegistrations registrations)
    {
        AddCore(services, registrations.JsonContexts);

        // Copy the registrations now: the factory runs later, when the container first resolves the broker.
        services.AddSingleton<NymBrokerImpl>(new BrokerBlueprint(registrations).CreateBroker);
        services.AddSingleton<INymBroker>(sp => sp.GetRequiredService<NymBrokerImpl>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, NymBrokerHostedService>());

        // After the broker's hosted service: the host starts them in order and stops them in reverse.
        if (registrations.Outbox)
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, OutboxDispatcher>());
        if (registrations.QueueMonitoring is not null)
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, QueueMonitorService>());
    }

    private static void AddCore(IServiceCollection services, IEnumerable<JsonSerializerContext> jsonContexts)
    {
        services.AddSingleton(new MessageSerializerJson(jsonContexts));
        services.AddSingleton<IMessageSerializer>(sp => sp.GetRequiredService<MessageSerializerJson>());
        services.AddSingleton<IAggregator, AggregatorImpl>();
        services.AddSingleton<ISplitter, SplitterImpl>();
        // TryAdd: an ICompressor the app registered before AddNymBroker (e.g. BrotliCompressor) wins.
        services.TryAddSingleton<ICompressor, ZstandardCompressor>();
        services.AddSingleton<MessageTypeRegistry>();
        services.AddSingleton<ConsumerDispatcher>();
        services.AddSingleton<SubscriberDispatcher>();
        services.TryAddSingleton<IInbox, Inbox>();
    }

    /// <summary>Registers a singleton in place of any earlier registration: there is one per broker, and the last call wins.</summary>
    public static void Replace<TService>(IServiceCollection services, Func<IServiceProvider, TService> factory) where TService : class
    {
        services.RemoveAll<TService>();
        services.AddSingleton(factory);
    }

    /// <summary>
    /// Registers the service that deletes the expired entries of <typeparamref name="TStore"/>, in place of an earlier one
    /// for the same store type. None when <paramref name="interval"/> is not positive.
    /// </summary>
    public static void ReplaceCleanup<TStore>(IServiceCollection services, TimeSpan interval, string tableName) where TStore : class, IExpiringIdempotencyStore
    {
        services.RemoveAll<IdempotencyCleanupOptions<TStore>>();
        for (var i = services.Count - 1; i >= 0; i--)
        {
            if (services[i].ServiceType == typeof(IHostedService) && services[i].ImplementationType == typeof(IdempotencyCleanupService<TStore>))
                services.RemoveAt(i);
        }

        if (interval <= TimeSpan.Zero) return;
        services.AddSingleton(new IdempotencyCleanupOptions<TStore>(interval, tableName));
        services.AddSingleton<IHostedService, IdempotencyCleanupService<TStore>>();
    }
}
