using NymBroker.Core.Aggregator;
using NymBroker.Core.DI;
using NymBroker.Core.Idempotency;
using NymBroker.Core.Impl;
using NymBroker.Core.PubSub;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace NymBroker.Core.Factory;

public sealed partial class NymBrokerBuilder
{
    public void Build()
    {
        if (_built)
            throw new InvalidOperationException("NymBrokerBuilder.Build() can only be called once.");

        new BuildValidator(_registrations, LoadedConfiguration).Validate();
        _built = true;

        RegisterCoreServices(_services, _registrations.JsonContexts);

        // Snapshot the builder state now: the factory runs later, when the container first resolves the broker.
        _services.AddSingleton<NymBrokerImpl>(new BrokerBlueprint(_registrations).CreateBroker);

        _services.AddSingleton<INymBroker>(sp => sp.GetRequiredService<NymBrokerImpl>());
        _services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, NymBrokerHostedService>());

        // After the broker's hosted service: the host starts them in order and stops them in reverse.
        if (_registrations.Outbox)
            _services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, Outbox.OutboxDispatcher>());
        if (_registrations.QueueMonitoring is not null)
            _services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, QueueMonitorService>());
    }

    private static void RegisterCoreServices(IServiceCollection services, IEnumerable<System.Text.Json.Serialization.JsonSerializerContext> jsonContexts)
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
}
