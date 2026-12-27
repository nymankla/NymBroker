using System.Collections.Immutable;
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

        ValidateConfiguredEndpoints();
        ValidateHealthCheckEndpoints();
        ValidateSendLimitEndpoints();
        ValidatePayloadProtection();
        ValidateQueueMonitoring();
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

    /// <summary>
    /// Every endpoint of the loaded configuration must have been registered: File and Memory by the configuration itself,
    /// the others by their package's <c>With…()</c> call (or <see cref="RegisterEndpoint"/>). Otherwise a misspelt type or a missing <c>With…()</c> would drop
    /// the endpoint without an error.
    /// </summary>
    private void ValidateConfiguredEndpoints()
    {
        if (LoadedConfiguration is null) return;

        var missing = LoadedConfiguration.Endpoints
            .Where(ep => !_registrations.Endpoints.Contains(ep.Name, StringComparer.OrdinalIgnoreCase))
            .Select(ep => $"'{ep.Name}' (type '{ep.Type}')")
            .ToList();
        if (missing.Count > 0)
            throw new InvalidOperationException(
                $"The configuration declares endpoint(s) that nothing registered: {string.Join(", ", missing)}. " +
                "Call the endpoint package's With…() extension (e.g. WithSqlServer()) after loading the configuration, " +
                "or correct the endpoint's Type.");
    }

    private void ValidateHealthCheckEndpoints()
    {
        var unknownNonCritical = _registrations.HealthCheck.NonCriticalEndpoints
            .Where(n => !_registrations.Endpoints.Contains(n, StringComparer.OrdinalIgnoreCase))
            .ToList();
        if (unknownNonCritical.Count > 0)
            throw new InvalidOperationException(
                $"ConfigureHealthCheck marks unknown endpoint(s) as non-critical: {string.Join(", ", unknownNonCritical)}. " +
                "Register the endpoint, or remove it from NonCritical(...).");
    }

    private void ValidateSendLimitEndpoints()
    {
        var unknown = _registrations.SendLimits.Keys.Where(n => !_registrations.Endpoints.Contains(n, StringComparer.OrdinalIgnoreCase)).ToList();
        if (unknown.Count > 0)
            throw new InvalidOperationException(
                $"LimitSendsTo names unknown endpoint(s): {string.Join(", ", unknown)}. Register the endpoint, or remove the limit.");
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
