using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;

namespace NymBroker.Endpoint.AzureServiceBus;

public static class NymBrokerBuilderAzureServiceBusExtensions
{
    extension(NymBrokerBuilder builder)
    {
        /// <summary>
        /// Registers an Azure Service Bus endpoint. The endpoints the builder registers share one <c>ServiceBusClient</c> (one
        /// AMQP connection) per connection string, or per namespace and credential instance (#138).
        /// </summary>
        public NymBrokerBuilder AddAzureServiceBusEndPoint(string name, AzureServiceBusSettings settings,
            EndpointMode mode = EndpointMode.ReadWrite)
        {
            settings.Validate(name);   // fail at registration, not at first resolve
            builder.Services.TryAddSingleton<ServiceBusClients>();
            builder.Services.AddKeyedSingleton<IEndPoint>(name,
                (sp, _) => new AzureServiceBusEndPoint(name, settings, sp.GetRequiredService<ILogger<AzureServiceBusEndPoint>>(), mode,
                    sp.GetRequiredService<ServiceBusClients>()));
            builder.RegisterEndpoint(name);
            return builder;
        }

        /// <summary>
        /// Processes any <c>"Type": "AzureServiceBus"</c> endpoints from a previously loaded configuration file.
        /// Call after <c>LoadConfiguration()</c> or <c>ApplyConfiguration()</c>. Config entries use <c>connectionString</c>; to authenticate with a
        /// <c>TokenCredential</c>, register the endpoint in code with <see cref="AddAzureServiceBusEndPoint"/> instead.
        /// </summary>
        public NymBrokerBuilder WithAzureServiceBus()
            => builder.AddConfiguredEndPoints(AzureServiceBusEndPointType.AzureServiceBus,
                ep => builder.AddAzureServiceBusEndPoint(ep.Name, ep.GetSettings(AzureServiceBusJsonContext.Default.AzureServiceBusSettings), ep.Mode));
    }
}
