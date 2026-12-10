using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace NymBroker.Endpoint.RabbitMq;

public static class NymBrokerBuilderRabbitMqExtensions
{
    extension(NymBrokerBuilder builder)
    {
        /// <summary>
        /// Registers a RabbitMQ endpoint. The endpoints the builder registers share one publishing and one consuming
        /// connection per broker (#138), named <c>NymBroker publish</c> and <c>NymBroker consume</c>; each endpoint has its own
        /// channels on them.
        /// </summary>
        public NymBrokerBuilder AddRabbitMqEndPoint(string name, RabbitMqSettings? settings = null,
            EndpointMode mode = EndpointMode.ReadWrite)
        {
            var s = settings ?? new RabbitMqSettings();
            builder.Services.TryAddSingleton(sp => RabbitMqConnections.Shared(sp.GetRequiredService<ILogger<RabbitMqConnections>>()));
            builder.Services.AddKeyedSingleton<IEndPoint>(name,
                (sp, _) => new RabbitMqEndPoint(name, s, sp.GetRequiredService<ILogger<RabbitMqEndPoint>>(), mode,
                    sp.GetRequiredService<RabbitMqConnections>()));
            builder.RegisterEndpoint(name);
            return builder;
        }

        /// <summary>
        /// Processes any RabbitMq endpoints from a previously loaded configuration file.
        /// Call after <c>LoadConfiguration()</c> or <c>ApplyConfiguration()</c>:
        /// <code>
        ///   services.AddNymBroker()
        ///       .LoadConfiguration("queuesettings.json")
        ///       .WithRabbitMq()
        ///       .Build();
        /// </code>
        /// </summary>
        public NymBrokerBuilder WithRabbitMq()
            => builder.AddConfiguredEndPoints(RabbitMqEndPointType.RabbitMq,
                ep => builder.AddRabbitMqEndPoint(ep.Name, ep.GetSettings(RabbitMqJsonContext.Default.RabbitMqSettings), ep.Mode));
    }
}
