using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Shared;

namespace NymBroker.Endpoint.SqlServer;

public static class NymBrokerBuilderSqlServerExtensions
{
    extension(NymBrokerBuilder builder)
    {
        public NymBrokerBuilder AddSqlServerEndPoint(string name, SqlServerSettings? settings = null,
            EndpointMode mode = EndpointMode.ReadWrite)
        {
            var s = settings ?? new SqlServerSettings();
            QueueConnectionString.Require("SQL Server", name, s.ConnectionString);   // fail at registration, not at first poll
            builder.Services.AddKeyedSingleton<IEndPoint>(name,
                (sp, _) => new SqlServerEndPoint(name, s, sp.GetRequiredService<ILogger<SqlServerEndPoint>>(), mode));
            builder.RegisterEndpoint(name);
            return builder;
        }

        /// <summary>
        /// Processes any <c>"Type": "SqlServer"</c> endpoints from a previously loaded configuration file.
        /// Call after <c>LoadConfiguration()</c> or <c>ApplyConfiguration()</c>.
        /// </summary>
        public NymBrokerBuilder WithSqlServer()
            => builder.AddConfiguredEndPoints(SqlServerEndPointType.SqlServer,
                ep => builder.AddSqlServerEndPoint(ep.Name, ep.GetSettings(SqlServerJsonContext.Default.SqlServerSettings), ep.Mode));
    }
}
