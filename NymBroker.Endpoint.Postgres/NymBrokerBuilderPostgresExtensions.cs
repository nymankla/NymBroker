using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Shared;

namespace NymBroker.Endpoint.Postgres;

public static class NymBrokerBuilderPostgresExtensions
{
    extension(NymBrokerBuilder builder)
    {
        // RS0026: the overloads differ in a required parameter (Func<IServiceProvider, NpgsqlDataSource>), so calls are never ambiguous.
#pragma warning disable RS0026
        /// <summary>
        /// Registers a PostgreSQL queue endpoint. Every PostgreSQL endpoint and store the builder registers with the same
        /// connection string shares one <see cref="NpgsqlDataSource"/>, and so one connection pool (#138).
        /// </summary>
        public NymBrokerBuilder AddPostgresEndPoint(string name, PostgresSettings? settings = null,
            EndpointMode mode = EndpointMode.ReadWrite)
        {
            var s = settings ?? new PostgresSettings();
            QueueConnectionString.Require("PostgreSQL", name, s.ConnectionString);   // the data-source overload doesn't use it
            return builder.AddPostgresEndPoint(name, s, PostgresDataSources.Shared(builder.Services, s.ConnectionString), mode);
        }

        /// <summary>
        /// Registers a PostgreSQL queue endpoint on the application's own data source, for example
        /// <c>sp =&gt; sp.GetRequiredService&lt;NpgsqlDataSource&gt;()</c> after <c>AddNpgsqlDataSource</c>, so the endpoint shares
        /// the application's connection pool. The endpoint does not dispose it; <see cref="PostgresSettings.ConnectionString"/>
        /// is not used.
        /// </summary>
        public NymBrokerBuilder AddPostgresEndPoint(string name, PostgresSettings settings, Func<IServiceProvider, NpgsqlDataSource> dataSource,
            EndpointMode mode = EndpointMode.ReadWrite)
        {
            ArgumentNullException.ThrowIfNull(settings);
            ArgumentNullException.ThrowIfNull(dataSource);
            PostgresQueueSql.ValidateTableNameLength(settings.TableName);   // at registration, not first at resolve
            builder.Services.AddKeyedSingleton<IEndPoint>(name,
                (sp, _) => new PostgresEndPoint(name, settings, sp.GetRequiredService<ILogger<PostgresEndPoint>>(), mode, dataSource(sp)));
            builder.RegisterEndpoint(name);
            return builder;
        }
#pragma warning restore RS0026

        public NymBrokerBuilder WithPostgres()
            => builder.AddConfiguredEndPoints(PostgresEndPointType.Postgres,
                ep => builder.AddPostgresEndPoint(ep.Name, ep.GetSettings(PostgresJsonContext.Default.PostgresSettings), ep.Mode));
    }
}
