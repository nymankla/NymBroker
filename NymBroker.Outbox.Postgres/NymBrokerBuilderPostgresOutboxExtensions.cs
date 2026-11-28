using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Npgsql;
using NymBroker.Core.Factory;
using NymBroker.Core.Outbox;
using NymBroker.Shared;

namespace NymBroker.Outbox.Postgres;

public static class NymBrokerBuilderPostgresOutboxExtensions
{
    extension(NymBrokerBuilder builder)
    {
        // RS0026/RS0027: the overloads differ in a required parameter (Func<IServiceProvider, NpgsqlDataSource>), so calls are never ambiguous.
#pragma warning disable RS0026, RS0027
        /// <summary>
        /// Adds a transactional outbox in a PostgreSQL table: inject <see cref="IOutbox"/> and post in your
        /// <c>NpgsqlTransaction</c>; a hosted dispatcher sends the messages once the transaction commits.
        /// </summary>
        /// <param name="configure">Dispatcher options: poll interval, batch size, lease, retries.</param>
        public NymBrokerBuilder AddPostgresOutbox(PostgresOutboxSettings settings, Action<OutboxOptions>? configure = null)
        {
            ArgumentNullException.ThrowIfNull(settings);
            settings.Validate();
            return builder.AddPostgresOutbox(settings, PostgresDataSources.Shared(builder.Services, settings.ConnectionString), configure);
        }

        /// <summary>
        /// The PostgreSQL outbox on the application's own data source, for example
        /// <c>sp =&gt; sp.GetRequiredService&lt;NpgsqlDataSource&gt;()</c>; <c>ConnectionString</c> is not used. The dispatcher
        /// then shares the application's connection pool.
        /// </summary>
        public NymBrokerBuilder AddPostgresOutbox(PostgresOutboxSettings settings,
            Func<IServiceProvider, NpgsqlDataSource> dataSource, Action<OutboxOptions>? configure = null)
        {
            ArgumentNullException.ThrowIfNull(settings);
            ArgumentNullException.ThrowIfNull(dataSource);
            settings.ValidateWithoutConnectionString();

            builder.Services.RemoveAll<PostgresOutboxSettings>();
            builder.Services.AddSingleton(settings);
            return builder.AddOutboxStore(
                sp => new PostgresOutboxStore(settings, sp.GetRequiredService<ILogger<PostgresOutboxStore>>(), dataSource(sp)), configure);
        }
#pragma warning restore RS0026, RS0027
    }
}
