using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Npgsql;
using NymBroker.Core.Factory;
using NymBroker.Shared;

namespace NymBroker.Idempotency.Postgres;

public static class NymBrokerBuilderPostgresIdempotencyExtensions
{
    extension(NymBrokerBuilder builder)
    {
        // RS0026/RS0027: the overloads differ in a required parameter (Func<IServiceProvider, NpgsqlDataSource>), so calls are never ambiguous.
#pragma warning disable RS0026, RS0027
        /// <summary>
        /// Makes the broker an idempotent receiver backed by a PostgreSQL table. A hosted service deletes expired rows
        /// unless <see cref="PostgresIdempotencySettings.CleanupInterval"/> is zero. Every PostgreSQL endpoint and store the
        /// builder registers with the same connection string shares one data source, and so one connection pool (#138).
        /// </summary>
        public NymBrokerBuilder AddPostgresIdempotency(PostgresIdempotencySettings? settings = null)
        {
            var s = settings ?? new PostgresIdempotencySettings();
            s.Validate();
            return builder.AddPostgresIdempotency(s, PostgresDataSources.Shared(builder.Services, s.ConnectionString));
        }

        /// <summary>
        /// The PostgreSQL idempotent receiver on the application's own data source, for example
        /// <c>sp =&gt; sp.GetRequiredService&lt;NpgsqlDataSource&gt;()</c>; <c>ConnectionString</c> is not used.
        /// </summary>
        public NymBrokerBuilder AddPostgresIdempotency(PostgresIdempotencySettings settings,
            Func<IServiceProvider, NpgsqlDataSource> dataSource)
        {
            ArgumentNullException.ThrowIfNull(settings);
            ArgumentNullException.ThrowIfNull(dataSource);
            settings.ValidateWithoutConnectionString();

            builder.Services.RemoveAll<PostgresIdempotencySettings>();
            builder.Services.AddSingleton(settings);
            return builder.AddIdempotencyStore(
                sp => new PostgresIdempotencyStore(settings, sp.GetRequiredService<ILogger<PostgresIdempotencyStore>>(), dataSource(sp)),
                settings.CleanupInterval, settings.TableName);
        }
#pragma warning restore RS0026, RS0027
    }
}
