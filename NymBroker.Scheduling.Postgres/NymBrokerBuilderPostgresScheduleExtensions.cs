using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Npgsql;
using NymBroker.Core.Factory;
using NymBroker.Shared;

namespace NymBroker.Scheduling.Postgres;

public static class NymBrokerBuilderPostgresScheduleExtensions
{
    extension(NymBrokerBuilder builder)
    {
        // RS0026/RS0027: the overloads differ in a required parameter (Func<IServiceProvider, NpgsqlDataSource>), so calls are never ambiguous.
#pragma warning disable RS0026, RS0027
        /// <summary>
        /// Named scheduled actions record their runs in a PostgreSQL table shared by every instance that uses it: each
        /// occurrence runs on one instance only, and a run missed while all instances were down can be caught up
        /// (<c>MissedRuns = MissedRunPolicy.RunOnce</c>). Every PostgreSQL endpoint and store the
        /// builder registers with the same connection string shares one data source, and so one connection pool (#138).
        /// </summary>
        public NymBrokerBuilder AddPostgresScheduleStore(PostgresScheduleStoreSettings? settings = null)
        {
            var s = settings ?? new PostgresScheduleStoreSettings();
            s.Validate();
            return builder.AddPostgresScheduleStore(s, PostgresDataSources.Shared(builder.Services, s.ConnectionString));
        }

        /// <summary>
        /// The PostgreSQL schedule store on the application's own data source, for example
        /// <c>sp =&gt; sp.GetRequiredService&lt;NpgsqlDataSource&gt;()</c>; <c>ConnectionString</c> is not used.
        /// </summary>
        public NymBrokerBuilder AddPostgresScheduleStore(PostgresScheduleStoreSettings settings,
            Func<IServiceProvider, NpgsqlDataSource> dataSource)
        {
            ArgumentNullException.ThrowIfNull(settings);
            ArgumentNullException.ThrowIfNull(dataSource);
            settings.ValidateWithoutConnectionString();

            builder.Services.RemoveAll<PostgresScheduleStoreSettings>();
            builder.Services.AddSingleton(settings);
            builder.Services.RemoveAll<PostgresScheduleStore>();
            builder.Services.AddSingleton(sp => new PostgresScheduleStore(settings, sp.GetRequiredService<ILogger<PostgresScheduleStore>>(), dataSource(sp)));
            return builder.AddScheduleStore(sp => sp.GetRequiredService<PostgresScheduleStore>());
        }
#pragma warning restore RS0026, RS0027
    }
}
