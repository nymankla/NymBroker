using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Shared;

namespace NymBroker.Endpoint.Sqlite;

public static class NymBrokerBuilderSqliteExtensions
{
    extension(NymBrokerBuilder builder)
    {
        public NymBrokerBuilder AddSqliteEndPoint(string name, SqliteSettings? settings = null,
            EndpointMode mode = EndpointMode.ReadWrite)
        {
            var s = settings ?? new SqliteSettings();
            QueueConnectionString.Require("SQLite", name, s.ConnectionString);   // fail at registration, not at first use
            builder.Services.AddKeyedSingleton<IEndPoint>(name,
                (sp, _) => new SqliteEndPoint(name, s, sp.GetRequiredService<ILogger<SqliteEndPoint>>(), mode));
            builder.RegisterEndpoint(name);
            return builder;
        }

        /// <summary>
        /// Registers the SQLite endpoints of a previously loaded configuration: entries of type <c>"Sqlite"</c> and of the
        /// earlier name <c>"Sql"</c> (<see cref="SqliteEndPointType"/>). Call after <c>LoadConfiguration()</c> or
        /// <c>ApplyConfiguration()</c>.
        /// </summary>
        public NymBrokerBuilder WithSqlite()
            => builder
                .AddConfiguredEndPoints(SqliteEndPointType.Sqlite, ep => builder.AddConfiguredSqliteEndPoint(ep))
                .AddConfiguredEndPoints(SqliteEndPointType.Sql, ep => builder.AddConfiguredSqliteEndPoint(ep));

        /// <summary>The earlier name of <see cref="WithSqlite"/>: registers the same <c>"Sqlite"</c> and <c>"Sql"</c> entries.</summary>
        [Obsolete("Use WithSqlite(). It registers the same entries; \"WithSql\" reads like SQL Server.")]
        public NymBrokerBuilder WithSql() => builder.WithSqlite();

        private NymBrokerBuilder AddConfiguredSqliteEndPoint(EndPointConfiguration ep)
            => builder.AddSqliteEndPoint(ep.Name, ep.GetSettings(SqliteJsonContext.Default.SqliteSettings), ep.Mode);
    }
}
