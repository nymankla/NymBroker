using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Endpoint.Postgres;
using NymBroker.Idempotency.Postgres;
using NymBroker.Outbox.Postgres;
using NymBroker.Scheduling.Postgres;

namespace NymBroker.Tests;

/// <summary>
/// #138: every PostgreSQL endpoint and store the builder registers with one connection string shares one
/// <see cref="NpgsqlDataSource"/> (one connection pool). Creating a data source does not connect, so no server is needed.
/// </summary>
public sealed class PostgresDataSourceSharingTests
{
    private const string Main = "Host=db.example;Database=app;Username=app;Password=secret";
    private const string Other = "Host=db.example;Database=audit;Username=app;Password=secret";

    [Fact]
    public async Task EndpointsAndStoresOnOneConnectionString_ShareOneDataSource()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .AddPostgresEndPoint("Orders", new PostgresSettings { ConnectionString = Main, TableName = "orders" })
            .AddPostgresEndPoint("Invoices", new PostgresSettings { ConnectionString = Main, TableName = "invoices" })
            .AddPostgresEndPoint("Audit", new PostgresSettings { ConnectionString = Other, TableName = "audit" })
            .AddPostgresIdempotency(new PostgresIdempotencySettings { ConnectionString = Main })
            .AddPostgresOutbox(new PostgresOutboxSettings { ConnectionString = Main })
            .AddPostgresScheduleStore(new PostgresScheduleStoreSettings { ConnectionString = Main })
            .Build();
        await using var sp = services.BuildServiceProvider();

        var orders = Endpoint(sp, "Orders").DataSource;

        Assert.Same(orders, Endpoint(sp, "Invoices").DataSource);
        Assert.Same(orders, sp.GetRequiredService<PostgresIdempotencyStore>().DataSource);
        Assert.Same(orders, sp.GetRequiredService<PostgresOutboxStore>().DataSource);
        Assert.Same(orders, sp.GetRequiredService<PostgresScheduleStore>().DataSource);
        Assert.NotSame(orders, Endpoint(sp, "Audit").DataSource);
    }

    [Fact]
    public async Task ApplicationsOwnDataSource_IsUsed_AndNotDisposedByTheEndpoint()
    {
        await using var own = NpgsqlDataSource.Create(Main);
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .AddPostgresEndPoint("Orders", new PostgresSettings { TableName = "orders" }, _ => own)
            .AddPostgresIdempotency(new PostgresIdempotencySettings(), _ => own)   // no ConnectionString needed
            .Build();

        await using (var sp = services.BuildServiceProvider())
        {
            Assert.Same(own, Endpoint(sp, "Orders").DataSource);
            Assert.Same(own, sp.GetRequiredService<PostgresIdempotencyStore>().DataSource);
        }

        // Disposing the container disposed the endpoint and the store, but not the application's data source.
        await using var connection = own.CreateConnection();
        Assert.NotNull(connection);
    }

    // --- #196: a value the connection string sets is kept ---

    [Theory]
    [InlineData("Max Auto Prepare=0", 0, 2)]
    [InlineData("MaxAutoPrepare=0", 0, 2)]
    [InlineData("max auto prepare=5;Auto Prepare Min Usages=7", 5, 7)]
    [InlineData("", 32, 2)]
    public async Task AutoPrepareSettingsInTheConnectionString_AreKept_OtherwiseTurnedOn(
        string autoPrepare, int maxAutoPrepare, int minUsages)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .AddPostgresEndPoint("Orders", new PostgresSettings { ConnectionString = $"{Main};{autoPrepare}", TableName = "orders" })
            .Build();
        await using var sp = services.BuildServiceProvider();

        var used = new NpgsqlConnectionStringBuilder(Endpoint(sp, "Orders").DataSource.ConnectionString);

        Assert.Equal(maxAutoPrepare, used.MaxAutoPrepare);
        Assert.Equal(minUsages, used.AutoPrepareMinUsages);
    }

    [Fact]
    public async Task EndpointsOwnDataSource_KeepsTheConnectionStringsAutoPrepare()
    {
        await using var endpoint = new PostgresEndPoint("Orders",
            new PostgresSettings { ConnectionString = $"{Main};Max Auto Prepare=0", TableName = "orders" },
            Microsoft.Extensions.Logging.Abstractions.NullLogger<PostgresEndPoint>.Instance);

        Assert.Equal(0, new NpgsqlConnectionStringBuilder(endpoint.DataSource.ConnectionString).MaxAutoPrepare);
    }

    private static PostgresEndPoint Endpoint(IServiceProvider sp, string name)
        => Assert.IsType<PostgresEndPoint>(sp.GetRequiredKeyedService<IEndPoint>(name));
}
