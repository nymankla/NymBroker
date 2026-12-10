using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Endpoint.MySql;
using NymBroker.Endpoint.Postgres;
using NymBroker.Endpoint.Sqlite;
using NymBroker.Endpoint.SqlServer;
using NymBroker.Idempotency.MySql;
using NymBroker.Idempotency.SqlServer;
using NymBroker.Outbox.MySql;
using NymBroker.Outbox.SqlServer;
using NymBroker.Scheduling.MySql;
using NymBroker.Scheduling.SqlServer;

namespace NymBroker.Tests;

/// <summary>
/// No connection string has a default (#154): a missing one fails at registration with a clear error instead of reaching a
/// local development server with its admin credentials.
/// </summary>
public sealed class ConnectionStringRequiredTests
{
    private static NymBrokerBuilder NewBuilder() => new ServiceCollection().AddLogging().AddNymBroker();

    private static void AssertRequired(Action register, string endpointName)
    {
        var ex = Assert.Throws<ArgumentException>(register);
        Assert.Contains("ConnectionString is required", ex.Message);
        Assert.Contains($"'{endpointName}'", ex.Message);
    }

    // --- Endpoints: registration ---

    [Fact]
    public void AddEndPoint_WithoutConnectionString_Throws()
    {
        AssertRequired(() => NewBuilder().AddSqlServerEndPoint("Mssql", new SqlServerSettings()), "Mssql");
        AssertRequired(() => NewBuilder().AddMySqlEndPoint("My", new MySqlSettings()), "My");
        AssertRequired(() => NewBuilder().AddPostgresEndPoint("Pg", new PostgresSettings()), "Pg");
        AssertRequired(() => NewBuilder().AddSqliteEndPoint("Lite", new SqliteSettings()), "Lite");
    }

    [Fact]
    public void AddEndPoint_WithoutSettings_Throws()
    {
        AssertRequired(() => NewBuilder().AddSqlServerEndPoint("Mssql"), "Mssql");
        AssertRequired(() => NewBuilder().AddMySqlEndPoint("My"), "My");
        AssertRequired(() => NewBuilder().AddPostgresEndPoint("Pg"), "Pg");
        AssertRequired(() => NewBuilder().AddSqliteEndPoint("Lite"), "Lite");   // used messages.db in the working directory
    }

    [Fact]
    public void AddEndPoint_WhiteSpaceConnectionString_Throws()
        => AssertRequired(() => NewBuilder().AddSqlServerEndPoint("Mssql", new SqlServerSettings { ConnectionString = "  " }), "Mssql");

    [Fact]
    public void ConfiguredEndPoint_WithoutConnectionString_ThrowsAtRegistration()
    {
        var config = new BrokerConfiguration
        {
            Endpoints = [new EndPointConfiguration { Name = "Orders", Type = "SqlServer", Config = JsonSerializer.SerializeToElement(new { tableName = "dbo.orders" }) }]
        };

        AssertRequired(() => NewBuilder().ApplyConfiguration(config).WithSqlServer(), "Orders");
    }

    [Fact]
    public async Task PostgresDataSourceOverload_DoesNotNeedAConnectionString()
    {
        var services = new ServiceCollection().AddLogging();
        await using var dataSource = NpgsqlDataSource.Create(PlaceholderConnectionStrings.Postgres);
        services.AddNymBroker().AddPostgresEndPoint("Pg", new PostgresSettings { AutoCreateTable = false }, _ => dataSource).Build();
        await using var sp = services.BuildServiceProvider();

        Assert.IsType<PostgresEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Pg"));
    }

    // --- Endpoints: constructed directly ---

    [Fact]
    public void EndPointConstructor_WithoutConnectionString_Throws()
    {
        AssertRequired(() => _ = new SqlServerEndPoint("Mssql", new SqlServerSettings(), NullLogger<SqlServerEndPoint>.Instance), "Mssql");
        AssertRequired(() => _ = new MySqlEndPoint("My", new MySqlSettings(), NullLogger<MySqlEndPoint>.Instance), "My");
        AssertRequired(() => _ = new PostgresEndPoint("Pg", new PostgresSettings(), NullLogger<PostgresEndPoint>.Instance), "Pg");
        AssertRequired(() => _ = new SqliteEndPoint("Lite", new SqliteSettings(), NullLogger<SqliteEndPoint>.Instance), "Lite");
    }

    // --- Stores whose default changed ---

    [Fact]
    public void StoreSettings_WithoutConnectionString_FailValidation()
    {
        Assert.Throws<ArgumentException>(new SqlServerIdempotencySettings().Validate);
        Assert.Throws<ArgumentException>(new MySqlIdempotencySettings().Validate);
        Assert.Throws<ArgumentException>(new SqlServerScheduleStoreSettings().Validate);
        Assert.Throws<ArgumentException>(new MySqlScheduleStoreSettings().Validate);
        Assert.Throws<ArgumentException>(new SqlServerOutboxSettings().Validate);
        Assert.Throws<ArgumentException>(new MySqlOutboxSettings().Validate);
    }

    [Fact]
    public void AddStore_WithoutSettings_Throws()
    {
        Assert.Throws<ArgumentException>(() => NewBuilder().AddSqlServerIdempotency(new SqlServerIdempotencySettings()));
        Assert.Throws<ArgumentException>(() => NewBuilder().AddMySqlIdempotency(new MySqlIdempotencySettings()));
        Assert.Throws<ArgumentException>(() => NewBuilder().AddSqlServerScheduleStore());
        Assert.Throws<ArgumentException>(() => NewBuilder().AddMySqlScheduleStore());
        Assert.Throws<ArgumentException>(() => NewBuilder().AddSqlServerOutbox());
        Assert.Throws<ArgumentException>(() => NewBuilder().AddMySqlOutbox());
    }

    // --- Guard for new packages ---

    /// <summary>Every NymBroker settings type with a connection string leaves it empty, so no package ships a development default.</summary>
    [Fact]
    public void NoSettingsType_HasADefaultConnectionString()
    {
        var settingsTypes = NymBrokerAssemblies()
            .SelectMany(a => a.GetExportedTypes())
            .Where(t => t is { IsClass: true, IsAbstract: false } && t.GetConstructor(Type.EmptyTypes) is not null)
            .Select(t => (Type: t, Property: t.GetProperty("ConnectionString", BindingFlags.Public | BindingFlags.Instance)))
            .Where(x => x.Property?.PropertyType == typeof(string))
            .ToList();

        // Endpoints and the idempotency, schedule and outbox stores of four databases, plus Service Bus.
        Assert.True(settingsTypes.Count >= 17, $"Found only {settingsTypes.Count} settings types; are the package assemblies loaded?");
        var withDefault = settingsTypes
            .Where(x => !string.IsNullOrEmpty((string?)x.Property!.GetValue(Activator.CreateInstance(x.Type))))
            .Select(x => x.Type.FullName)
            .ToList();
        Assert.Empty(withDefault);
    }

    private static IEnumerable<Assembly> NymBrokerAssemblies()
        => Directory.EnumerateFiles(AppContext.BaseDirectory, "NymBroker.*.dll")
            .Where(f => !Path.GetFileName(f).StartsWith("NymBroker.Tests", StringComparison.Ordinal))
            .Select(f => Assembly.Load(AssemblyName.GetAssemblyName(f)));
}
