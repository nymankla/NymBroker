using System.Text;
using NymBroker.Core.Consume;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Factory;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Core;
using NymBroker.Core.Message;
using NymBroker.Core.Splitter;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using NymBroker.Endpoint.Postgres;
using NymBroker.Endpoint.RabbitMq;
using NymBroker.Endpoint.Sqlite;
using NymBroker.Endpoint.SqlServer;

namespace NymBroker.Tests;

public sealed class BuilderConfigurationTests
{
    // --- AddConsumer guard ---

    // Implements the marker IMessageConsumer but NOT the generic IConsume<T>,
    // so the runtime guard in AddConsumer should throw.
    private sealed class NoConsumeInterfaceConsumer : IMessageConsumer
    {
    }

    [Fact]
    public void AddConsumer_ThrowsInvalidOperationException_WhenTypeDoesNotImplementIConsumeT()
    {
        var services = new ServiceCollection();
        var builder = services.AddNymBroker();
        Assert.Throws<InvalidOperationException>(() => builder.AddConsumer<NoConsumeInterfaceConsumer>());
    }

    // --- Build guard ---

    [Fact]
    public void Build_ThrowsInvalidOperationException_WhenCalledMoreThanOnce()
    {
        var services = new ServiceCollection();
        var builder = services.AddNymBroker();
        builder.Build();
        Assert.Throws<InvalidOperationException>(() => builder.Build());
    }

    private sealed class LateMessage;

    private sealed class LateConsumer : IConsume<LateMessage>
    {
        public Task ConsumeAsync(LateMessage message, IMessageContext context, CancellationToken ct = default) => Task.CompletedTask;
    }

    // The broker is created when the container first resolves it, but from what the builder held at Build() (#282).
    [Fact]
    public async Task CallsAfterBuild_DoNotChangeTheBroker()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var builder = services.AddNymBroker().AddMemoryEndPoint("In").AddMemoryEndPoint("Out");
        builder.Build();

        builder.AddMemoryEndPoint("Late")
            .AddConsumer<LateConsumer>()
            .AddRoute(r => r.To("Out").WhenFrom("In"))
            .AddTopic<LateMessage>("late").SubscribeTo("Out").Build()
            .WithDeadLetterEndpoint("Out")
            .AddWireTap("Out")
            .AddScheduledAction(TimeSpan.FromHours(1), (_, _) => Task.CompletedTask);

        await using var provider = services.BuildServiceProvider();
        var broker = provider.GetRequiredService<INymBroker>().Describe();
        Assert.Equal(["In", "Out"], broker.Endpoints.Select(e => e.Name).Order());
        Assert.Empty(broker.Consumers);
        Assert.Empty(broker.Routes);
        Assert.Empty(broker.Topics);
        Assert.Empty(broker.ScheduledActions);
        Assert.Null(broker.Features.DeadLetterEndpoint);
        Assert.Empty(broker.Features.WireTaps);
    }

    // --- AddMemoryEndPoint registers and resolves endpoint ---

    [Fact]
    public async Task AddMemoryEndPoint_EndpointIsReachableViaINymBroker()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .AddMemoryEndPoint("Mem")
            .Build();

        await using var sp = services.BuildServiceProvider();
        var broker = sp.GetRequiredService<INymBroker>();

        // PostAsync should succeed — endpoint is registered.
        await broker.PostAsync("Mem", new { Value = 42 }, TestContext.Current.CancellationToken);
    }

    // --- ApplyConfiguration for Memory and File types ---

    [Fact]
    public async Task ApplyConfiguration_Memory_RegistersEndpoint()
    {
        var config = new BrokerConfiguration
        {
            Endpoints =
            [
                new EndPointConfiguration { Name = "CfgMem", Type = EndPointType.Memory }
            ]
        };

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .ApplyConfiguration(config)
            .Build();

        await using var sp = services.BuildServiceProvider();
        var broker = sp.GetRequiredService<INymBroker>();

        await broker.PostAsync("CfgMem", new { Ok = true }, TestContext.Current.CancellationToken);
    }

    // --- BrokerConfigurationReader from file ---

    [Fact]
    public void BrokerConfigurationReader_Read_FromFile_ReturnsParsedEndpoints()
    {
        var json = """
            {
              "NymBroker": {
                "Endpoints": [
                  { "name": "FileIn",  "type": "File",   "config": { "readPath": "in",  "postPath": "out" } },
                  { "name": "MemQ",    "type": "Memory"                                                     }
                ]
              }
            }
            """;

        var path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, json);
            var config = BrokerConfigurationReader.Read(path);

            Assert.Equal(2, config.Endpoints.Count);
            Assert.Equal("FileIn", config.Endpoints[0].Name);
            Assert.Equal(EndPointType.File, config.Endpoints[0].Type);
            Assert.Equal("MemQ", config.Endpoints[1].Name);
            Assert.Equal(EndPointType.Memory, config.Endpoints[1].Type);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void BrokerConfigurationReader_Read_MissingSectionKey_ReturnsEmptyConfig()
    {
        var json = """{ "OtherSection": {} }""";
        var path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, json);
            var config = BrokerConfigurationReader.Read(path);
            Assert.Empty(config.Endpoints);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void BrokerConfigurationReader_Read_FromIConfiguration_ReturnsParsedEndpoints()
    {
        var json = """
            {
              "NymBroker": {
                "Endpoints": [
                  { "name": "Mem1", "type": "Memory" },
                  { "name": "Pg1", "type": "Postgres" }
                ]
              }
            }
            """;

        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
        var configuration = new ConfigurationBuilder()
            .AddJsonStream(stream)
            .Build();

        var config = BrokerConfigurationReader.Read(configuration);

        Assert.Equal(2, config.Endpoints.Count);
        Assert.Equal("Mem1", config.Endpoints[0].Name);
        Assert.Equal(EndPointType.Memory, config.Endpoints[0].Type);
        Assert.Equal("Pg1", config.Endpoints[1].Name);
        Assert.Equal(PostgresEndPointType.Postgres, config.Endpoints[1].Type);
    }

    // --- Values from IConfiguration are strings; the settings type decides their kind (#185) ---

    private static EndPointConfiguration ConfiguredEndpoint(params (string Key, string Value)[] config)
    {
        var values = new Dictionary<string, string?> { ["NymBroker:Endpoints:0:Name"] = "Ep", ["NymBroker:Endpoints:0:Type"] = "RabbitMq" };
        foreach (var (key, value) in config) values["NymBroker:Endpoints:0:Config:" + key] = value;
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
        return Assert.Single(BrokerConfigurationReader.Read(configuration).Endpoints);
    }

    [Fact]
    public void FromIConfiguration_NumericLookingStrings_BindToStringSettings_Unchanged()
    {
        var endpoint = ConfiguredEndpoint(("Password", "123456"), ("ReadQueueName", "00123"), ("WriteQueueName", "12345678901234567890"),
            ("User", "true"), ("Port", "5673"), ("UseTls", "true"), ("PrefetchCount", "007"));

        var settings = endpoint.GetSettings(RabbitMqJsonContext.Default.RabbitMqSettings);

        Assert.Equal("123456", settings.Password);
        Assert.Equal("00123", settings.ReadQueueName);
        Assert.Equal("12345678901234567890", settings.WriteQueueName);
        Assert.Equal("true", settings.User);
        Assert.Equal(5673, settings.Port);
        Assert.True(settings.UseTls);
        Assert.Equal(7, settings.PrefetchCount);
    }

    [Fact]
    public void FromIConfiguration_ReflectionOverload_ConvertsTheSameWay()
    {
        var settings = ConfiguredEndpoint(("Password", "123456"), ("Port", "5673"), ("DurablePublish", "false")).GetSettings<RabbitMqSettings>();

        Assert.Equal("123456", settings.Password);
        Assert.Equal(5673, settings.Port);
        Assert.False(settings.DurablePublish);
    }

    [Fact]
    public void FromIConfiguration_DictionaryValues_StayStrings()
    {
        var endpoint = ConfiguredEndpoint(("Url", "https://example.test/hook"), ("Headers:X-Api-Key", "0042"), ("MaxRetryAttempts", "5"));

        var settings = endpoint.GetSettings(NymBroker.Endpoint.Http.HttpJsonContext.Default.HttpSettings);

        Assert.Equal("0042", settings.Headers["X-Api-Key"]);
        Assert.Equal(5, settings.MaxRetryAttempts);
    }

    [Fact]
    public void FromJsonFile_ANumberForAStringSetting_BindsAsItsText()
    {
        var path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, """{ "NymBroker": { "Endpoints": [ { "name": "Ep", "type": "RabbitMq", "config": { "password": 123456, "useTls": true } } ] } }""");
            var settings = Assert.Single(BrokerConfigurationReader.Read(path).Endpoints).GetSettings(RabbitMqJsonContext.Default.RabbitMqSettings);

            Assert.Equal("123456", settings.Password);
            Assert.True(settings.UseTls);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Theory]
    [InlineData("WriteOnly")]
    [InlineData("writeonly")]
    [InlineData("2")]
    public void FromIConfiguration_Mode_ByNameOrNumber(string mode)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["NymBroker:Endpoints:0:Name"] = "Ep", ["NymBroker:Endpoints:0:Type"] = "Memory", ["NymBroker:Endpoints:0:Mode"] = mode
        }).Build();

        Assert.Equal(EndpointMode.WriteOnly, Assert.Single(BrokerConfigurationReader.Read(configuration).Endpoints).Mode);
    }

    [Fact]
    public void FromIConfiguration_ANonNumberForAnIntSetting_StillFails()
    {
        var endpoint = ConfiguredEndpoint(("Port", "not-a-port"));

        Assert.Throws<System.Text.Json.JsonException>(() => endpoint.GetSettings(RabbitMqJsonContext.Default.RabbitMqSettings));
    }

    [Fact]
    public void BrokerConfigurationReader_Read_FromIConfiguration_MissingSection_ReturnsEmpty()
    {
        var configuration = new ConfigurationBuilder().Build();
        var config = BrokerConfigurationReader.Read(configuration);
        Assert.Empty(config.Endpoints);
    }

    [Theory]
    [InlineData("\"WriteOnly\"")]
    [InlineData("\"writeonly\"")]
    [InlineData("2")]
    public void BrokerConfigurationReader_Read_Mode_AcceptsNameOrNumber(string mode)
    {
        var json = "{ \"NymBroker\": { \"Endpoints\": [ { \"Name\": \"Out\", \"Type\": \"Memory\", \"Mode\": " + mode + " } ] } }";
        var path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, json);
            var config = BrokerConfigurationReader.Read(path);
            Assert.Equal(EndpointMode.WriteOnly, config.Endpoints[0].Mode);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void BrokerConfigurationReader_Read_InvalidMode_Throws()
    {
        var json = """{ "NymBroker": { "Endpoints": [ { "Name": "Out", "Type": "Memory", "Mode": "Bogus" } ] } }""";
        var path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, json);
            Assert.Throws<System.Text.Json.JsonException>(() => BrokerConfigurationReader.Read(path));
        }
        finally
        {
            File.Delete(path);
        }
    }

    // --- Open endpoint types ---

    [Fact]
    public void BrokerConfigurationReader_Read_UnknownType_IsLoadedAsIs()
    {
        var json = """
            {
              "NymBroker": {
                "Endpoints": [
                  { "name": "Mem1",   "type": "Memory" },
                  { "name": "Custom", "type": "SqlServer", "config": { "tableName": "dbo.q" } }
                ]
              }
            }
            """;

        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
        var config = BrokerConfigurationReader.Read(new ConfigurationBuilder().AddJsonStream(stream).Build());

        Assert.Equal(2, config.Endpoints.Count);
        Assert.Equal("SqlServer", config.Endpoints[1].Type);
        Assert.True(config.Endpoints[1].Config.HasValue);
    }

    [Fact]
    public void EndPointConfiguration_IsType_IsCaseInsensitive()
    {
        var ep = new EndPointConfiguration { Name = "M", Type = "memory" };

        Assert.True(ep.IsType(EndPointType.Memory));
        Assert.False(ep.IsType(EndPointType.File));
    }

    [Fact]
    public async Task ApplyConfiguration_UnknownType_IsLeftForExtensionToRegister()
    {
        var config = new BrokerConfiguration
        {
            Endpoints =
            [
                new EndPointConfiguration { Name = "CfgMem", Type = "memory" },
                new EndPointConfiguration { Name = "Ext",    Type = "Custom" }
            ]
        };

        var services = new ServiceCollection();
        services.AddLogging();
        var builder = services.AddNymBroker().ApplyConfiguration(config);

        // What a With*() extension in another package does for its own type name.
        foreach (var ep in config.Endpoints.Where(ep => ep.IsType("Custom")))
        {
            builder.Services.AddKeyedSingleton<IEndPoint>(ep.Name, (_, _) => new MemoryQueueEndPoint(ep.Name));
            builder.RegisterEndpoint(ep.Name);
        }
        builder.Build();

        await using var sp = services.BuildServiceProvider();
        var broker = sp.GetRequiredService<INymBroker>();

        await broker.PostAsync("CfgMem", new { Ok = true }, TestContext.Current.CancellationToken);
        await broker.PostAsync("Ext", new { Ok = true }, TestContext.Current.CancellationToken);
    }

    [Fact]
    public void Build_Throws_WhenAConfiguredEndpointWasNeverRegistered()
    {
        var config = new BrokerConfiguration
        {
            Endpoints =
            [
                new EndPointConfiguration { Name = "CfgMem", Type = "memory" },
                new EndPointConfiguration { Name = "Orders", Type = "SqlSrever" }   // misspelt: no With…() picks it up
            ]
        };

        var services = new ServiceCollection();
        services.AddLogging();
        var builder = services.AddNymBroker().ApplyConfiguration(config);

        var ex = Assert.Throws<InvalidOperationException>(builder.Build);
        Assert.Contains("'Orders' (type 'SqlSrever')", ex.Message);
        Assert.DoesNotContain("CfgMem", ex.Message);
    }

    [Fact]
    public void Build_AcceptsConfiguredEndpointNames_CaseInsensitively()
    {
        var config = new BrokerConfiguration { Endpoints = [new EndPointConfiguration { Name = "Ext", Type = "Custom" }] };

        var services = new ServiceCollection();
        services.AddLogging();
        var builder = services.AddNymBroker().ApplyConfiguration(config);
        builder.Services.AddKeyedSingleton<IEndPoint>("EXT", (_, _) => new MemoryQueueEndPoint("EXT"));
        builder.RegisterEndpoint("EXT");

        builder.Build();
    }

    [Fact]
    public void EndPointType_ObsoleteMembers_KeepTheirValues()
    {
#pragma warning disable CS0618 // the obsolete members must not change: existing code and configuration files use them
        Assert.Equal(["File", "RabbitMq", "Memory", "Sql", "Postgres"], EndPointType.BuiltIn);
        Assert.Equal(SqliteEndPointType.Sql, EndPointType.Sql);
        Assert.Equal(PostgresEndPointType.Postgres, EndPointType.Postgres);
        Assert.Equal(RabbitMqEndPointType.RabbitMq, EndPointType.RabbitMq);
#pragma warning restore CS0618
    }

    // --- SQLite type names (#155) ---

    private static System.Text.Json.JsonElement ConfigWith(string connectionString)
        => System.Text.Json.JsonSerializer.SerializeToElement(new Dictionary<string, string> { ["connectionString"] = connectionString });

    private static readonly System.Text.Json.JsonElement SqliteConfig = ConfigWith(PlaceholderConnectionStrings.Sqlite);

    private static ServiceProvider BuildWithSqliteEntries(Action<NymBrokerBuilder> withSqlite)
    {
        var config = new BrokerConfiguration
        {
            Endpoints =
            [
                new EndPointConfiguration { Name = "New", Type = "Sqlite", Config = SqliteConfig },
                new EndPointConfiguration { Name = "Old", Type = "Sql", Config = SqliteConfig },
                new EndPointConfiguration { Name = "Lower", Type = "sqlite", Config = SqliteConfig }
            ]
        };
        var services = new ServiceCollection();
        services.AddLogging();
        var builder = services.AddNymBroker().ApplyConfiguration(config);
        withSqlite(builder);
        builder.Build();   // throws if an entry was not registered
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task WithSqlite_RegistersSqliteAndEarlierSqlEntries()
    {
        await using var sp = BuildWithSqliteEntries(b => b.WithSqlite());

        Assert.All(["New", "Old", "Lower"], name => Assert.IsType<SqliteEndPoint>(sp.GetRequiredKeyedService<IEndPoint>(name)));
    }

    [Fact]
    public async Task WithSql_IsObsolete_ButRegistersTheSameEntries()
    {
#pragma warning disable CS0618
        await using var sp = BuildWithSqliteEntries(b => b.WithSql());
#pragma warning restore CS0618

        Assert.All(["New", "Old", "Lower"], name => Assert.IsType<SqliteEndPoint>(sp.GetRequiredKeyedService<IEndPoint>(name)));
    }

    [Fact]
    public void PackageTypeNames_MatchTheEarlierConfigurationValues()
    {
        // Configuration files written for the Core constants keep loading.
        Assert.Equal("Sqlite", SqliteEndPointType.Sqlite);
        Assert.Equal("Sql", SqliteEndPointType.Sql);
        Assert.Equal("Postgres", PostgresEndPointType.Postgres);
        Assert.Equal("RabbitMq", RabbitMqEndPointType.RabbitMq);
    }

    [Fact]
    public async Task WithPostgres_And_WithRabbitMq_RegisterTheirEntries()
    {
        var config = new BrokerConfiguration
        {
            Endpoints =
            [
                new EndPointConfiguration { Name = "Pg", Type = "postgres", Config = ConfigWith(PlaceholderConnectionStrings.Postgres) },
                new EndPointConfiguration { Name = "Rabbit", Type = "RabbitMq", Config = System.Text.Json.JsonSerializer.SerializeToElement(
                    new Dictionary<string, string> { ["readQueueName"] = "q", ["writeQueueName"] = "q" }) }
            ]
        };
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker().ApplyConfiguration(config).WithPostgres().WithRabbitMq().Build();
        await using var sp = services.BuildServiceProvider();

        Assert.IsType<PostgresEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Pg"));
        Assert.IsType<RabbitMqEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Rabbit"));
    }

    // --- SQL Server add-on ---

    [Fact]
    public async Task AddSqlServerEndPoint_RegistersEndpointInContainer()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddNymBroker()
            .AddSqlServerEndPoint("Mssql", new SqlServerSettings { ConnectionString = PlaceholderConnectionStrings.SqlServer, AutoCreateTable = false })
            .Build();

        await using var sp = services.BuildServiceProvider();

        Assert.IsType<SqlServerEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Mssql"));
    }

    [Fact]
    public async Task WithSqlServer_RegistersConfiguredEndpoint_CaseInsensitively()
    {
        var json = """
            {
              "NymBroker": {
                "Endpoints": [
                  { "name": "Mem1",   "type": "Memory" },
                  { "name": "Mssql1", "type": "sqlserver", "config": { "connectionString": "Server=placeholder.invalid;Integrated Security=true", "tableName": "dbo.orders_queue", "autoCreateTable": false, "batchSize": 25 } }
                ]
              }
            }
            """;

        var path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, json);
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddNymBroker()
                .LoadConfiguration(path)
                .WithSqlServer()
                .Build();

            await using var sp = services.BuildServiceProvider();

            Assert.IsType<SqlServerEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Mssql1"));
            Assert.IsType<MemoryQueueEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Mem1"));
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task ApplyConfiguration_FromIConfiguration_IsSeenByWithExtensions()
    {
        // Before the fix only LoadConfiguration(file) set LoadedConfiguration, so With…() ignored these entries.
        var json = """
            {
              "NymBroker": {
                "Endpoints": [
                  { "name": "Pg1", "type": "Postgres", "config": { "connectionString": "Host=placeholder.invalid", "tableName": "orders_queue", "autoCreateTable": false } }
                ]
              }
            }
            """;
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
        var configuration = new ConfigurationBuilder().AddJsonStream(stream).Build();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker()
            .ApplyConfiguration(BrokerConfigurationReader.Read(configuration))
            .WithPostgres()
            .Build();

        await using var sp = services.BuildServiceProvider();
        Assert.IsType<PostgresEndPoint>(sp.GetRequiredKeyedService<IEndPoint>("Pg1"));
    }

    public sealed class CustomSettings
    {
        public string Topic { get; set; } = "default-topic";
        public int Partitions { get; set; } = 1;
    }

    [Fact]
    public void AddConfiguredEndPoints_CallsRegisterForMatchingTypes_WithDeserializedSettings()
    {
        var config = new BrokerConfiguration
        {
            Endpoints =
            [
                new EndPointConfiguration { Name = "K1", Type = "kafka", Config = System.Text.Json.JsonDocument.Parse("""{ "topic": "orders", "partitions": 3 }""").RootElement },
                new EndPointConfiguration { Name = "K2", Type = "Kafka" },
                new EndPointConfiguration { Name = "Mem", Type = "Memory" }
            ]
        };

        var seen = new List<(string Name, CustomSettings Settings)>();
        new ServiceCollection().AddNymBroker()
            .ApplyConfiguration(config)
            .AddConfiguredEndPoints("Kafka", ep => seen.Add((ep.Name, ep.GetSettings<CustomSettings>())));

        Assert.Collection(seen,
            k1 => { Assert.Equal("K1", k1.Name); Assert.Equal("orders", k1.Settings.Topic); Assert.Equal(3, k1.Settings.Partitions); },
            k2 => { Assert.Equal("K2", k2.Name); Assert.Equal("default-topic", k2.Settings.Topic); });
    }

    [Fact]
    public void AddConfiguredEndPoints_WithoutLoadedConfiguration_DoesNothing()
    {
        var called = false;
        new ServiceCollection().AddNymBroker().AddConfiguredEndPoints("Kafka", _ => called = true);
        Assert.False(called);
    }

    // --- EndPointConfiguration.ToFileSettings ---

    [Fact]
    public void EndPointConfiguration_ToFileSettings_ReturnsDefaults_WhenConfigIsNull()
    {
        var ep = new EndPointConfiguration { Name = "F", Type = EndPointType.File };
        var settings = ep.ToFileSettings();
        Assert.NotNull(settings);
    }

    [Fact]
    public async Task AddPostgresEndPoint_RegistersEndpointInContainer()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddNymBroker()
            .AddPostgresEndPoint("Pg", new PostgresSettings { ConnectionString = PlaceholderConnectionStrings.Postgres, AutoCreateTable = false })
            .Build();

        await using var sp = services.BuildServiceProvider();
        var endpoint = sp.GetRequiredKeyedService<IEndPoint>("Pg");

        Assert.IsType<PostgresEndPoint>(endpoint);
    }

    // --- RegisterEndpoint adds name to the endpoint list ---

    [Fact]
    public void RegisterEndpoint_AddsExternalEndpointName()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        var ep = new MemoryQueueEndPoint("External");
        services.AddKeyedSingleton<IEndPoint>("External", ep);

        var builder = services.AddNymBroker();
        builder.RegisterEndpoint("External");
        builder.Build();

        // Building with a registered external endpoint should not throw.
    }

    // --- Compressor registration ---

    [Fact]
    public async Task Compressor_DefaultsToZstandard()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker().Build();

        await using var sp = services.BuildServiceProvider();
        Assert.IsType<ZstandardCompressor>(sp.GetRequiredService<ICompressor>());
    }

    // Build used AddSingleton, so a compressor the app registered before AddNymBroker was silently replaced by the default.
    [Fact]
    public async Task Compressor_RegisteredBeforeAddNymBroker_IsUsed()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<ICompressor, BrotliCompressor>();
        services.AddNymBroker().Build();

        await using var sp = services.BuildServiceProvider();
        Assert.IsType<BrotliCompressor>(sp.GetRequiredService<ICompressor>());
    }

    [Fact]
    public async Task Compressor_RegisteredAfterAddNymBroker_IsUsed()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNymBroker().Build();
        services.AddSingleton<ICompressor, BrotliCompressor>();

        await using var sp = services.BuildServiceProvider();
        Assert.IsType<BrotliCompressor>(sp.GetRequiredService<ICompressor>());
    }
}
