using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using NymBroker.Core.Endpoint.File;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Endpoint.AwsSqs;
using NymBroker.Endpoint.AzureServiceBus;
using NymBroker.Endpoint.Http;
using NymBroker.Endpoint.MySql;
using NymBroker.Endpoint.Postgres;
using NymBroker.Endpoint.RabbitMq;
using NymBroker.Endpoint.SqlServer;
using NymBroker.Endpoint.Sqlite;

namespace NymBroker.Tests;

/// <summary>
/// #147: the With…() extensions read endpoint settings with generated contexts, so configuration files work in trimmed and
/// Native AOT apps. Each context must read a configuration exactly as the reflection-based overload did.
/// </summary>
public sealed class GeneratedSettingsContextTests
{
    // Different value kinds, in the casing a configuration file uses; each settings type picks the properties it has.
    private const string Config = """
        {
          "connectionString": "Server=x;Database=y", "tableName": "custom_queue", "batchSize": 7, "maxRetryCount": 9,
          "pollInterval": "00:00:02", "leaseTimeout": "00:01:30", "useNativeDeadLetter": false, "autoCreateTable": false,
          "completedRetention": "1.00:00:00", "cleanupInterval": "00:05:00", "maxConcurrentCalls": 3, "useNotifications": true,
          "journalMode": 1, "hostName": "mq.example", "port": 5671, "readQueueName": "in", "writeQueueName": "out",
          "prefetchCount": 20, "durablePublish": false, "useTls": true, "queueName": "orders", "readDeadLetterQueue": true,
          "queueUrl": "https://sqs.example/q", "waitTimeSeconds": 5, "maxNumberOfMessages": 4, "retryDelay": "00:00:03",
          "url": "https://hooks.example/x", "method": "PUT", "timeout": "00:00:10", "bodyFormat": 1, "maxRetryAttempts": 5,
          "headers": { "X-Key": "v" }, "readPath": "in", "postPath": "out", "filter": "*.json"
        }
        """;

    public static TheoryData<string> Transports => ["Sqlite", "Postgres", "SqlServer", "MySql", "RabbitMq", "AzureServiceBus", "AwsSqs", "Http"];

    [Theory]
    [MemberData(nameof(Transports))]
    public void GeneratedContext_ReadsTheSameSettingsAsReflection(string transport)
    {
        var ep = Endpoint(transport);

        var (generated, reflected, defaults) = transport switch
        {
            "Sqlite" => Read(ep, SqliteJsonContext.Default.SqliteSettings),
            "Postgres" => Read(ep, PostgresJsonContext.Default.PostgresSettings),
            "SqlServer" => Read(ep, SqlServerJsonContext.Default.SqlServerSettings),
            "MySql" => Read(ep, MySqlJsonContext.Default.MySqlSettings),
            "RabbitMq" => Read(ep, RabbitMqJsonContext.Default.RabbitMqSettings),
            "AzureServiceBus" => Read(ep, AzureServiceBusJsonContext.Default.AzureServiceBusSettings),
            "AwsSqs" => Read(ep, AwsSqsJsonContext.Default.AwsSqsSettings),
            "Http" => Read(ep, HttpJsonContext.Default.HttpSettings),
            _ => throw new ArgumentOutOfRangeException(nameof(transport))
        };

        Assert.Equal(reflected, generated);
        Assert.NotEqual(defaults, generated);   // the configuration was read, not two sets of defaults compared
    }

    [Fact]
    public void FileSettings_ReadByCoreWithItsGeneratedContext_MatchReflection()
    {
        var ep = Endpoint("File");

        Assert.Equal(Dump(ep.GetSettings<FileSettings>()), Dump(ep.ToFileSettings()));
        Assert.NotEqual(Dump(new FileSettings()), Dump(ep.ToFileSettings()));
    }

    private static EndPointConfiguration Endpoint(string type)
        => new() { Name = "X", Type = type, Config = JsonDocument.Parse(Config).RootElement };

    /// <summary>The generated and reflection results and the type's defaults, written out so every public property is compared.</summary>
    private static (string Generated, string Reflected, string Defaults) Read<T>(EndPointConfiguration ep, JsonTypeInfo<T> typeInfo)
        where T : class, new()
        => (Dump(ep.GetSettings(typeInfo)), Dump(ep.GetSettings<T>()), Dump(new T()));

    private static string Dump<T>(T value) => JsonSerializer.Serialize(value);
}
