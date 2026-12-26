using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Protection;
using NymBroker.Endpoint.Sqlite;

namespace NymBroker.PayloadProtectionSample;

/// <summary>The SQLite queue table the shop and billing share, in a temporary folder that is deleted on dispose.</summary>
internal sealed class PaymentsTable : IDisposable
{
    public const string EndpointName = "Payments";

    private readonly DirectoryInfo _folder = Directory.CreateTempSubdirectory("nymbroker-protection-");

    private string ConnectionString => $"Data Source={Path.Combine(_folder.FullName, "payments.db")}";

    public SqliteSettings Settings() => new()
    {
        ConnectionString = ConnectionString,
        TableName = EndpointName,
        PollInterval = TimeSpan.FromMilliseconds(50),
    };

    /// <summary>
    /// A broker of its own that only writes to the table, as a separate sending app would have. With a protector it
    /// encrypts what it posts; without one it posts plaintext.
    /// </summary>
    public ServiceProvider ConnectWriteOnly(IPayloadProtector? protector = null)
    {
        var services = new ServiceCollection().AddLogging();
        var broker = services.AddNymBroker().AddSqliteEndPoint(EndpointName, Settings(), EndpointMode.WriteOnly);
        if (protector is not null)
            broker.ProtectPayloads(protector, o => o.ForEndpoints(EndpointName));
        broker.Build();
        return services.BuildServiceProvider();
    }

    /// <summary>The rows in one state, oldest first, read through the queue inspector.</summary>
    public async Task<IReadOnlyList<StoredMessage>> ReadAsync(QueueInspectionState state)
    {
        await using var provider = ConnectWriteOnly();
        var inspector = provider.GetRequiredService<INymBroker>().GetQueueInspector(EndpointName)!;
        var page = await inspector.GetMessagesAsync(state);
        return [.. page.Messages.Select(m => new StoredMessage(Encoding.UTF8.GetString(m.Payload.Span), m.LastError))];
    }

    /// <summary>
    /// Someone with write access to the table flips one bit of the newest row's encrypted payload. They can't read
    /// it, so they can't change the amount on purpose, but they can still try.
    /// </summary>
    public async Task TamperWithNewestRowAsync()
    {
        await using var connection = new SqliteConnection(ConnectionString);
        await connection.OpenAsync();

        var (queueId, envelope) = await ReadNewestRowAsync(connection);

        var ciphertext = Convert.FromBase64String(envelope["message"]!.GetValue<string>());
        ciphertext[^20] ^= 0x01;
        envelope["message"] = Convert.ToBase64String(ciphertext);

        await using var update = connection.CreateCommand();
        update.CommandText = $"UPDATE {EndpointName} SET Payload = $payload WHERE QueueId = $id";
        update.Parameters.AddWithValue("$payload", Encoding.UTF8.GetBytes(envelope.ToJsonString()));
        update.Parameters.AddWithValue("$id", queueId);
        await update.ExecuteNonQueryAsync();
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();   // releases the file so the folder can be deleted
        try { _folder.Delete(recursive: true); }
        catch (IOException ex) { Console.WriteLine($"Could not delete {_folder.FullName}: {ex.Message}"); }
    }

    private static async Task<(long QueueId, JsonNode Envelope)> ReadNewestRowAsync(SqliteConnection connection)
    {
        await using var select = connection.CreateCommand();
        select.CommandText = $"SELECT QueueId, Payload FROM {EndpointName} ORDER BY QueueId DESC LIMIT 1";
        await using var reader = await select.ExecuteReaderAsync();
        await reader.ReadAsync();
        return (reader.GetInt64(0), JsonNode.Parse((byte[])reader[1])!);
    }
}

/// <summary>One row of the table: the envelope as stored, and the error that dead-lettered it, if any.</summary>
internal sealed record StoredMessage(string Envelope, string? LastError)
{
    private JsonNode? Json => JsonNode.Parse(Envelope);

    /// <summary>The dead-letter reason, the part of the error before the first colon.</summary>
    public string? Reason => LastError?.Split(':')[0];

    public bool IsProtected => Json?["protection"] is not null;

    public string? KeyId => Json?["protection"]?["kid"]?.GetValue<string>();

    public string? MessageType => Json?["messageType"]?.GetValue<string>();

    public bool Contains(string text) => Envelope.Contains(text, StringComparison.Ordinal);

    public string Preview => Envelope.Length <= 160 ? Envelope : Envelope[..160] + "…";
}
