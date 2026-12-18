using Microsoft.Data.Sqlite;
using NymBroker.Endpoint.Sqlite;
using NymBroker.Idempotency.Sqlite;
using NymBroker.Outbox.Sqlite;
using NymBroker.Scheduling.Sqlite;

namespace NymBroker.Tests;

/// <summary>
/// #203: the SQLite stores ran <c>PRAGMA journal_mode=WAL</c> on every file database. The journal mode belongs to the
/// file, so a store that opened after an endpoint with <c>JournalMode = Delete</c> switched the file to WAL.
/// </summary>
public sealed class SqliteStoreJournalModeTests : IDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly string _folder = Directory.CreateTempSubdirectory("nb_journal_").FullName;
    private string ConnectionString => $"Data Source={Path.Combine(_folder, "app.db")};Pooling=False";

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    [Fact]
    public async Task IdempotencyStore_WithoutWal_KeepsTheEndpointsJournalMode()
    {
        await OpenEndpointWithDeleteJournalAsync();
        await using var store = new SqliteIdempotencyStore(
            new SqliteIdempotencySettings { ConnectionString = ConnectionString, UseWal = false }, new CapturingLogger<SqliteIdempotencyStore>());

        await store.TryClaimAsync(Guid.NewGuid(), Ct);

        Assert.Equal("delete", await JournalModeAsync());
    }

    [Fact]
    public async Task ScheduleStore_WithoutWal_KeepsTheEndpointsJournalMode()
    {
        await OpenEndpointWithDeleteJournalAsync();
        await using var store = new SqliteScheduleStore(
            new SqliteScheduleStoreSettings { ConnectionString = ConnectionString, UseWal = false }, new CapturingLogger<SqliteScheduleStore>());

        await store.GetLastRunAsync("nightly", Ct);

        Assert.Equal("delete", await JournalModeAsync());
    }

    [Fact]
    public async Task ByDefault_AStoreSwitchesTheFileToWal_AsBefore()
    {
        await OpenEndpointWithDeleteJournalAsync();
        await using var store = new SqliteIdempotencyStore(
            new SqliteIdempotencySettings { ConnectionString = ConnectionString }, new CapturingLogger<SqliteIdempotencyStore>());

        await store.TryClaimAsync(Guid.NewGuid(), Ct);

        Assert.Equal("wal", await JournalModeAsync());
    }

    [Fact]
    public void UseWal_IsOnByDefault_InEveryStore()
    {
        Assert.True(new SqliteIdempotencySettings().UseWal);
        Assert.True(new SqliteOutboxSettings().UseWal);
        Assert.True(new SqliteScheduleStoreSettings().UseWal);
    }

    /// <summary>An endpoint with <c>JournalMode = Delete</c> opens the file first, as when it starts before the store.</summary>
    private async Task OpenEndpointWithDeleteJournalAsync()
    {
        await using var endpoint = new SqliteEndPoint("Orders",
            new SqliteSettings { ConnectionString = ConnectionString, JournalMode = SqliteJournalMode.Delete },
            new CapturingLogger<SqliteEndPoint>());
        await endpoint.PostAsync("{}"u8.ToArray(), Ct);
        Assert.Equal("delete", await JournalModeAsync());
    }

    private async Task<string> JournalModeAsync()
    {
        await using var connection = new SqliteConnection(ConnectionString);
        await connection.OpenAsync(Ct);
        await using var command = connection.CreateCommand();
        command.CommandText = "PRAGMA journal_mode";
        return (string)(await command.ExecuteScalarAsync(Ct))!;
    }
}
