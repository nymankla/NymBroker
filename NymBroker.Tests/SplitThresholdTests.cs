using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Memory;
using NymBroker.Core.Impl;

namespace NymBroker.Tests;

/// <summary><c>splitThresholdBytes</c> is the largest message written to the endpoint, envelope included (#187).</summary>
public sealed class SplitThresholdTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private sealed class Blob { public string Data { get; set; } = ""; }

    private static (NymBrokerImpl Broker, MemoryQueueEndPoint Endpoint) Node(string endpoint)
    {
        var broker = TestBroker.Create(new ServiceCollection().AddLogging().BuildServiceProvider());
        var memory = new MemoryQueueEndPoint(endpoint, mode: EndpointMode.WriteOnly);
        broker.AddEndpoint(endpoint, memory);
        return (broker, memory);
    }

    private static async Task<List<string>> DrainAsync(MemoryQueueEndPoint endpoint)
    {
        var items = new List<string>();
        await foreach (var item in endpoint.ReadAsync(Ct)) items.Add(item);
        return items;
    }

    /// <summary>Random Base64: barely compressible, and its '+' characters are escaped in JSON.</summary>
    private static string RandomText(int bytes) => Convert.ToBase64String(System.Security.Cryptography.RandomNumberGenerator.GetBytes(bytes));

    [Theory]
    [InlineData(1024, 5_000, true)]
    [InlineData(1024, 5_000, false)]
    [InlineData(64 * 1024, 300_000, true)]
    [InlineData(64 * 1024, 300_000, false)]
    [InlineData(200_000, 2_000_000, false)]
    public async Task EveryPart_IsAtMostTheThreshold_AndTheMessageIsReassembled(int threshold, int payloadBytes, bool compress)
    {
        var (sender, outbound) = Node("Out");
        var blob = new Blob { Data = RandomText(payloadBytes) };

        await sender.PostAsync("Out", blob, Ct, splitThresholdBytes: threshold, compress: compress);
        var parts = await DrainAsync(outbound);

        Assert.True(parts.Count > 1);
        Assert.All(parts, part => Assert.InRange(Encoding.UTF8.GetByteCount(part), 1, threshold));

        var (receiver, plain) = Node("Plain");
        receiver.AddRoute<Blob>(r => r.To("Plain"));
        foreach (var part in parts)
            Assert.Equal(ProcessResult.Completed.Instance, await receiver.ProcessAsync(part, "In", Ct));
        using var forwarded = JsonDocument.Parse(Assert.Single(await DrainAsync(plain)));
        Assert.Equal(blob.Data, forwarded.RootElement.GetProperty("message").GetProperty("data").GetString());
    }

    [Fact]
    public async Task CompressedUnderTheThreshold_IsOnePart_AtMostTheThreshold()
    {
        var (sender, outbound) = Node("Out");
        var blob = new Blob { Data = new string('x', 50_000) };   // compresses to a few hundred bytes

        await sender.PostAsync("Out", blob, Ct, splitThresholdBytes: 4096);

        var part = Assert.Single(await DrainAsync(outbound));
        Assert.InRange(Encoding.UTF8.GetByteCount(part), 1, 4096);
    }

    [Fact]
    public async Task ThresholdTooSmallForAnyPayload_Throws_NamingTheMinimum()
    {
        var (sender, _) = Node("Out");

        var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            sender.PostAsync("Out", new Blob { Data = RandomText(5_000) }, Ct, splitThresholdBytes: 100));

        Assert.Equal("splitThresholdBytes", error.ParamName);
        Assert.Contains("at least", error.Message);
    }
}
