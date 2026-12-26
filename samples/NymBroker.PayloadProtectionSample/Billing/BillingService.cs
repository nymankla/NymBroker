using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NymBroker.Core;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Protection;
using NymBroker.Endpoint.Sqlite;

namespace NymBroker.PayloadProtectionSample.Billing;

/// <summary>The receiving side: a hosted app that consumes the Payments queue and refuses plaintext on it.</summary>
internal static class BillingService
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    /// <summary>Starts billing, waits until every message has been handled, stops it and returns what it charged.</summary>
    public static async Task<Ledger> RunUntilQueueIsEmptyAsync(PaymentsTable table, IPayloadProtector protector, string[] args)
    {
        var ledger = new Ledger();
        using var host = BuildHost(table, protector, ledger, args);

        await host.StartAsync();
        var inspector = host.Services.GetRequiredService<INymBroker>().GetQueueInspector(PaymentsTable.EndpointName)!;
        await WaitUntilEmptyAsync(inspector);
        await host.StopAsync();

        return ledger;
    }

    private static IHost BuildHost(PaymentsTable table, IPayloadProtector protector, Ledger ledger, string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);

        builder.Logging.SetMinimumLevel(LogLevel.Warning)
            .AddFilter("NymBroker.Core.Impl.NymBrokerImpl", LogLevel.Error)   // one line per refused message
            .AddFilter("NymBroker.Endpoint", LogLevel.None)
            .AddSimpleConsole(o => o.SingleLine = true);

        builder.Services.AddSingleton(ledger);
        builder.Services.AddNymBroker()
            .AddSqliteEndPoint(PaymentsTable.EndpointName, table.Settings())
            .AddConsumer<PaymentConsumer>()
            .ProtectPayloads(_ => protector, o => o.RequireOnReceive(PaymentsTable.EndpointName))
            .Build();

        return builder.Build();
    }

    private static async Task WaitUntilEmptyAsync(IQueueInspector inspector)
    {
        var giveUpAt = DateTime.UtcNow + Timeout;
        while ((await inspector.GetCountsAsync()).Active > 0 && DateTime.UtcNow < giveUpAt)
            await Task.Delay(50);
    }
}
