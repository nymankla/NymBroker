using NymBroker.ConfigSample.Consumers;
using NymBroker.ConfigSample.Messages;
using NymBroker.Core.DI;
using NymBroker.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

// Endpoints are wired entirely from queuesettings.json.
// Consumers and routes are registered in code on the builder — config only covers transport topology.
var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((_, services) =>
    {
        services.AddNymBroker()
            .LoadConfiguration(Path.Combine(AppContext.BaseDirectory, "queuesettings.json"))   // registers MemQueue + FileOut; copied to the output folder
            .AddConsumer<OrderConsumer>()
            // High-priority orders are written to FileOut instead of being dispatched to consumers.
            .AddRoute<OrderMessage>(r => r
                .To("FileOut")
                .WhenFrom("MemQueue")   // only orders received on MemQueue, never copies read back from FileOut
                .When(msg => msg.TryGetProperty("priority", out var p) && p.GetString() == "high"))
            .Build();
    })
    .Build();

var broker = host.Services.GetRequiredService<INymBroker>();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

await host.StartAsync(cts.Token);

Console.WriteLine("Config-driven broker running.");
Console.WriteLine("  Endpoints loaded from: queuesettings.json");
Console.WriteLine("  MemQueue  — in-process memory queue");
Console.WriteLine("  FileOut   — writes to ./out/");
Console.WriteLine("  Route     — high-priority orders copied to FileOut");
Console.WriteLine("Press Ctrl+C to stop.");
Console.WriteLine();

// Post a few orders to MemQueue to demonstrate the pipeline.
await broker.PostAsync("MemQueue", new OrderMessage
{
    OrderId = "ORD-A01",
    Customer = "Alice",
    Amount = 499.00m,
    Priority = "high"          // routed to FileOut AND consumed
});

await broker.PostAsync("MemQueue", new OrderMessage
{
    OrderId = "ORD-A02",
    Customer = "Bob",
    Amount = 29.99m,
    Priority = "normal"        // consumed only
});

await broker.PostAsync("MemQueue", new OrderMessage
{
    OrderId = "ORD-A03",
    Customer = "Carol",
    Amount = 1200.00m,
    Priority = "high"          // routed to FileOut AND consumed
});

try { await Task.Delay(Timeout.Infinite, cts.Token); }
catch (OperationCanceledException) { }

await host.StopAsync();
Console.WriteLine("Broker stopped.");
