using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core;
using NymBroker.Core.Protection;
using NymBroker.PayloadProtectionSample.Messages;

namespace NymBroker.PayloadProtectionSample;

/// <summary>The sending side. Each post uses a broker of its own, like a separate app writing to the shared table.</summary>
internal sealed class Shop(PaymentsTable table)
{
    public Task PostAsync(PaymentRequested payment, IPayloadProtector protector) => SendAsync(payment, protector);

    /// <summary>A legacy sender that has not been set up for protection.</summary>
    public Task PostUnprotectedAsync(PaymentRequested payment) => SendAsync(payment, protector: null);

    private async Task SendAsync(PaymentRequested payment, IPayloadProtector? protector)
    {
        await using var provider = table.ConnectWriteOnly(protector);
        await provider.GetRequiredService<INymBroker>().PostAsync(PaymentsTable.EndpointName, payment);
    }
}
