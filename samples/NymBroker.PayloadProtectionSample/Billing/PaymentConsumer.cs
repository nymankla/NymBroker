using NymBroker.Core.Consume;
using NymBroker.Core.Message;
using NymBroker.PayloadProtectionSample.Messages;

namespace NymBroker.PayloadProtectionSample.Billing;

/// <summary>Receives the decrypted message, exactly as it would without protection.</summary>
public sealed class PaymentConsumer(Ledger ledger) : IConsume<PaymentRequested>
{
    public Task ConsumeAsync(PaymentRequested message, IMessageContext context, CancellationToken ct = default)
    {
        ledger.Charge(message);
        return Task.CompletedTask;
    }
}
