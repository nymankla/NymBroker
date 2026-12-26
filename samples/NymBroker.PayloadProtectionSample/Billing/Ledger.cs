using System.Collections.Concurrent;
using NymBroker.PayloadProtectionSample.Messages;

namespace NymBroker.PayloadProtectionSample.Billing;

/// <summary>What billing charged.</summary>
public sealed class Ledger
{
    private readonly ConcurrentQueue<PaymentRequested> _charged = new();

    public IEnumerable<string> Orders => _charged.Select(p => p.OrderId).Order();

    public IEnumerable<string> Cards => _charged.Select(p => p.CardNumber);

    public void Charge(PaymentRequested payment) => _charged.Enqueue(payment);
}
