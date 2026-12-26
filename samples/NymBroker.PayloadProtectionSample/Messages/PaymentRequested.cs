using NymBroker.Core.Message;

namespace NymBroker.PayloadProtectionSample.Messages;

/// <summary>The shop asks billing to charge a card. The card number is why the payload is encrypted.</summary>
[MessageName("sample.protection.payment-requested")]
public sealed record PaymentRequested(string OrderId, string CardNumber, decimal Amount);
