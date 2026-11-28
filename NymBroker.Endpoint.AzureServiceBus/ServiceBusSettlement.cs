using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;

namespace NymBroker.Endpoint.AzureServiceBus;

/// <summary>The three ways to settle a peek-locked message. Abstracted so the mapping below is unit-testable.</summary>
internal interface IServiceBusMessageSettler
{
    Task CompleteAsync(CancellationToken ct);
    Task AbandonAsync(CancellationToken ct);
    Task DeadLetterAsync(string reason, string? description, CancellationToken ct);
}

/// <summary>Settles through the processor's event args (which own the message lock).</summary>
internal sealed class ProcessMessageEventArgsSettler(ProcessMessageEventArgs args) : IServiceBusMessageSettler
{
    public Task CompleteAsync(CancellationToken ct) => args.CompleteMessageAsync(args.Message, ct);
    public Task AbandonAsync(CancellationToken ct) => args.AbandonMessageAsync(args.Message, cancellationToken: ct);
    public Task DeadLetterAsync(string reason, string? description, CancellationToken ct)
        => args.DeadLetterMessageAsync(args.Message, reason, description, ct);
}

/// <summary>The endpoint a message is settled for: where to log, and whether it reads the dead-letter queue.</summary>
internal sealed record ServiceBusSettlementEndpoint(ILogger Logger, string Name, bool ReadingDeadLetterQueue);

/// <summary>One received message to settle.</summary>
internal readonly record struct ServiceBusSettlementMessage(IServiceBusMessageSettler Settler, string? MessageId, int DeliveryCount);

/// <summary>Maps a <see cref="ProcessResult"/> to a Service Bus settlement.</summary>
internal static class ServiceBusSettlement
{
    /// <summary>Service Bus limits the dead-letter reason and description properties to 4 KB each.</summary>
    internal const int MaxDeadLetterPropertyLength = 4096;

    internal static async Task SettleAsync(ProcessResult result, ServiceBusSettlementEndpoint endpoint, ServiceBusSettlementMessage message,
        CancellationToken ct)
    {
        var (logger, endpointName, _) = endpoint;
        var (settler, messageId, deliveryCount) = message;
        switch (result)
        {
            case ProcessResult.Completed:
                await settler.CompleteAsync(ct);
                break;

            case ProcessResult.DeadLetter dead:
                await DeadLetterAsync(dead, endpoint, message, ct);
                break;

            case ProcessResult.Retry:
                // Retry: abandon so Service Bus redelivers it; the entity's MaxDeliveryCount dead-letters it
                // (reason "MaxDeliveryCountExceeded") once it keeps failing.
                logger.LogWarning("Message {MessageId} on endpoint '{Name}' abandoned for redelivery (delivery {DeliveryCount}): {Failure}",
                    messageId, endpointName, deliveryCount, result.FailureText);
                await settler.AbandonAsync(ct);
                break;
        }
    }

    private static async Task DeadLetterAsync(ProcessResult.DeadLetter dead, ServiceBusSettlementEndpoint endpoint, ServiceBusSettlementMessage message,
        CancellationToken ct)
    {
        ProcessResult result = dead;
        var (logger, endpointName, readingDeadLetterQueue) = endpoint;
        if (readingDeadLetterQueue)
        {
            // Already in the dead-letter queue: dead-lettering again isn't possible, so remove it and say so.
            logger.LogWarning("Message {MessageId} read from the dead-letter queue of endpoint '{Name}' still cannot be processed and is removed: {Failure}",
                message.MessageId, endpointName, result.FailureText);
            await message.Settler.CompleteAsync(ct);
            return;
        }

        logger.LogWarning("Message {MessageId} on endpoint '{Name}' dead-lettered: {Failure}", message.MessageId, endpointName, result.FailureText);
        await message.Settler.DeadLetterAsync(Truncate(dead.Reason)!, Truncate(dead.Description), ct);
    }

    internal static string? Truncate(string? value)
        => value is { Length: > MaxDeadLetterPropertyLength } ? value[..MaxDeadLetterPropertyLength] : value;
}
