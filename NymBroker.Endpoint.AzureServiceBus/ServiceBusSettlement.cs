using System.Collections.Concurrent;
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

/// <summary>
/// The endpoint a message is settled for: where to log, and, when it reads the dead-letter queue, the failed attempts
/// of the messages read from it (null otherwise).
/// </summary>
internal sealed record ServiceBusSettlementEndpoint(ILogger Logger, string Name, DeadLetterQueueRetries? DeadLetterQueue);

/// <summary>One received message to settle.</summary>
internal readonly record struct ServiceBusSettlementMessage(IServiceBusMessageSettler Settler, string? MessageId, int DeliveryCount,
    long SequenceNumber);

/// <summary>
/// Counts the failed attempts of each message read from a dead-letter queue, by sequence number (#213). Service Bus
/// never dead-letters a message that is already in the dead-letter queue, so nothing else ends its retries. Its
/// <c>DeliveryCount</c> can't be used: it carries the count from the queue it was dead-lettered from (a message moved
/// for MaxDeliveryCountExceeded arrives already past the limit), and the emulator doesn't raise it on an abandon. The
/// count is in memory, so a restart starts it again.
/// </summary>
internal sealed class DeadLetterQueueRetries
{
    /// <summary>How many times a message read from the dead-letter queue may fail before it is removed.</summary>
    internal const int MaxAttempts = 10;

    private readonly ConcurrentDictionary<long, int> _attempts = new();

    /// <summary>Records a failed attempt; true, and forgotten, once the message has failed <see cref="MaxAttempts"/> times.</summary>
    public bool FailedTooOften(long sequenceNumber, out int attempts)
    {
        attempts = _attempts.AddOrUpdate(sequenceNumber, 1, static (_, count) => count + 1);
        if (attempts < MaxAttempts) return false;
        Forget(sequenceNumber);
        return true;
    }

    /// <summary>The message was settled: its count is no longer needed.</summary>
    public void Forget(long sequenceNumber) => _attempts.TryRemove(sequenceNumber, out _);
}

/// <summary>Maps a <see cref="ProcessResult"/> to a Service Bus settlement.</summary>
internal static class ServiceBusSettlement
{
    /// <summary>Service Bus limits the dead-letter reason and description properties to 4 KB each.</summary>
    internal const int MaxDeadLetterPropertyLength = 4096;

    /// <summary>A switch expression on purpose: the compiler reports a case it misses, which it does not for a switch statement (#164).</summary>
    internal static Task SettleAsync(ProcessResult result, ServiceBusSettlementEndpoint endpoint, ServiceBusSettlementMessage message,
        CancellationToken ct) => result switch
        {
            ProcessResult.Completed => CompleteAsync(endpoint, message, ct),
            ProcessResult.Retry retry => endpoint.DeadLetterQueue is { } retries
                ? RetryFromDeadLetterQueueAsync(retry, retries, endpoint, message, ct)
                : AbandonAsync(retry, endpoint, message, ct),
            ProcessResult.DeadLetter dead => DeadLetterAsync(dead, endpoint, message, ct)
        };

    private static Task CompleteAsync(ServiceBusSettlementEndpoint endpoint, ServiceBusSettlementMessage message, CancellationToken ct)
    {
        endpoint.DeadLetterQueue?.Forget(message.SequenceNumber);
        return message.Settler.CompleteAsync(ct);
    }

    /// <summary>
    /// A message from the dead-letter queue is not abandoned, which would deliver it again at once, forever (#213): it is
    /// left locked, so it comes back when the lock expires (<c>LockDuration</c>), and is removed after
    /// <see cref="DeadLetterQueueRetries.MaxAttempts"/> failed attempts.
    /// </summary>
    private static Task RetryFromDeadLetterQueueAsync(ProcessResult.Retry retry, DeadLetterQueueRetries retries,
        ServiceBusSettlementEndpoint endpoint, ServiceBusSettlementMessage message, CancellationToken ct)
    {
        ProcessResult result = retry;
        if (retries.FailedTooOften(message.SequenceNumber, out var attempts))
        {
            endpoint.Logger.LogError("Message {MessageId} read from the dead-letter queue of endpoint '{Name}' failed {Attempts} times and is removed: {Failure}",
                message.MessageId, endpoint.Name, attempts, result.FailureText);
            return message.Settler.CompleteAsync(ct);
        }

        endpoint.Logger.LogWarning("Message {MessageId} read from the dead-letter queue of endpoint '{Name}' failed (attempt {Attempt} of {MaxAttempts}); it is delivered again when its lock expires: {Failure}",
            message.MessageId, endpoint.Name, attempts, DeadLetterQueueRetries.MaxAttempts, result.FailureText);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Abandons the message so Service Bus redelivers it; the entity's MaxDeliveryCount dead-letters it (reason
    /// "MaxDeliveryCountExceeded") once it keeps failing.
    /// </summary>
    private static Task AbandonAsync(ProcessResult.Retry retry, ServiceBusSettlementEndpoint endpoint, ServiceBusSettlementMessage message,
        CancellationToken ct)
    {
        ProcessResult result = retry;
        endpoint.Logger.LogWarning("Message {MessageId} on endpoint '{Name}' abandoned for redelivery (delivery {DeliveryCount}): {Failure}",
            message.MessageId, endpoint.Name, message.DeliveryCount, result.FailureText);
        return message.Settler.AbandonAsync(ct);
    }

    private static async Task DeadLetterAsync(ProcessResult.DeadLetter dead, ServiceBusSettlementEndpoint endpoint, ServiceBusSettlementMessage message,
        CancellationToken ct)
    {
        ProcessResult result = dead;
        var (logger, endpointName, deadLetterQueue) = endpoint;
        if (deadLetterQueue is not null)
        {
            deadLetterQueue.Forget(message.SequenceNumber);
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
