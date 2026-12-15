using RabbitMQ.Client;

namespace NymBroker.Endpoint.RabbitMq;

/// <summary>
/// One consumer on one channel, with the acks waiting to be sent. Together, because a delivery tag is only valid on
/// the channel it came from and acks are sent for all tags up to one: a new channel starts with a new, empty batch
/// (#165). The ack members must be called while holding the endpoint's delivery lock.
/// </summary>
internal sealed class RabbitMqSubscription(IChannel channel)
{
    private ulong _lastGoodTag;

    public IChannel Channel => channel;

    /// <summary>Null until the server has accepted the consumer.</summary>
    public string? ConsumerTag { get; set; }

    /// <summary>Handled messages whose ack has not been sent.</summary>
    public int PendingAcks { get; private set; }

    /// <summary>Adds the message to the batch, and sends the batch when it has <paramref name="batchSize"/> messages.</summary>
    public async Task AckAsync(ulong deliveryTag, int batchSize)
    {
        _lastGoodTag = deliveryTag;
        if (++PendingAcks >= batchSize)
            await FlushAcksAsync();
    }

    public async Task FlushAcksAsync()
    {
        if (PendingAcks == 0) return;
        await channel.BasicAckAsync(_lastGoodTag, multiple: true, cancellationToken: CancellationToken.None);
        PendingAcks = 0;
    }
}
