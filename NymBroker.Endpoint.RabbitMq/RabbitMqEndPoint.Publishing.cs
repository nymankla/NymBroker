using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace NymBroker.Endpoint.RabbitMq;

/// <summary>Publishing: <c>PostAsync</c>, <c>PostBatchAsync</c> and the publish channel they share.</summary>
public sealed partial class RabbitMqEndPoint
{
    public async Task PostAsync(byte[] message, CancellationToken ct = default)
    {
        var channel = await EnsurePublishChannelAsync(ct);
        await PublishAsync(channel, message, ct);
    }

    /// <summary>
    /// Publishes all messages, in order, then waits for all their confirmations, so a batch costs far less than one
    /// <see cref="PostAsync"/> each. Not atomic: if it throws, some messages may have been published.
    /// </summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        var channel = await EnsurePublishChannelAsync(ct);
        var published = new Task[messages.Count];
        for (var i = 0; i < messages.Count; i++)
            published[i] = PublishAsync(channel, messages[i], ct).AsTask();
        await Task.WhenAll(published);
    }

    private ValueTask PublishAsync(IChannel channel, byte[] message, CancellationToken ct)
        => channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: _settings.WriteQueueName,
            mandatory: false,
            basicProperties: _settings.DurablePublish ? PersistentMessage : TransientMessage,
            body: message,
            cancellationToken: ct);

    /// <summary>
    /// Disposes the publish channel the server or a lost connection has closed, before it is replaced (#216): dropping
    /// the reference left it undisposed. Must be called while holding <see cref="_publishChannelLock"/>.
    /// </summary>
    private async Task DisposeClosedPublishChannelAsync()
    {
        if (_publishChannel is not { } closed) return;
        _publishChannel = null;
        try
        {
            await closed.DisposeAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "RabbitMQ [{Name}] could not dispose the closed publish channel", _name);
        }
    }

    private async Task<IChannel> EnsurePublishChannelAsync(CancellationToken ct)
    {
        if (_publishChannel?.IsOpen == true) return _publishChannel;

        await _publishChannelLock.WaitAsync(ct);
        try
        {
            if (_publishChannel?.IsOpen == true) return _publishChannel;

            await DisposeClosedPublishChannelAsync();
            var conn = _publishConnection = await _connections.GetAsync(_settings, RabbitMqConnectionRole.Publish, ct);
            _publishChannel = await conn.CreateChannelAsync(
                new CreateChannelOptions(publisherConfirmationsEnabled: _settings.DurablePublish, publisherConfirmationTrackingEnabled: _settings.DurablePublish),
                ct);
            await _publishChannel.QueueDeclareAsync(_settings.WriteQueueName, durable: true,
                exclusive: false, autoDelete: false, cancellationToken: ct);
            return _publishChannel;
        }
        finally
        {
            _publishChannelLock.Release();
        }
    }
}
