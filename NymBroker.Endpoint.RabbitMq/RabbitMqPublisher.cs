using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace NymBroker.Endpoint.RabbitMq;

/// <summary>Publishes to the endpoint's write queue, on one channel that it opens when it is first needed and replaces when it closes.</summary>
internal sealed class RabbitMqPublisher(string name, RabbitMqSettings settings, RabbitMqConnections connections, ILogger logger) : IAsyncDisposable
{
    private static readonly BasicProperties PersistentMessage = new() { Persistent = true };
    private static readonly BasicProperties TransientMessage = new();

    // Never disposed: a post that waited for the dispose still has to release it.
    private readonly SemaphoreSlim _channelLock = new(1, 1);
    private readonly CancellationTokenSource _disposing = new();   // never disposed either, it has no timer
    private IConnection? _connection;
    private IChannel? _channel;

    /// <summary>The connection the channel was last opened on; null before the first post.</summary>
    public IConnection? Connection => _connection;

    /// <summary>For the tests.</summary>
    public IChannel? Channel => _channel;

    public async ValueTask DisposeAsync()
    {
        // Ends the attempt of a post that is connecting, which can take a long time, and of those that wait for the lock.
        await _disposing.CancelAsync();
        await _channelLock.WaitAsync();
        try
        {
            if (_channel is not null) await _channel.DisposeAsync();
        }
        finally
        {
            _channelLock.Release();
        }
    }

    public async Task PostAsync(byte[] message, CancellationToken ct = default)
    {
        var channel = await EnsureChannelAsync(ct);
        try
        {
            await PublishAsync(channel, message, ct);
        }
        catch (PublishException ex) when (ex.IsReturn)
        {
            await PublishAsync(await DeclareMissingQueueAsync(1, ct), message, ct);
        }
    }

    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        var published = PublishAll(await EnsureChannelAsync(ct), messages, ct);
        try
        {
            await Task.WhenAll(published);
        }
        catch (PublishException) when (published.All(static task => task.IsCompletedSuccessfully || IsReturned(task)))
        {
            var returned = messages.Where((_, i) => IsReturned(published[i])).ToList();
            await Task.WhenAll(PublishAll(await DeclareMissingQueueAsync(returned.Count, ct), returned, ct));
        }
    }

    private Task[] PublishAll(IChannel channel, IReadOnlyList<byte[]> messages, CancellationToken ct)
    {
        var published = new Task[messages.Count];
        for (var i = 0; i < messages.Count; i++)
            published[i] = PublishAsync(channel, messages[i], ct).AsTask();
        return published;
    }

    private static bool IsReturned(Task published) => published.Exception?.InnerException is PublishException { IsReturn: true };

    /// <summary>
    /// RabbitMQ returned messages because the write queue is gone: it was declared when the channel was opened, and has been
    /// deleted or has expired since (#272). Declares it again, as the next connection would, so the caller can send them
    /// once more. A message that comes back a second time throws.
    /// </summary>
    private async Task<IChannel> DeclareMissingQueueAsync(int returned, CancellationToken ct)
    {
        logger.LogWarning("RabbitMQ [{Name}] queue '{Queue}' does not exist any more, so {Count} message(s) came back. Declaring it again and sending them once more. Messages that were waiting in the old queue are gone",
            name, settings.WriteQueueName, returned);
        var channel = await EnsureChannelAsync(ct);
        await DeclareWriteQueueAsync(channel, ct);
        return channel;
    }

    private Task DeclareWriteQueueAsync(IChannel channel, CancellationToken ct)
        => channel.QueueDeclareAsync(settings.WriteQueueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: ct);

    // Mandatory: without it, RabbitMQ also confirms a message that no queue takes. Only a confirmed publish can report it.
    private ValueTask PublishAsync(IChannel channel, byte[] message, CancellationToken ct)
        => channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: settings.WriteQueueName,
            mandatory: settings.DurablePublish,
            basicProperties: settings.DurablePublish ? PersistentMessage : TransientMessage,
            body: message,
            cancellationToken: ct);

    /// <summary>
    /// Disposes the publish channel the server or a lost connection has closed, before it is replaced (#216): dropping
    /// the reference left it undisposed. Must be called while holding <see cref="_channelLock"/>.
    /// </summary>
    private async Task DisposeClosedChannelAsync()
    {
        if (_channel is not { } closed) return;
        _channel = null;
        try
        {
            await closed.DisposeAsync();
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "RabbitMQ [{Name}] could not dispose the closed publish channel", name);
        }
    }

    private async Task<IChannel> EnsureChannelAsync(CancellationToken ct)
    {
        if (_channel?.IsOpen == true) return _channel;

        using var opening = CancellationTokenSource.CreateLinkedTokenSource(ct, _disposing.Token);
        try
        {
            return await OpenChannelOnceAsync(opening.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            ObjectDisposedException.ThrowIf(_disposing.IsCancellationRequested, typeof(RabbitMqEndPoint));
            throw;
        }
    }

    private async Task<IChannel> OpenChannelOnceAsync(CancellationToken ct)
    {
        await _channelLock.WaitAsync(ct);
        try
        {
            if (_channel?.IsOpen == true) return _channel;

            await DisposeClosedChannelAsync();
            _connection = await connections.GetAsync(settings, RabbitMqConnectionRole.Publish, ct);
            return _channel = await OpenChannelAsync(_connection, ct);
        }
        finally
        {
            _channelLock.Release();
        }
    }

    /// <summary>A channel whose queue exists. Others use it without the lock, so it is not shared before that.</summary>
    private async Task<IChannel> OpenChannelAsync(IConnection connection, CancellationToken ct)
    {
        var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: settings.DurablePublish, publisherConfirmationTrackingEnabled: settings.DurablePublish),
            ct);
        try
        {
            await DeclareWriteQueueAsync(channel, ct);
            return channel;
        }
        catch
        {
            await channel.DisposeAsync();
            throw;
        }
    }
}
