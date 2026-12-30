using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Message;

namespace NymBroker.Endpoint.AzureServiceBus;

/// <summary>
/// Azure Service Bus queue or topic/subscription endpoint. Push-based: a <see cref="ServiceBusProcessor"/> (peek-lock,
/// manual settlement) calls the broker for each message and settles it by the returned <see cref="ProcessResult"/>:
/// Completed → complete, Retry → abandon (redelivered; the entity's MaxDeliveryCount dead-letters it), DeadLetter →
/// the entity's dead-letter queue with the reason. The client, sender and processor are long-lived and thread-safe.
/// Transient-fault retries are left to the SDK's built-in <see cref="ServiceBusRetryOptions"/>.
/// </summary>
public sealed class AzureServiceBusEndPoint : IEndPointEventDriven, IDeferredEndPoint, IAsyncDisposable
{
    private readonly string _name;
    private readonly AzureServiceBusSettings _settings;
    private readonly ILogger<AzureServiceBusEndPoint> _logger;
    private readonly Lazy<ServiceBusClient> _client;
    // False when the client comes from the builder's shared ServiceBusClients (#138), which disposes it.
    private readonly bool _ownsClient;
    private readonly Lazy<ServiceBusSender> _sender;
    private readonly DeadLetterQueueRetries? _deadLetterQueueRetries;
    // Held while the endpoint starts, stops or is disposed. Never disposed: a call that waited for the dispose still releases it.
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);

    private ServiceBusProcessor? _processor;
    private bool _disposed;   // only used while holding _lifecycleLock

    /// <summary>Creates the endpoint with a <see cref="ServiceBusClient"/> (one AMQP connection) of its own.</summary>
    public AzureServiceBusEndPoint(string name, AzureServiceBusSettings settings, ILogger<AzureServiceBusEndPoint> logger,
        EndpointMode mode = EndpointMode.ReadWrite)
        : this(name, settings, logger, mode, clients: null)
    {
    }

    /// <summary>
    /// Creates the endpoint on the client <paramref name="clients"/> holds for its namespace; <c>AddAzureServiceBusEndPoint</c>
    /// passes the container's shared instance, which disposes the clients. Null: a client of its own.
    /// </summary>
    internal AzureServiceBusEndPoint(string name, AzureServiceBusSettings settings, ILogger<AzureServiceBusEndPoint> logger,
        EndpointMode mode, ServiceBusClients? clients)
    {
        settings.Validate(name);
        _name = name;
        _settings = settings;
        _deadLetterQueueRetries = settings.ReadDeadLetterQueue ? new DeadLetterQueueRetries() : null;
        _logger = logger;
        Mode = mode;

        _ownsClient = clients is null;
        _client = new Lazy<ServiceBusClient>(() => clients?.Get(settings) ?? ServiceBusClients.Create(settings), LazyThreadSafetyMode.ExecutionAndPublication);
        _sender = new Lazy<ServiceBusSender>(() => _client.Value.CreateSender(_settings.SendEntity), LazyThreadSafetyMode.ExecutionAndPublication);
    }

    public EndpointMode Mode { get; }

    /// <summary>Service Bus has its own dead-letter queue per queue / subscription.</summary>
    public bool UsesNativeDeadLetter => _settings.UseNativeDeadLetter;

    public Task PostAsync(byte[] message, CancellationToken ct = default)
        => _sender.Value.SendMessageAsync(CreateMessage(message), ct);

    /// <summary>Sent with <see cref="ServiceBusMessage.ScheduledEnqueueTime"/>: Service Bus stores it and enqueues it when due.</summary>
    public Task PostDeferredAsync(byte[] message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        var scheduled = CreateMessage(message);
        scheduled.ScheduledEnqueueTime = deliverAt;
        return _sender.Value.SendMessageAsync(scheduled, ct);
    }

    /// <summary>
    /// Sends the messages in as few <see cref="ServiceBusMessageBatch"/>es as their size allows, in order. Each Service Bus
    /// batch is atomic; when a batch is full a new one is started, so a large post is atomic per chunk, not as a whole.
    /// </summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;

        var sender = _sender.Value;
        var batch = await sender.CreateMessageBatchAsync(ct);
        try
        {
            foreach (var body in messages)
                batch = await AddToBatchAsync(sender, batch, body, ct);

            if (batch.Count > 0)
                await sender.SendMessagesAsync(batch, ct);
        }
        finally
        {
            batch.Dispose();
        }
    }

    /// <summary>
    /// Adds the message to the batch; when the batch is full, sends it and returns a new batch that holds the message.
    /// Throws when the message does not fit even in an empty batch.
    /// </summary>
    private async Task<ServiceBusMessageBatch> AddToBatchAsync(ServiceBusSender sender, ServiceBusMessageBatch batch, byte[] body, CancellationToken ct)
    {
        var message = CreateMessage(body);
        if (batch.TryAddMessage(message))
            return batch;

        var maxSize = batch.MaxSizeInBytes;
        if (batch.Count > 0)
        {
            await sender.SendMessagesAsync(batch, ct);
            batch.Dispose();
            batch = await sender.CreateMessageBatchAsync(ct);
            if (batch.TryAddMessage(message))
                return batch;
            batch.Dispose();   // the caller disposes the batch it passed in
        }

        throw new InvalidOperationException(
            $"A message of {body.Length} bytes does not fit in a Service Bus batch (max {maxSize} bytes) on endpoint '{_name}'. Post it with splitThresholdBytes.");
    }

    private static ServiceBusMessage CreateMessage(byte[] body) => new(body) { ContentType = "application/json" };

    public async Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        await _lifecycleLock.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_processor is not null)
                throw new InvalidOperationException($"Azure Service Bus endpoint '{_name}' is already listening.");

            var processor = CreateProcessor(handler);
            await StartProcessorAsync(processor, ct);
            _processor = processor;
            _logger.LogInformation("Azure Service Bus endpoint '{Name}' listening on '{Entity}'{SubQueue}",
                _name, processor.EntityPath, _settings.ReadDeadLetterQueue ? " (dead-letter queue)" : "");
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private ServiceBusProcessor CreateProcessor(Func<byte[], CancellationToken, Task<ProcessResult>> handler)
    {
        var options = new ServiceBusProcessorOptions
        {
            AutoCompleteMessages = false,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            MaxConcurrentCalls = _settings.MaxConcurrentCalls,
            PrefetchCount = _settings.PrefetchCount,
            MaxAutoLockRenewalDuration = _settings.MaxAutoLockRenewalDuration,
            SubQueue = _settings.ReadDeadLetterQueue ? SubQueue.DeadLetter : SubQueue.None
        };

        var processor = _settings.QueueName is not null
            ? _client.Value.CreateProcessor(_settings.QueueName, options)
            : _client.Value.CreateProcessor(_settings.TopicName!, RequireSubscription(), options);

        processor.ProcessMessageAsync += args => OnMessageAsync(args, handler);
        processor.ProcessErrorAsync += OnErrorAsync;
        return processor;
    }

    /// <summary>Starts the receive loop in the background and returns; connection problems surface via ProcessErrorAsync.</summary>
    private static async Task StartProcessorAsync(ServiceBusProcessor processor, CancellationToken ct)
    {
        try
        {
            await processor.StartProcessingAsync(ct);
        }
        catch
        {
            await processor.DisposeAsync();   // not yet in _processor, so StopListeningAsync could not release it
            throw;
        }
    }

    /// <summary>Stops receiving and waits for in-flight handlers, so no handler runs after this returns.</summary>
    public async Task StopListeningAsync()
    {
        await _lifecycleLock.WaitAsync();
        try
        {
            await StopProcessorAsync();
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    // Must be called while holding _lifecycleLock.
    private async Task StopProcessorAsync()
    {
        if (_processor is null) return;
        try
        {
            await _processor.StopProcessingAsync();
        }
        finally
        {
            await _processor.DisposeAsync();
            _processor = null;
        }
    }

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken cancellationToken = default)
    {
        if (_processor is { IsProcessing: false, IsClosed: false })
            return Task.FromResult(HealthCheckResult.Unhealthy($"Azure Service Bus endpoint '{_name}' is not processing messages"));

        return HealthCheckResult.FromProbeAsync("Azure Service Bus", _name, _logger, ProbeAsync, cancellationToken: cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        await _lifecycleLock.WaitAsync();
        try
        {
            _disposed = true;
            await StopProcessorAsync();
            if (_sender.IsValueCreated)
                await _sender.Value.DisposeAsync();
            if (_ownsClient && _client.IsValueCreated)
                await _client.Value.DisposeAsync();
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private Task SettleAsync(ProcessResult result, ProcessMessageEventArgs args)
        => ServiceBusSettlement.SettleAsync(result, new ServiceBusSettlementEndpoint(_logger, _name, _deadLetterQueueRetries),
            new ServiceBusSettlementMessage(new ProcessMessageEventArgsSettler(args), args.Message.MessageId, args.Message.DeliveryCount,
                args.Message.SequenceNumber), CancellationToken.None);

    private async Task OnMessageAsync(ProcessMessageEventArgs args, Func<byte[], CancellationToken, Task<ProcessResult>> handler)
    {
        var message = args.Message;
        ProcessResult result;
        try
        {
            result = await EndpointHandler.InvokeAsync(handler, BuildBody(message, _settings.ReadDeadLetterQueue, _name), _logger, _name,
                args.CancellationToken, message.MessageId);
        }
        catch (OperationCanceledException) when (args.CancellationToken.IsCancellationRequested)
        {
            // Shutting down: leave the message unsettled; its lock expires and Service Bus redelivers it.
            return;
        }

        try
        {
            // Not args.CancellationToken: stopping the processor cancels it, and a handled message must still be settled —
            // otherwise a stop right after the handler finished would leave it in the queue to be delivered again.
            // StopProcessingAsync waits for this handler (settlement included), and the SDK's TryTimeout bounds the call.
            await SettleAsync(result, args);
        }
        catch (Exception ex)
        {
            // Typically a lost lock: the message is redelivered after the lock expires.
            _logger.LogError(ex, "Could not settle message {MessageId} ({Outcome}) on endpoint '{Name}'; it will be redelivered when its lock expires",
                message.MessageId, result.Value?.GetType().Name, _name);
        }
    }

    /// <summary>
    /// The body handed to the broker. Messages read from the dead-letter queue get the <c>deadLetter</c> block
    /// (reason, description, source, time, delivery count) so consumers see the same <c>context.DeadLetter</c> as for the
    /// broker's own dead-letter endpoint.
    /// </summary>
    internal static byte[] BuildBody(ServiceBusReceivedMessage message, bool readDeadLetterQueue, string endpointName)
    {
        var body = message.Body.ToArray();
        if (!readDeadLetterQueue) return body;

        var info = new DeadLetterInfo(
            message.DeadLetterReason ?? "Unknown",
            message.DeadLetterErrorDescription,
            null,
            string.IsNullOrEmpty(message.DeadLetterSource) ? endpointName : message.DeadLetterSource,
            message.EnqueuedTime.UtcDateTime,
            message.DeliveryCount);
        return DeadLetterEnvelope.Annotate(body, info);
    }

    private Task OnErrorAsync(ProcessErrorEventArgs args)
    {
        _logger.LogError(args.Exception, "Azure Service Bus error on endpoint '{Name}' ({ErrorSource}, entity '{EntityPath}')",
            _name, args.ErrorSource, args.EntityPath);
        return Task.CompletedTask;
    }

    private async Task ProbeAsync(CancellationToken ct)
    {
        var options = new ServiceBusReceiverOptions { SubQueue = _settings.ReadDeadLetterQueue ? SubQueue.DeadLetter : SubQueue.None };
        await using var receiver = _settings.QueueName is not null
            ? _client.Value.CreateReceiver(_settings.QueueName, options)
            : _settings.SubscriptionName is not null
                ? _client.Value.CreateReceiver(_settings.TopicName!, _settings.SubscriptionName, options)
                : null;

        if (receiver is not null)
        {
            _ = await receiver.PeekMessageAsync(cancellationToken: ct);
            return;
        }

        // Send-only topic endpoint: opening the sender link proves the namespace and topic are reachable.
        using var batch = await _sender.Value.CreateMessageBatchAsync(ct);
    }

    private string RequireSubscription()
        => _settings.SubscriptionName
           ?? throw new InvalidOperationException($"Azure Service Bus endpoint '{_name}' needs a SubscriptionName to receive from topic '{_settings.TopicName}'.");

    /// <summary>The client this endpoint uses: the builder's shared one, or its own (tests).</summary>
    internal ServiceBusClient Client => _client.Value;
}
