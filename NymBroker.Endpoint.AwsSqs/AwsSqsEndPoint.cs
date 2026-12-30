using System.Globalization;
using Amazon;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Resilience;
using NymBroker.Shared;

namespace NymBroker.Endpoint.AwsSqs;

/// <summary>
/// Amazon SQS queue endpoint (standard or FIFO). Pull-based: a long-polling loop receives up to
/// <see cref="AwsSqsSettings.MaxNumberOfMessages"/> messages, calls the broker for each, then settles the batch by the
/// returned <see cref="ProcessResult"/>s — Completed → deleted (one DeleteMessageBatch); Retry → visible again after
/// <see cref="AwsSqsSettings.RetryDelay"/>, so the queue's redrive policy dead-letters a message that keeps failing.
/// SQS cannot dead-letter a message on request, so <see cref="UsesNativeDeadLetter"/> is false and the broker's
/// dead-letter endpoint takes messages that can never succeed. The SQS client is thread-safe and long-lived; transient
/// faults are retried by the SDK, a failing receive by a backoff <see cref="RetryPolicy"/>.
/// </summary>
public sealed class AwsSqsEndPoint : IEndPointEventDriven, IDeferredEndPoint, IAsyncDisposable
{
    /// <summary>The longest per-message delay SQS allows, 15 minutes.</summary>
    private const int MaxDelaySeconds = 900;

    private readonly string _name;
    private readonly AwsSqsSettings _settings;
    private readonly ILogger<AwsSqsEndPoint> _logger;
    private readonly IAmazonSQS _client;
    private readonly RetryPolicy _receivePolicy;
    // Held while the endpoint starts, stops or is disposed. Never disposed: a call that waited for the dispose still releases it.
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    private readonly ListenerHandlers _handlers;

    private string? _queueUrl;
    private Listener? _listener;
    private volatile bool _loopFailed;
    private bool _disposed;   // only used while holding _lifecycleLock

    /// <summary>What exists only while the endpoint is listening.</summary>
    private sealed record Listener(CancellationTokenSource Cancellation, Task Loop);

    public AwsSqsEndPoint(string name, AwsSqsSettings settings, ILogger<AwsSqsEndPoint> logger, EndpointMode mode = EndpointMode.ReadWrite)
        : this(name, settings, logger, mode, CreateClient(settings, name))
    {
    }

    internal AwsSqsEndPoint(string name, AwsSqsSettings settings, ILogger<AwsSqsEndPoint> logger, EndpointMode mode, IAmazonSQS client)
    {
        settings.Validate(name);
        _name = name;
        _settings = settings;
        _logger = logger;
        _client = client;
        _handlers = new ListenerHandlers(name, logger);
        Mode = mode;
        _queueUrl = settings.QueueUrl;

        if (mode != EndpointMode.ReadOnly)
            _logger.LogWarning(
                "AWS SQS endpoint '{Name}': PostDeferredAsync holds {Which} in this process's memory, and those still waiting are lost when the process stops or crashes",
                name, settings.IsFifo ? "every message, because a FIFO queue has no per-message delay," : "a message deferred over 15 minutes, the SQS limit,");

        _receivePolicy = CreateReceivePolicy();
    }

    private RetryPolicy CreateReceivePolicy() => new(new RetryOptions
    {
        MaxRetryAttempts = int.MaxValue,
        Delay = TimeSpan.FromSeconds(1),
        MaxDelay = TimeSpan.FromSeconds(30),
        BackoffType = RetryBackoffType.Exponential,
        UseJitter = true,
        OnRetry = args =>
        {
            _logger.LogError(args.Exception, "AWS SQS endpoint '{Name}' receive failed (attempt {Attempt}); retrying in {Delay}",
                _name, args.AttemptNumber + 1, args.Delay);
            return ValueTask.CompletedTask;
        }
    });

    public EndpointMode Mode { get; }

    /// <summary>False: SQS has no "dead-letter this message" call; failures go to the broker's dead-letter endpoint.</summary>
    public bool UsesNativeDeadLetter => false;

    public Task PostAsync(byte[] message, CancellationToken ct = default) => SendAsync(message, delaySeconds: null, ct);

    /// <summary>
    /// Sent with <c>DelaySeconds</c>, rounded up to a whole second so the message is never early. Throws
    /// <see cref="NotSupportedException"/> for a deferral over 15 minutes, the SQS limit, and for a FIFO queue, where
    /// SQS has no per-message delay; the broker then holds the message in memory.
    /// </summary>
    public Task PostDeferredAsync(byte[] message, DateTimeOffset deliverAt, CancellationToken ct = default)
    {
        if (_settings.IsFifo)
            throw new NotSupportedException($"AWS SQS endpoint '{_name}' is a FIFO queue, which has no per-message delay, so it cannot defer a message.");

        var delay = Math.Ceiling((deliverAt - DateTimeOffset.UtcNow).TotalSeconds);
        if (delay > MaxDelaySeconds)
            throw new NotSupportedException(
                $"AWS SQS endpoint '{_name}' cannot defer a message to {deliverAt:O}: SQS allows at most {MaxDelaySeconds} seconds.");

        return SendAsync(message, Math.Max(0, (int)delay), ct);
    }

    private async Task SendAsync(byte[] message, int? delaySeconds, CancellationToken ct)
    {
        var (body, isBase64) = SqsWireFormat.Encode(message);
        var request = new SendMessageRequest
        {
            QueueUrl = await GetQueueUrlAsync(ct),
            MessageBody = body,
            MessageAttributes = SqsWireFormat.Attributes(isBase64),
            DelaySeconds = delaySeconds
        };
        if (_settings.IsFifo)
            (request.MessageGroupId, request.MessageDeduplicationId) = SqsWireFormat.FifoIds(message, _settings.MessageGroupId);

        await _client.SendMessageAsync(request, ct);
    }

    /// <summary>
    /// Sends in SendMessageBatch requests of up to 10 messages, in order. <b>Not atomic</b>: SQS accepts or rejects each
    /// entry separately. If an entry fails, the remaining requests are not sent and an <see cref="InvalidOperationException"/>
    /// lists the failed entries; the messages before them (and the other entries of that request) were sent.
    /// </summary>
    public async Task PostBatchAsync(IReadOnlyList<byte[]> messages, CancellationToken ct = default)
    {
        if (messages.Count == 0) return;
        var queueUrl = await GetQueueUrlAsync(ct);
        var sent = 0;

        foreach (var chunk in SqsWireFormat.Chunk(messages))
        {
            var entries = BatchEntries(chunk);
            var response = await _client.SendMessageBatchAsync(new SendMessageBatchRequest(queueUrl, entries), ct);
            if (response.Failed is { Count: > 0 } failed)
            {
                var details = string.Join("; ", failed.Select(f => $"message {sent + int.Parse(f.Id, CultureInfo.InvariantCulture)}: {f.Code} {f.Message}"));
                throw new InvalidOperationException(
                    $"AWS SQS endpoint '{_name}' could not send {failed.Count} of {messages.Count} message(s); later messages were not sent. {details}");
            }
            sent += chunk.Count;
        }
    }

    /// <summary>The request entries of one chunk; the entry id is the index in the chunk, so a failure can name its message.</summary>
    private List<SendMessageBatchRequestEntry> BatchEntries(IReadOnlyList<(byte[] Original, string Body, bool IsBase64)> chunk)
    {
        var entries = new List<SendMessageBatchRequestEntry>(chunk.Count);
        for (var i = 0; i < chunk.Count; i++)
        {
            var (original, body, isBase64) = chunk[i];
            var entry = new SendMessageBatchRequestEntry(i.ToString(CultureInfo.InvariantCulture), body) { MessageAttributes = SqsWireFormat.Attributes(isBase64) };
            if (_settings.IsFifo)
                (entry.MessageGroupId, entry.MessageDeduplicationId) = SqsWireFormat.FifoIds(original, _settings.MessageGroupId);
            entries.Add(entry);
        }
        return entries;
    }

    public async Task StartListeningAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken ct)
    {
        if (_handlers.IsCalledByHandler) ThrowIfListening();   // it can't wait for a stop, which waits for it
        await _lifecycleLock.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ThrowIfListening();

            // Our own token: the one passed in is the broker's startup token, which stopping does not cancel.
            var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var token = cancellation.Token;
            var marked = _handlers.Mark(handler);
            _loopFailed = false;
            _listener = new Listener(cancellation, Task.Run(() => RunListenerAsync(marked, token), CancellationToken.None));
            _logger.LogInformation("AWS SQS endpoint '{Name}' listening on '{Queue}'", _name, _settings.DisplayName);
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private void ThrowIfListening()
    {
        if (_listener is not null)
            throw new InvalidOperationException($"AWS SQS endpoint '{_name}' is already listening.");
    }

    /// <summary>
    /// Stops receiving and waits for the batch in progress: handled messages are settled, messages not yet handled are
    /// made visible again at once, so no handler runs after this returns. Called by one of this endpoint's
    /// handlers it returns after 3 seconds at the latest, and the stop goes on in the background.
    /// </summary>
    public Task StopListeningAsync() => _handlers.StopAsync(StopInTurnAsync);

    private async Task StopInTurnAsync()
    {
        await _lifecycleLock.WaitAsync();
        try
        {
            await StopListenerAsync();
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    // Must be called while holding _lifecycleLock.
    private async Task StopListenerAsync()
    {
        if (_listener is not { } listener) return;
        try
        {
            listener.Cancellation.Cancel();   // throws when a callback that a handler registered does
        }
        finally
        {
            await listener.Loop;
            _listener = null;
            listener.Cancellation.Dispose();
        }
    }

    [Obsolete("Call HealthCheckAsync. HealthCheck blocks the calling thread until the check finishes.")]
    public IHealthCheckResult HealthCheck() => HealthCheckAsync().GetAwaiter().GetResult();

    public Task<IHealthCheckResult> HealthCheckAsync(CancellationToken cancellationToken = default)
    {
        if (_loopFailed)
            return Task.FromResult(HealthCheckResult.Unhealthy($"AWS SQS endpoint '{_name}' listener stopped unexpectedly"));

        return HealthCheckResult.FromProbeAsync("AWS SQS", _name, _logger, async ct =>
            await _client.GetQueueAttributesAsync(new GetQueueAttributesRequest
            {
                QueueUrl = await GetQueueUrlAsync(ct),
                AttributeNames = ["ApproximateNumberOfMessages"]
            }, ct), cancellationToken: cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        await _lifecycleLock.WaitAsync();
        try
        {
            _disposed = true;
            using (_client)   // disposed also when the stop fails
                await StopListenerAsync();
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    private async Task RunListenerAsync(Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken token)
    {
        try
        {
            var request = await CreateReceiveRequestAsync(token);

            while (!token.IsCancellationRequested)
            {
                var response = await _receivePolicy.ExecuteAsync(async t => await _client.ReceiveMessageAsync(request, t), token);
                if (response.Messages is { Count: > 0 } messages)   // empty: the long poll timed out, receive again
                    await HandleBatchAsync(request.QueueUrl, messages, handler, token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception ex) when (token.IsCancellationRequested)
        {
            // The SDK may report a request interrupted by the stop as another exception type.
            _logger.LogDebug(ex, "AWS SQS endpoint '{Name}' listener loop ended while stopping", _name);
        }
        catch (Exception ex)
        {
            _loopFailed = true;
            _logger.LogCritical(ex, "AWS SQS endpoint '{Name}' listener loop terminated unexpectedly", _name);
        }
    }

    private async Task<ReceiveMessageRequest> CreateReceiveRequestAsync(CancellationToken token) => new()
    {
        QueueUrl = await _receivePolicy.ExecuteAsync(async t => await GetQueueUrlAsync(t), token),
        MaxNumberOfMessages = _settings.MaxNumberOfMessages,
        WaitTimeSeconds = _settings.WaitTimeSeconds,
        VisibilityTimeout = _settings.VisibilityTimeout is { } v ? (int)v.TotalSeconds : null,
        MessageAttributeNames = [SqsWireFormat.EncodingAttribute],
        MessageSystemAttributeNames = ["ApproximateReceiveCount"]
    };

    private async Task HandleBatchAsync(string queueUrl, List<Message> messages,
        Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken token)
    {
        var outcomes = new ProcessResult?[messages.Count];   // null: not handled (stopping)

        await Parallel.ForAsync(0, messages.Count, new ParallelOptions { MaxDegreeOfParallelism = _settings.MaxConcurrentCalls },
            async (i, _) => outcomes[i] = await HandleOneAsync(messages[i], handler, token));

        // Not the stop token: a handled message must still be settled, or a stop right after handling would deliver it again.
        await SettleAsync(queueUrl, messages, outcomes);
    }

    /// <summary>The outcome of one message, or null when it was not handled because the endpoint is stopping.</summary>
    private async Task<ProcessResult?> HandleOneAsync(Message message, Func<byte[], CancellationToken, Task<ProcessResult>> handler, CancellationToken token)
    {
        if (token.IsCancellationRequested) return null;
        if (DecodeOrRetry(message, out var body) is { } undecodable) return undecodable;
        ProcessResult result;
        try
        {
            result = await EndpointHandler.InvokeAsync(handler, body, _logger, _name, token, message.MessageId);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return null;   // the handler saw the stop: leave the message for redelivery
        }

        if (result is not ProcessResult.Completed)
        {
            // A DeadLetter result only reaches here from a custom handler (the broker dead-letters itself for
            // this endpoint); SQS can't dead-letter on request, so it is retried and redrive takes over.
            _logger.LogWarning("Message {MessageId} on endpoint '{Name}' will be redelivered (receive {ReceiveCount}): {Failure}",
                message.MessageId, _name, ReceiveCount(message), result.FailureText);
        }
        return result;
    }

    /// <summary>
    /// Decodes the body, or returns a <see cref="ProcessResult.Retry"/> for a body that can't be decoded (#212): it is
    /// left to the queue's redrive policy like any other failing message, and the rest of the batch is still handled.
    /// </summary>
    private ProcessResult.Retry? DecodeOrRetry(Message message, out byte[] body)
    {
        try
        {
            body = SqsWireFormat.Decode(message);
            return null;
        }
        catch (Exception ex) when (ex is FormatException or ArgumentNullException)
        {
            body = [];
            _logger.LogError(ex, "Message {MessageId} on endpoint '{Name}' could not be decoded and will be redelivered (receive {ReceiveCount})",
                message.MessageId, _name, ReceiveCount(message));
            return new ProcessResult.Retry(ex);
        }
    }

    private async Task SettleAsync(string queueUrl, List<Message> messages, ProcessResult?[] outcomes)
    {
        var delete = new List<DeleteMessageBatchRequestEntry>();
        var retry = new List<ChangeMessageVisibilityBatchRequestEntry>();
        var release = new List<ChangeMessageVisibilityBatchRequestEntry>();

        for (var i = 0; i < messages.Count; i++)
        {
            var id = i.ToString(CultureInfo.InvariantCulture);
            var receipt = messages[i].ReceiptHandle;
            // Null: not handled because the endpoint is stopping. Retry, or a custom handler's DeadLetter (SQS can't
            // dead-letter on request): back after RetryDelay, and the queue's redrive policy takes over.
            if (outcomes[i] is not { } result)
                release.Add(new ChangeMessageVisibilityBatchRequestEntry(id, receipt) { VisibilityTimeout = 0 });
            else if (result is ProcessResult.Completed)
                delete.Add(new DeleteMessageBatchRequestEntry(id, receipt));
            else
                retry.Add(new ChangeMessageVisibilityBatchRequestEntry(id, receipt) { VisibilityTimeout = (int)_settings.RetryDelay.TotalSeconds });
        }

        if (delete.Count > 0)
            await SettleBatchAsync("delete", messages, async () =>
                (await _client.DeleteMessageBatchAsync(new DeleteMessageBatchRequest(queueUrl, delete), CancellationToken.None)).Failed);
        if (retry.Count > 0)
            await SettleBatchAsync("return for retry", messages, async () =>
                (await _client.ChangeMessageVisibilityBatchAsync(new ChangeMessageVisibilityBatchRequest(queueUrl, retry), CancellationToken.None)).Failed);
        if (release.Count > 0)
            await SettleBatchAsync("release on stop", messages, async () =>
                (await _client.ChangeMessageVisibilityBatchAsync(new ChangeMessageVisibilityBatchRequest(queueUrl, release), CancellationToken.None)).Failed);
    }

    private async Task SettleBatchAsync(string action, List<Message> messages, Func<Task<List<BatchResultErrorEntry>?>> call)
    {
        try
        {
            foreach (var failure in await call() ?? [])
                _logger.LogError("AWS SQS endpoint '{Name}' could not {Action} message {MessageId}: {Code} {Error}; it is redelivered when its visibility timeout expires",
                    _name, action, messages[int.Parse(failure.Id, CultureInfo.InvariantCulture)].MessageId, failure.Code, failure.Message);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "AWS SQS endpoint '{Name}' could not {Action} {Count} message(s); they are redelivered when their visibility timeout expires",
                _name, action, messages.Count);
        }
    }

    private async Task<string> GetQueueUrlAsync(CancellationToken ct)
        => _queueUrl ??= (await _client.GetQueueUrlAsync(new GetQueueUrlRequest(_settings.QueueName), ct)).QueueUrl;

    private static string? ReceiveCount(Message message)
        => message.Attributes?.GetValueOrDefault("ApproximateReceiveCount");

    private static AmazonSQSClient CreateClient(AwsSqsSettings settings, string name)
    {
        settings.Validate(name);
        var config = new AmazonSQSConfig();
        if (settings.ServiceUrl is not null)
        {
            config.ServiceURL = settings.ServiceUrl;
            config.AuthenticationRegion = settings.Region ?? "us-east-1";   // signing needs a region; local servers accept any
        }
        else if (settings.Region is not null)
            config.RegionEndpoint = RegionEndpoint.GetBySystemName(settings.Region);

        return settings.Credentials is not null ? new AmazonSQSClient(settings.Credentials, config) : new AmazonSQSClient(config);
    }
}
