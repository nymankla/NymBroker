using NymBroker.Core.Endpoint;

namespace NymBroker.Endpoint.RabbitMq;

public sealed class RabbitMqSettings
{
    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string User { get; set; } = "guest";
    public string Password { get; set; } = "guest";
    public string VirtualHost { get; set; } = "/";

    /// <summary>
    /// Connect over TLS (AMQPS). Also set <see cref="Port"/> to the broker's TLS port (5671 by default). The server
    /// certificate is always verified: it must chain to a CA the machine trusts and match <see cref="TlsServerName"/>.
    /// </summary>
    public bool UseTls { get; set; }

    /// <summary>The name the server certificate must match. Defaults to <see cref="HostName"/>.</summary>
    public string? TlsServerName { get; set; }

    /// <summary>Path to a PKCS#12 (.pfx) client certificate for mutual TLS. Optional.</summary>
    public string? ClientCertificatePath { get; set; }

    /// <summary>Password of <see cref="ClientCertificatePath"/>. Keep it out of config files (use a secret store).</summary>
    public string? ClientCertificatePassword { get; set; }
    public string ReadQueueName { get; set; } = string.Empty;
    public string WriteQueueName { get; set; } = string.Empty;

    /// <summary>Seconds before attempting reconnect after connection loss; at least 1. Default 5.</summary>
    public int ReconnectDelaySeconds { get; set; } = 5;

    /// <summary>
    /// ACK every N messages with multiple=true instead of one per message, and after a second without new messages, so
    /// a partial batch isn't left unacked while traffic is quiet. Higher values reduce broker round-trips at the cost of
    /// larger redelivery windows on crash. Requires ConsumerDispatchConcurrency=1 (the default).
    /// </summary>
    public int BatchAckSize { get; set; } = 1;

    /// <summary>
    /// How many unacknowledged messages RabbitMQ delivers to this endpoint at a time, 0–65535 (0 means no limit). Default 100.
    /// Messages beyond the limit stay in the queue, where they use no memory here and can go to other instances. A delivered
    /// message must be acked within the server's consumer timeout where it applies (30 minutes by default), so keep
    /// <see cref="PrefetchCount"/> × handler time below it. Acks are sent at least every <see cref="PrefetchCount"/> messages,
    /// even if <see cref="BatchAckSize"/> is higher.
    /// </summary>
    public int PrefetchCount { get; set; } = 100;

    /// <summary>
    /// When true (default), messages are published as persistent and <c>PostAsync</c> returns once RabbitMQ has confirmed
    /// them, so a message that was posted survives a broker restart and a failed publish throws. If the queue has been
    /// deleted meanwhile, it is declared again and the message is sent once more. False publishes without any of this: much
    /// faster, but a message can be lost without the caller knowing.
    /// </summary>
    public bool DurablePublish { get; set; } = true;

    /// <summary>
    /// When true (default), a message whose handler fails after it was already redelivered is nacked
    /// with requeue=false (dead-lettered if the queue has a DLX) instead of being requeued forever.
    /// </summary>
    public bool RejectRedeliveredFailures { get; set; } = true;

    /// <summary>
    /// When true (default), failed messages are settled by RabbitMQ: consumer failures are requeued (see
    /// <see cref="RejectRedeliveredFailures"/>) and messages that can never succeed are rejected without requeue, so they
    /// reach the queue's dead-letter exchange. When false, the broker posts failures to its own dead-letter endpoint
    /// (<c>WithDeadLetterEndpoint</c>) and the message is acked.
    /// </summary>
    public bool UseNativeDeadLetter { get; set; } = true;

    /// <summary>
    /// Throws for settings the endpoint can't work with. An empty queue name would make RabbitMQ declare a new
    /// server-named queue: posts would be confirmed and routed nowhere, and the listener would consume from an empty
    /// queue, both without an error (#215).
    /// </summary>
    internal void Validate(string name, EndpointMode mode)
    {
        if (PrefetchCount is < 0 or > ushort.MaxValue)
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': PrefetchCount must be between 0 and {ushort.MaxValue}.");
        // 0 gave the unlimited reconnect policy no delay: a tight loop while the broker is down (#218).
        if (ReconnectDelaySeconds < 1)
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': ReconnectDelaySeconds must be at least 1.");
        if (mode != EndpointMode.ReadOnly && string.IsNullOrWhiteSpace(WriteQueueName))
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': WriteQueueName is required when the endpoint can write (mode {mode}); use EndpointMode.ReadOnly for an endpoint that only consumes.");
        if (mode != EndpointMode.WriteOnly && string.IsNullOrWhiteSpace(ReadQueueName))
            throw new InvalidOperationException($"RabbitMQ endpoint '{name}': ReadQueueName is required when the endpoint can read (mode {mode}); use EndpointMode.WriteOnly for an endpoint that only publishes.");
    }
}
