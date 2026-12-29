// Calls a consumer's ConsumeAsync for its message type. An alias, so a compiled call needs no wrapper.
global using ConsumerCall = System.Func<NymBroker.Core.Consume.IMessageConsumer, object, NymBroker.Core.Message.IMessageContext, System.Threading.CancellationToken, System.Threading.Tasks.Task>;

using NymBroker.Core.Consume;
using NymBroker.Core.Resilience;

namespace NymBroker.Core.Impl;

/// <summary>The consumer of one message type, as it was registered.</summary>
/// <param name="ServiceKey">Its DI key, the consumer's class name.</param>
/// <param name="Call">Calls the consumer; null = a call built by reflection.</param>
/// <param name="RetryOnFailure">A message it failed on may be redelivered (<see cref="ConsumerOptions.RetryOnFailure"/>).</param>
internal sealed record RegisteredConsumer(Type MessageType, string ServiceKey, ConsumerCall? Call, bool RetryOnFailure, ConsumerResilience Resilience);

/// <summary>A consumer's timeout and circuit breaker (#134) and its rate and concurrency limit (#136), shared by every message type it consumes.</summary>
internal sealed record ConsumerResilience(TimeSpan? Timeout, CircuitBreaker? Breaker, ThrottleGate? Throttle)
{
    /// <summary>The one instance for every consumer without a timeout, breaker or limit.</summary>
    public static readonly ConsumerResilience None = new(null, null, null);
}
