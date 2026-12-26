using Microsoft.Extensions.Logging;
using NymBroker.Core.Aggregator;
using NymBroker.Core.PubSub;
using NymBroker.Core.Serialize;
using NymBroker.Core.Splitter;

namespace NymBroker.Core.Impl;

/// <summary>
/// The classes a broker consists of, put together once per broker. They depend on each other in the order they are created
/// here, never on <see cref="NymBrokerImpl"/>, and all log with its logger, because applications filter on that category.
/// </summary>
internal sealed class BrokerComponents
{
    public BrokerComponents(
        MessageSerializerJson serializer,
        IAggregator aggregator,
        MessageTypeRegistry messageTypes,
        ConsumerDispatcher consumerDispatcher,
        SubscriberDispatcher subscriberDispatcher,
        ILogger logger,
        ISplitter splitter,
        ICompressor compressor,
        TimeProvider time)
    {
        Compressor = compressor;
        Schedules = new ScheduledActionRunner(logger);
        Health = new BrokerHealthChecker(Endpoints, logger);
        Listeners = new EndpointListeners(Endpoints, logger);
        Tracing = new MessageTracing(serializer);
        Consumers = new ConsumerInvoker(consumerDispatcher, logger);

        var parts = new MessageSplitter(Protection, Tracing, splitter, compressor, time, logger);
        Sender = new MessageSender(Endpoints, Writer, Protection, Tracing, parts, serializer, time, logger);
        WireTaps = new WireTaps(Endpoints, Sender, logger);

        Decoder = new MessageDecoder(serializer, Protection);
        Router = new MessageRouter(messageTypes, Decoder);
        Splits = new SplitMessageReceiver(Decoder, aggregator, compressor, Endpoints, Protection, logger);
        Claims = new IdempotencyClaims(logger);
        var deadLetters = new DeadLetterHandler(Endpoints, Sender, Protection, Tracing, time, logger);
        Forwarder = new MessageForwarder(Endpoints, Sender, Tracing, subscriberDispatcher, deadLetters, logger);
        Processor = new MessageProcessor(messageTypes, Tracing, WireTaps, Decoder, Splits, Claims, Router, Forwarder, Consumers, deadLetters, time, logger);
    }

    public EndpointRegistry Endpoints { get; } = new();
    public EndpointWriter Writer { get; } = new();
    public EndpointProtection Protection { get; } = new();
    public ICompressor Compressor { get; }

    public ScheduledActionRunner Schedules { get; }
    public BrokerHealthChecker Health { get; }
    public EndpointListeners Listeners { get; }
    public MessageTracing Tracing { get; }
    public ConsumerInvoker Consumers { get; }

    public MessageSender Sender { get; }
    public WireTaps WireTaps { get; }

    public MessageDecoder Decoder { get; }
    public MessageRouter Router { get; }
    public SplitMessageReceiver Splits { get; }
    public IdempotencyClaims Claims { get; }
    public MessageForwarder Forwarder { get; }
    public MessageProcessor Processor { get; }
}
