namespace NymBroker.Core.Factory.Configuration;

public sealed class TopicConfiguration
{
    public string TopicName { get; set; } = string.Empty;

    /// <summary>Message type name resolved via <see cref="NymBroker.Core.Impl.MessageTypeRegistry"/>. Null or empty matches any type; an unknown name throws when the broker is created.</summary>
    public string? MessageType { get; set; }

    public List<string> SubscriberEndpoints { get; set; } = [];
}
