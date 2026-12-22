using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using NymBroker.Core.Consume;
using NymBroker.Core.Factory;
using NymBroker.Core.Route;

namespace NymBroker.Core.PubSub;

public interface ITopicBuilder<T> where T : class
{
    ITopicBuilder<T> SubscribeTo(string endpointName);
    ITopicBuilder<T> SubscribeWith<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TSub>() where TSub : class, ISubscribe<T>;
    ITopicBuilder<T> When(IRouteCondition condition);
    ITopicBuilder<T> When(Func<JsonElement, bool> condition);

    /// <summary>
    /// Only messages received on <paramref name="sourceEndpoint"/>, never a <c>PublishAsync</c>. AND-ed with the other
    /// conditions, like <c>When</c>, so a second call doesn't replace the first.
    /// </summary>
    ITopicBuilder<T> WhenFrom(string sourceEndpoint) => When(new FromRouteCondition(sourceEndpoint));

    /// <summary>
    /// Messages received on any endpoint but <paramref name="sourceEndpoint"/>, and published ones. AND-ed with the other
    /// conditions. Use it when the topic delivers to an endpoint the broker listens on, so the copy doesn't match again.
    /// </summary>
    ITopicBuilder<T> WhenNotFrom(string sourceEndpoint) => When(new NotFromRouteCondition(sourceEndpoint));

    NymBrokerBuilder Build();
}
