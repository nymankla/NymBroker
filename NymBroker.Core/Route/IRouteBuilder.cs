using System.Text.Json;

namespace NymBroker.Core.Route;

/// <summary>Configures one route in <c>NymBrokerBuilder.AddRoute</c>, which builds and registers it.</summary>
public interface IRouteBuilder<T> where T : class
{
    IRouteBuilder<T> To(string endpointName);
    IRouteBuilder<T> When(Func<JsonElement, bool> condition);
    IRouteBuilder<T> WhenFrom(string sourceEndpoint);
    IRouteBuilder<T> WhenNotFrom(string sourceEndpoint);
    IRouteBuilder<T> WhenMessageIsOlderThan(TimeSpan age);
    IRouteBuilder<T> And(IRouteCondition lhs, IRouteCondition rhs);
    IRouteBuilder<T> Or(IRouteCondition lhs, IRouteCondition rhs);
}
