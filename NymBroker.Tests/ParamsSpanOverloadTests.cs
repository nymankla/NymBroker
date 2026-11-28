using NymBroker.Core.Endpoint.HealthCheck;
using NymBroker.Core.Protection;

namespace NymBroker.Tests;

/// <summary>
/// #151: the name lists take <c>params ReadOnlySpan&lt;string&gt;</c> (no array per call) next to the shipped
/// <c>params string[]</c> overloads, which keep working for callers that pass an array.
/// </summary>
public sealed class ParamsSpanOverloadTests
{
    [Fact]
    public void NonCritical_SpanAndArrayOverloads_MarkTheSameEndpoints()
    {
        string[] names = ["Audit", "Archive"];

        var fromSpan = new BrokerHealthCheckOptions().NonCritical("Audit", "Archive");
        var fromArray = new BrokerHealthCheckOptions().NonCritical(names);

        Assert.Equal(fromSpan.NonCriticalEndpoints.Order(), fromArray.NonCriticalEndpoints.Order());
        Assert.False(fromSpan.IsCritical("audit"));   // still case-insensitive
        Assert.Throws<ArgumentNullException>(() => new BrokerHealthCheckOptions().NonCritical((string[])null!));
        Assert.Throws<ArgumentException>(() => new BrokerHealthCheckOptions().NonCritical("Audit", " "));
    }

    [Fact]
    public void PayloadProtection_SpanAndArrayOverloads_ListTheSameEndpoints()
    {
        string[] names = ["PartnerOut"];

        var fromSpan = new PayloadProtectionOptions().ForEndpoints("PartnerOut").RequireOnReceive("PartnerIn");
        var fromArray = new PayloadProtectionOptions().ForEndpoints(names).RequireOnReceive(["PartnerIn"]);

        Assert.Equal(fromSpan.ProtectedEndpoints, fromArray.ProtectedEndpoints);
        Assert.Equal(fromSpan.RequiredOnReceive, fromArray.RequiredOnReceive);
        Assert.Throws<ArgumentNullException>(() => new PayloadProtectionOptions().ForEndpoints((string[])null!));
    }
}
