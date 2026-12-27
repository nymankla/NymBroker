using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.DI;
using NymBroker.Core.Factory;
using NymBroker.Core.Factory.Configuration;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.Core.Protection;

namespace NymBroker.Tests;

/// <summary>Each check in <c>Build()</c>, on the registrations alone: no builder and no broker (#283).</summary>
public sealed class BuildValidatorTests
{
    private readonly BrokerRegistrations _registrations = new(new ServiceCollection());

    public BuildValidatorTests() => _registrations.Endpoints.AddRange(["Orders", "Audit"]);

    private void Validate(BrokerConfiguration? configuration = null) => new BuildValidator(_registrations, configuration).Validate();

    private string Error(BrokerConfiguration? configuration = null)
        => Assert.Throws<InvalidOperationException>(() => Validate(configuration)).Message;

    [Fact]
    public void RegisteredEndpoints_Pass_InAnyCase()
    {
        _registrations.HealthCheck.NonCritical("AUDIT");
        _registrations.SendLimits["orders"] = new SendLimits(null, 1);
        _registrations.PayloadProtection = new PayloadProtectionOptions().ForEndpoints("ORDERS").RequireOnReceive("audit");
        _registrations.QueueMonitoring = new QueueMonitoringOptions().DeadLetterThreshold("orderS", maxCount: 1);

        Validate(new BrokerConfiguration { Endpoints = [new EndPointConfiguration { Name = "ORDERS", Type = "Memory" }] });
    }

    [Fact]
    public void ConfiguredEndpoint_ThatNothingRegistered_IsNamedWithItsType()
    {
        var error = Error(new BrokerConfiguration
        {
            Endpoints = [new EndPointConfiguration { Name = "Orders", Type = "Memory" }, new EndPointConfiguration { Name = "Nope", Type = "SqlSrever" }]
        });

        Assert.Contains("nothing registered: 'Nope' (type 'SqlSrever'). ", error);
        Assert.Contains("With…()", error);
    }

    [Fact]
    public void NonCriticalEndpoint_ThatIsUnknown_Throws()
    {
        _registrations.HealthCheck.NonCritical("Nope", "Orders");
        Assert.StartsWith("ConfigureHealthCheck marks unknown endpoint(s) as non-critical: Nope. ", Error());
    }

    [Fact]
    public void SendLimit_ForAnUnknownEndpoint_Throws()
    {
        _registrations.SendLimits["Nope"] = new SendLimits(null, 1);
        Assert.StartsWith("LimitSendsTo names unknown endpoint(s): Nope. ", Error());
    }

    [Fact]
    public void DeadLetterThreshold_ForAnUnknownEndpoint_Throws()
    {
        _registrations.QueueMonitoring = new QueueMonitoringOptions().DeadLetterThreshold("Nope", maxCount: 1);
        Assert.StartsWith("MonitorQueues has a dead-letter threshold for unknown endpoint(s): Nope. ", Error());
    }

    [Fact]
    public void ProtectedEndpoints_ThatAreUnknown_AreNamedOnce()
    {
        _registrations.PayloadProtection = new PayloadProtectionOptions().ForEndpoints("Nope").RequireOnReceive("NOPE", "Other");
        Assert.StartsWith("ProtectPayloads names unknown endpoint(s): Nope, Other. ", Error());
    }

    [Fact]
    public void ProtectedEndpoint_WithAnOutputTransformer_Throws()
    {
        _registrations.PayloadProtection = new PayloadProtectionOptions().ForEndpoints("Orders", "Audit");
        _registrations.OutputTransformers.Add((typeof(object), "orders"));
        Assert.StartsWith("Endpoint(s) Orders have an output transformer ", Error());
    }

    [Theory]
    [InlineData("audit", "Audit")]
    [InlineData(null, "Orders, Audit")]   // a transformer without an endpoint is for every endpoint
    public void EndpointThatRequiresProtection_WithAnInputTransformer_Throws(string? transformed, string named)
    {
        _registrations.PayloadProtection = new PayloadProtectionOptions().RequireOnReceive("Orders", "Audit");
        _registrations.InputTransformers.Add((typeof(object), transformed));
        Assert.StartsWith($"Endpoint(s) {named} have an input transformer ", Error());
    }

    [Fact]
    public void SeveralErrors_ReportTheFirstCheck()
    {
        _registrations.QueueMonitoring = new QueueMonitoringOptions().DeadLetterThreshold("Nope", maxCount: 1);
        _registrations.PayloadProtection = new PayloadProtectionOptions().ForEndpoints("Nope");
        Assert.StartsWith("ProtectPayloads", Error());

        _registrations.SendLimits["Nope"] = new SendLimits(null, 1);
        Assert.StartsWith("LimitSendsTo", Error());

        _registrations.HealthCheck.NonCritical("Nope");
        Assert.StartsWith("ConfigureHealthCheck", Error());

        Assert.StartsWith("The configuration declares",
            Error(new BrokerConfiguration { Endpoints = [new EndPointConfiguration { Name = "Nope", Type = "Memory" }] }));
    }

    [Fact]
    public void Build_CanBeCalledAgain_AfterACheckFailed()
    {
        var builder = new ServiceCollection().AddNymBroker().LimitSendsTo("Orders", o => o.ConcurrencyLimit = 1);
        Assert.Throws<InvalidOperationException>(builder.Build);

        builder.AddMemoryEndPoint("Orders");
        builder.Build();
    }
}
