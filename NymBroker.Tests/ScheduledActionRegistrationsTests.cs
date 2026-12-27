using Microsoft.Extensions.DependencyInjection;
using NymBroker.Core.Factory;
using NymBroker.Core.Scheduling;

namespace NymBroker.Tests;

/// <summary>The rules for scheduled actions without a builder or broker (#285).</summary>
public sealed class ScheduledActionRegistrationsTests
{
    private static readonly GridTiming Hourly = new(TimeSpan.FromHours(1));
    private readonly ScheduledActionRegistrations _actions = new();

    private static Task NoOp(IServiceProvider services, CancellationToken ct) => Task.CompletedTask;

    [Fact]
    public void Names_AreUnique_IgnoringCase()
    {
        _actions.AddNamed("report", Hourly, NoOp, configure: null);

        var ex = Assert.Throws<ArgumentException>(() => _actions.AddNamed("REPORT", Hourly, NoOp, configure: null));

        Assert.Equal("name", ex.ParamName);
        Assert.Single(_actions.All);
    }

    [Fact]
    public void InvalidOptions_DoNotTakeTheName()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => _actions.AddNamed("report", Hourly, NoOp, o => o.MaxCatchUp = TimeSpan.Zero));

        _actions.AddNamed("report", Hourly, NoOp, configure: null);
        Assert.Single(_actions.All);
    }

    [Fact]
    public void InvalidCronExpression_ThrowsAtOnce_AndAddsNothing()
    {
        Assert.ThrowsAny<FormatException>(() => _actions.Add("not a cron expression", NoOp));
        Assert.Empty(_actions.All);
    }

    [Fact]
    public void UnnamedActions_CanBeAddedMoreThanOnce()
    {
        _actions.Add(TimeSpan.FromMinutes(1), NoOp);
        _actions.Add(TimeSpan.FromMinutes(1), NoOp);
        _actions.Add("@daily", NoOp);
        Assert.Equal(3, _actions.All.Count);
    }

    private sealed class Probe : IDisposable
    {
        public bool Disposed { get; private set; }
        public void Dispose() => Disposed = true;
    }

    [Fact]
    public async Task EveryRun_GetsAScopeOfItsOwn_DisposedAfterTheRun()
    {
        await using var services = new ServiceCollection().AddScoped<Probe>().BuildServiceProvider();
        var probes = new List<Probe>();

        for (var run = 0; run < 2; run++)
            await ScheduledActionRegistrations.RunScopedAsync(services, (sp, _) =>
            {
                var probe = sp.GetRequiredService<Probe>();
                Assert.False(probe.Disposed);
                probes.Add(probe);
                return Task.CompletedTask;
            }, TestContext.Current.CancellationToken);

        Assert.NotSame(probes[0], probes[1]);
        Assert.All(probes, p => Assert.True(p.Disposed));
    }
}
