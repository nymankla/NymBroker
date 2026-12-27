using NymBroker.Core.Impl;
using NymBroker.Core.Scheduling;
using Microsoft.Extensions.DependencyInjection;

namespace NymBroker.Core.Factory;

/// <summary>The scheduled actions to add to the broker once it exists. Names are unique, and every run gets its own DI scope.</summary>
internal sealed class ScheduledActionRegistrations
{
    private readonly List<Action<NymBrokerImpl, IServiceProvider>> _all = [];
    private readonly HashSet<string> _names = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Each adds one action to a broker.</summary>
    public IReadOnlyList<Action<NymBrokerImpl, IServiceProvider>> All => _all;

    public void Add(TimeSpan interval, Func<IServiceProvider, CancellationToken, Task> action)
        => _all.Add((broker, sp) => broker.AddScheduledAction(interval, ct => RunScopedAsync(sp, action, ct)));

    /// <exception cref="FormatException">The expression is invalid. It fails here, not when the broker starts.</exception>
    public void Add(string cronExpression, Func<IServiceProvider, CancellationToken, Task> action)
    {
        _ = CronSchedule.Parse(cronExpression);
        _all.Add((broker, sp) => broker.AddScheduledAction(cronExpression, ct => RunScopedAsync(sp, action, ct)));
    }

    /// <exception cref="ArgumentException">The name is invalid or taken, or an option is out of range.</exception>
    public void AddNamed(string name, ScheduleTiming timing, Func<IServiceProvider, CancellationToken, Task> action, Action<ScheduledActionOptions>? configure)
    {
        ScheduledActionName.Validate(name);
        ArgumentNullException.ThrowIfNull(action);
        var options = new ScheduledActionOptions();
        configure?.Invoke(options);
        options.Validate();
        if (!_names.Add(name))
            throw new ArgumentException($"A scheduled action named '{name}' is already added.", nameof(name));

        // A copy: the application may keep and change the instance it configured.
        var settings = new ScheduledActionOptions { MissedRuns = options.MissedRuns, MaxCatchUp = options.MaxCatchUp };
        _all.Add((broker, sp) => broker.AddNamedScheduledAction(name, timing, settings, ct => RunScopedAsync(sp, action, ct)));
    }

    internal static async Task RunScopedAsync(IServiceProvider services, Func<IServiceProvider, CancellationToken, Task> action, CancellationToken ct)
    {
        await using var scope = services.CreateAsyncScope();
        await action(scope.ServiceProvider, ct);
    }
}
