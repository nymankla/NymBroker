using NymBroker.Core.Scheduling;

namespace NymBroker.Core.Impl;

/// <summary>Scheduled actions: registration, passed on to <see cref="ScheduledActionRunner"/>.</summary>
internal sealed partial class NymBrokerImpl
{
    internal void SetScheduleStore(IScheduleStore store) => _parts.Schedules.Store = store;

    public INymBroker AddScheduledAction(TimeSpan timeSpan, Action action)
    {
        ArgumentNullException.ThrowIfNull(action);
        return AddScheduledAction(timeSpan, _ => { action(); return Task.CompletedTask; });
    }

    public INymBroker AddScheduledAction<T1>(string expression, Action<T1> action, T1 param1)
    {
        ArgumentNullException.ThrowIfNull(action);
        return AddScheduledAction(expression, _ => { action(param1); return Task.CompletedTask; });
    }

    public INymBroker AddScheduledAction(TimeSpan interval, Func<CancellationToken, Task> action)
    {
        _parts.Schedules.Add(interval, action);
        return this;
    }

    public INymBroker AddScheduledAction(string expression, Func<CancellationToken, Task> action)
    {
        _parts.Schedules.Add(expression, action);
        return this;
    }

    internal INymBroker AddNamedScheduledAction(string name, ScheduleTiming timing, ScheduledActionOptions options, Func<CancellationToken, Task> action)
    {
        _parts.Schedules.AddNamed(name, timing, options, action);
        return this;
    }
}
