namespace NymBroker.Tests.CodeHealth;

/// <summary>A method metric with its target bands (inclusive upper bounds); the gate is <see cref="Acceptable"/>.</summary>
internal sealed record MethodMetric(string Name, Func<MethodMetrics, int> Value, int Good, int Acceptable)
{
    /// <summary>False for a metric that is measured but not enforced on constructors.</summary>
    public bool GatesConstructors { get; init; } = true;

    /// <summary>Whether the metric is enforced for this method. The summary counts only these methods in the bands.</summary>
    public bool Gates(MethodMetrics m) => GatesConstructors || m.Name != ".ctor";
}

/// <summary>
/// A method allowed above the acceptable band for one metric. <paramref name="Method"/> is its <see cref="MethodMetrics.Id"/>,
/// so it covers one overload in one project, <paramref name="Max"/> is the method's current value — the ceiling, lowered
/// as the method improves — and <paramref name="Reason"/> says why splitting it would make the code worse, not just longer.
/// </summary>
internal sealed record CodeHealthException(string Method, string Metric, int Max, string Reason);

/// <summary>
/// A type that was already above the limit when partial classes began to be added up (#259). A ratchet like
/// <see cref="CodeHealthException"/>: <paramref name="Max"/> is the current size and only goes down, and no type is
/// added. <paramref name="Type"/> is its <see cref="TypeMetrics.Id"/>.
/// </summary>
internal sealed record LargeType(string Type, int Max, string Reason);

/// <summary>The limits and the rules of the gate, separate from the production code and its exceptions (<see cref="CodeHealthTests"/>).</summary>
internal static class CodeHealthGate
{
    internal static readonly MethodMetric[] Metrics =
    [
        new("Lines", m => m.Lines, Good: 15, Acceptable: 30),
        new("Cyclomatic", m => m.Cyclomatic, Good: 5, Acceptable: 10),
        new("Cognitive", m => m.Cognitive, Good: 5, Acceptable: 15),
        // The method body is level 0, so an `if` in a loop is 2: the target "at most 2 levels".
        new("Nesting", m => m.Nesting, Good: 1, Acceptable: 2),
        // A CancellationToken is not counted (CodeMetrics.ParameterCount); constructors are not gated (DI fills them).
        new("Parameters", m => m.Parameters, Good: 3, Acceptable: 4) { GatesConstructors = false },
    ];

    /// <summary>Lines of one type; the files of a partial class are added up (#259).</summary>
    internal const int TypeGood = 199, TypeAcceptable = 500;

    /// <summary>Production code lines in a block duplicated elsewhere, in percent.</summary>
    internal const double DuplicationAcceptable = 3.0;

    /// <summary>One line per method that is above a limit, or above the ceiling of its exception.</summary>
    public static List<string> MethodViolations(IEnumerable<MethodMetrics> methods, IReadOnlyCollection<CodeHealthException> exceptions)
        => methods
            .Select(m => (Method: m, Broken: BrokenLimits(m, exceptions)))
            .Where(x => x.Broken.Length > 0)
            .OrderBy(x => x.Method.Location, StringComparer.Ordinal)
            .Select(x => $"  {x.Method.Location} {x.Method.Id}: {string.Join(", ", x.Broken)}")
            .ToList();

    private static string[] BrokenLimits(MethodMetrics m, IReadOnlyCollection<CodeHealthException> exceptions)
        => Metrics
            .Where(metric => metric.Gates(m))
            .Select(metric => (metric, Value: metric.Value(m), Ceiling: Ceiling(m, metric, exceptions)))
            .Where(x => x.Value > x.Ceiling)
            .Select(x => x.Ceiling == x.metric.Acceptable
                ? $"{x.metric.Name.ToLowerInvariant()} {x.Value} > {x.Ceiling}"
                : $"{x.metric.Name.ToLowerInvariant()} {x.Value} > {x.Ceiling} (its exception's ceiling)")
            .ToArray();

    /// <summary>The acceptable bound, or the exception's ceiling for a listed method.</summary>
    private static int Ceiling(MethodMetrics m, MethodMetric metric, IReadOnlyCollection<CodeHealthException> exceptions)
        => exceptions.FirstOrDefault(e => e.Method == m.Id && e.Metric == metric.Name)?.Max ?? metric.Acceptable;

    /// <summary>One line per exception that names no method, is no longer needed, is too high or has no real reason.</summary>
    public static List<string> ExceptionProblems(IReadOnlyCollection<MethodMetrics> methods, IReadOnlyCollection<CodeHealthException> exceptions)
    {
        var problems = exceptions.Select(e => TargetProblem(methods, e)).OfType<string>().ToList();
        problems.AddRange(exceptions.Where(e => e.Reason.Trim().Length < 60)
            .Select(e => $"  {e.Method}: the reason must explain why splitting would make the code worse."));
        problems.AddRange(exceptions.GroupBy(e => (e.Method, e.Metric)).Where(g => g.Count() > 1).Select(g => $"  {g.Key}: listed twice."));
        return problems;
    }

    private static string? TargetProblem(IReadOnlyCollection<MethodMetrics> methods, CodeHealthException exception)
    {
        if (Metrics.SingleOrDefault(m => m.Name == exception.Metric) is not { } metric)
            return $"  {exception.Method}: unknown metric '{exception.Metric}'.";
        var values = methods.Where(m => m.Id == exception.Method).Select(metric.Value).ToList();
        if (values.Count != 1)
            return values.Count == 0
                ? $"  {exception.Method}: no such production method; remove the exception, or correct it if the method was moved or its parameters changed."
                : $"  {exception.Method}: names {values.Count} production methods.";
        if (!methods.Any(m => m.Id == exception.Method && metric.Gates(m)))
            return $"  {exception.Method}: {metric.Name.ToLowerInvariant()} is not enforced for constructors; remove the exception.";
        if (values[0] <= metric.Acceptable)
            return $"  {exception.Method}: {metric.Name.ToLowerInvariant()} {values[0]} is acceptable now; remove the exception.";
        return values[0] < exception.Max
            ? $"  {exception.Method}: {metric.Name.ToLowerInvariant()} dropped to {values[0]}; lower Max from {exception.Max}."
            : null;
    }

    /// <summary>One line per type that is above the limit, or above the ceiling of its <see cref="LargeType"/> entry.</summary>
    public static List<string> TypeViolations(IEnumerable<TypeMetrics> types, IReadOnlyCollection<LargeType> largeTypes)
        => types
            .Select(t => (Type: t, Limit: largeTypes.SingleOrDefault(l => l.Type == t.Id)?.Max ?? TypeAcceptable))
            .Where(x => x.Type.Lines > x.Limit)
            .Select(x => $"  {x.Type.File} {x.Type.Kind} {x.Type.Id}: {x.Type.Lines} lines in {x.Type.Declarations} declaration(s), limit {x.Limit}")
            .ToList();

    /// <summary>One line per <see cref="LargeType"/> that is within the limit now, is gone, or has become smaller.</summary>
    public static List<string> LargeTypeProblems(IReadOnlyCollection<TypeMetrics> types, IReadOnlyCollection<LargeType> largeTypes)
        => largeTypes
            .Select(large => (large, Lines: types.Where(t => t.Id == large.Type).Select(t => t.Lines).DefaultIfEmpty(0).Max()))
            .Where(x => x.Lines < x.large.Max)
            .Select(x => x.Lines <= TypeAcceptable
                ? $"  {x.large.Type}: {x.Lines} lines is within the limit (or the type is gone or was moved); remove or correct the entry."
                : $"  {x.large.Type}: down to {x.Lines} lines; lower Max from {x.large.Max}.")
            .ToList();
}
