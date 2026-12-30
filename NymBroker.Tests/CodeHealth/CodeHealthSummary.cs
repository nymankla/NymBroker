using System.Text;

namespace NymBroker.Tests.CodeHealth;

/// <summary>The Markdown summary that CI puts in the job summary.</summary>
internal static class CodeHealthSummary
{
    public static string Markdown(CodeHealthReport report, int exceptions)
    {
        var methods = report.Methods.Where(m => CodeMetrics.IsProduction(m.Area)).ToList();
        var types = report.Types.Where(t => CodeMetrics.IsProduction(t.Area)).ToList();
        var sb = new StringBuilder();
        sb.AppendLine("## Code health (production code)").AppendLine();
        sb.AppendLine($"{methods.Count} methods, {types.Count} types, {report.ProductionCodeLines} code lines. Targets: issue #112. " +
            $"Gate: the top of the acceptable band; {exceptions} justified exceptions, which are the methods in the warning band when the gate passes.").AppendLine();
        sb.AppendLine("| Metric | Good | Acceptable | Warning | Worst | Gate |").AppendLine("|---|---|---|---|---|---|");
        foreach (var metric in CodeHealthGate.Metrics)
            sb.AppendLine(MetricRow(metric, methods.Where(metric.Gates).ToList()));
        sb.AppendLine(TypeRows(types));
        sb.AppendLine($"| Duplication | | | | {report.DuplicationPercent:F2} % ({report.Duplicates.Count} blocks) | {CodeHealthGate.DuplicationAcceptable} % |");

        sb.AppendLine().AppendLine("| Top cognitive | Lines | Cyclomatic | Cognitive | Location |").AppendLine("|---|---|---|---|---|");
        foreach (var m in methods.OrderByDescending(m => m.Cognitive).ThenByDescending(m => m.Cyclomatic).Take(10))
            sb.AppendLine($"| `{m.Type}.{m.Name}` | {m.Lines} | {m.Cyclomatic} | {m.Cognitive} | `{m.Location}` |");
        return sb.AppendLine().ToString();
    }

    /// <summary>One metric over the methods it is enforced for, so the warning band never shows what the gate allows.</summary>
    private static string MetricRow(MethodMetric metric, List<MethodMetrics> gated)
    {
        var worst = gated.MaxBy(metric.Value);
        return $"| {metric.Name} | {Bands(gated.Select(metric.Value).ToList(), metric.Good, metric.Acceptable)} | " +
            $"{(worst is null ? "" : $"{metric.Value(worst)} (`{worst.Type}.{worst.Name}`)")} | {metric.Acceptable} |";
    }

    private static string TypeRows(List<TypeMetrics> types)
    {
        var biggest = types.MaxBy(t => t.Lines);
        var widest = types.MaxBy(t => t.CtorParams);
        return $"| Constructor parameters | | | | {(widest is null ? "" : $"{widest.CtorParams} (`{widest.Name}`)")} | measured, not enforced |" + Environment.NewLine +
            $"| Type size | {Bands(types.Select(t => t.Lines).ToList(), CodeHealthGate.TypeGood, CodeHealthGate.TypeAcceptable)} | " +
            $"{(biggest is null ? "" : $"{biggest.Lines} (`{biggest.Name}`)")} | {CodeHealthGate.TypeAcceptable} |";
    }

    private static string Bands(List<int> values, int good, int acceptable)
        => string.Join(" | ", new[]
        {
            values.Count(v => v <= good),
            values.Count(v => v > good && v <= acceptable),
            values.Count(v => v > acceptable),
        }.Select(count => values.Count == 0 ? "0" : $"{count} ({100.0 * count / values.Count:F1} %)"));
}
