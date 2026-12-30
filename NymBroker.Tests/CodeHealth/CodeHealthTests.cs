using System.Text.Json;

namespace NymBroker.Tests.CodeHealth;

/// <summary>
/// Complexity gate for the production code (docs/architecture.md#code-health, issue #112). Each metric has the target
/// bands good / acceptable / warning, and the gate is the top of the acceptable band: nothing in production code may
/// be in the warning band. The only way past it is an entry in <see cref="Exceptions"/> with a reason, and an entry
/// is a ratchet — its ceiling is the method's current value, and it must go once the method is back within the band.
/// </summary>
public sealed class CodeHealthTests
{
    private const string ShippedApi = "Shipped public API: changing the parameter list is a breaking change for every caller. ";

    private const string SqlScript = "One SQL script in a single raw string literal (cyclomatic 1, no logic): the statements " +
        "run together and are read and reviewed against the database as one unit; splitting the text across methods would " +
        "only scatter it.";

    internal static readonly CodeHealthException[] Exceptions =
    [
        new("NymBroker.Core/NymBroker.Core.DI.NymBrokerHealthChecksBuilderExtensions.AddNymBroker(IHealthChecksBuilder, string, HealthStatus?, IEnumerable<string>?, TimeSpan?)",
            "Parameters", 5,
            ShippedApi + "It mirrors the AddCheck convention of Microsoft.Extensions.Diagnostics.HealthChecks " +
            "(name, failureStatus, tags, timeout), so it reads like every other health-check registration."),
        new("NymBroker.Core/NymBroker.Core.Endpoint.EndpointHandler.InvokeAsync(Func<byte[], CancellationToken, Task<ProcessResult>>, byte[], ILogger, string, CancellationToken, object?)",
            "Parameters", 5,
            ShippedApi + "Every custom endpoint calls it; the handler and payload run the message, and the logger, " +
            "endpoint name and optional message id are what its error log line needs."),
        new("NymBroker.Core/NymBroker.Core.Endpoint.HealthCheck.HealthCheckResult.FromProbeAsync(string, string, ILogger, Func<CancellationToken, Task>, TimeSpan?, CancellationToken)",
            "Parameters", 5,
            ShippedApi + "Every endpoint health check calls it: kind, name and logger for the log line, the probe, " +
            "and an optional timeout."),
        new("NymBroker.Core/NymBroker.Core.Endpoint.HealthCheck.HealthCheckResult.FromProbe(string, string, ILogger, Func<CancellationToken, Task>, TimeSpan?)",
            "Parameters", 5,
            ShippedApi + "The blocking form of FromProbeAsync, with the same parameters."),
        new("NymBroker.Core/NymBroker.Core.Impl.NymBrokerImpl.PostBatchAsync`1(string, IEnumerable<T>, CancellationToken, int?, bool, Guid?)",
            "Parameters", 5,
            ShippedApi + "It implements INymBroker.PostBatchAsync, whose optional splitThresholdBytes, compress and " +
            "correlationId match the other post methods."),
        new("NymBroker.Endpoint.Postgres/NymBroker.Endpoint.Postgres.PostgresQueueSql.CreateSchema(string)",
            "Lines", 39, SqlScript),
        new("NymBroker.Endpoint.SqlServer/NymBroker.Endpoint.SqlServer.SqlServerQueueSql.CreateSchema(string)",
            "Lines", 45, SqlScript),
        new("NymBroker.Idempotency.SqlServer/NymBroker.Idempotency.SqlServer.SqlServerIdempotencySql.CreateSchema(string)",
            "Lines", 41, SqlScript),
        new("NymBroker.Outbox.SqlServer/NymBroker.Outbox.SqlServer.SqlServerOutboxSql.CreateSchema(string)",
            "Lines", 46, SqlScript),
        new("NymBroker.Scheduling.SqlServer/NymBroker.Scheduling.SqlServer.SqlServerScheduleSql.CreateSchema(string)",
            "Lines", 32, SqlScript),
        new("NymBroker.Scheduling.SqlServer/NymBroker.Scheduling.SqlServer.SqlServerScheduleSql.Claim(string)",
            "Lines", 36, SqlScript +
            " It is one atomic claim (update, else insert, with the duplicate-key race handled in T-SQL)."),
    ];

    internal static readonly LargeType[] LargeTypes =
    [
        new("NymBroker.Endpoint.Sqlite/NymBroker.Endpoint.Sqlite.SqliteEndPoint", 557,
            "Existing debt: the endpoint also holds its connection and schema migration, which can " +
            "become a class of their own. Not done with #259, which is about the broker."),
    ];

    /// <summary>Set to a file path to write the full JSON report (the code-health skill's summarize.js reads it).</summary>
    private const string ReportVariable = "NYMBROKER_CODE_HEALTH_REPORT";

    /// <summary>Set to a file path to append a Markdown summary (CI passes $GITHUB_STEP_SUMMARY).</summary>
    private const string SummaryVariable = "NYMBROKER_CODE_HEALTH_SUMMARY";

    private static readonly Lazy<CodeHealthReport> Report = new(() => CodeMetrics.Analyze(CodeMetrics.FindRepoRoot()));

    private static IEnumerable<MethodMetrics> ProductionMethods => Report.Value.Methods.Where(m => CodeMetrics.IsProduction(m.Area));

    private static IEnumerable<TypeMetrics> ProductionTypes => Report.Value.Types.Where(t => CodeMetrics.IsProduction(t.Area));

    [Fact]
    public void ProductionMethods_StayWithinTheAcceptableBand()
    {
        WriteRequestedOutputs();

        var violations = CodeHealthGate.MethodViolations(ProductionMethods, Exceptions);

        Assert.True(violations.Count == 0,
            $"{violations.Count} production method(s) are above the acceptable band " +
            $"({string.Join(", ", CodeHealthGate.Metrics.Select(x => $"{x.Name.ToLowerInvariant()} {x.Acceptable}"))}). " +
            "Split them up (docs/architecture.md#code-health). An exception needs a reason why splitting would make " +
            "the code worse, in CodeHealthTests.Exceptions.\n" + string.Join("\n", violations));
    }

    [Fact]
    public void Exceptions_AreJustified_AndStillNeeded()
    {
        var problems = CodeHealthGate.ExceptionProblems(ProductionMethods.ToList(), Exceptions);

        Assert.True(problems.Count == 0, "Code-health exceptions to update:\n" + string.Join("\n", problems));
    }

    [Fact]
    public void ProductionCode_IsAllMeasured()
    {
        var unmeasured = Report.Value.Unmeasured.Where(u => CodeMetrics.IsProduction(u.Area))
            .Select(u => $"  {u.File}:{u.Line}: {u.Reason}").ToList();

        Assert.True(unmeasured.Count == 0,
            $"{unmeasured.Count} place(s) in production code are invisible to the code-health gate. Write the code without #if, " +
            "or decide in SourceScope how to measure it (docs/architecture.md#code-health).\n" + string.Join("\n", unmeasured));
    }

    [Fact]
    public void ProductionIdentities_AreUnique()
    {
        // Otherwise an exception could cover a method or type that it was not written for.
        var repeated = ProductionMethods.Select(m => (m.Id, m.Location)).Concat(ProductionTypes
                // A class may have two extension blocks for one receiver; an entry would name the class, never a block.
                .Where(t => t.Name.Length > 0).Select(t => (t.Id, Location: t.File)))
            .GroupBy(x => x.Id).Where(g => g.Count() > 1)
            .Select(g => $"  {g.Key}: {string.Join(", ", g.Select(x => x.Location))}").ToList();

        Assert.True(repeated.Count == 0, "Code-health identities that name more than one target:\n" + string.Join("\n", repeated));
    }

    [Fact]
    public void ProductionTypes_StayWithinSizeLimit()
    {
        var violations = CodeHealthGate.TypeViolations(ProductionTypes, LargeTypes);

        Assert.True(violations.Count == 0,
            $"{violations.Count} production type(s) are too large. Split the responsibilities into smaller types " +
            "(the files of a partial class are added up, so more files don't help) — see docs/architecture.md#code-health.\n" +
            string.Join("\n", violations));
    }

    [Fact]
    public void LargeTypes_AreStillNeeded_AndShrink()
    {
        var problems = CodeHealthGate.LargeTypeProblems(ProductionTypes.ToList(), LargeTypes);

        Assert.True(problems.Count == 0, "Large types to update:\n" + string.Join("\n", problems));
    }

    [Fact]
    public void ProductionCode_DuplicationStaysWithinLimit()
    {
        var report = Report.Value;
        Assert.True(report.DuplicationPercent <= CodeHealthGate.DuplicationAcceptable,
            $"{report.DuplicationPercent:F2} % of the production code is duplicated (limit {CodeHealthGate.DuplicationAcceptable} %). " +
            "Move shared code between packages to shared/ — see docs/architecture.md#code-health.\n" +
            string.Join("\n", report.Duplicates.Select(d => $"  {d.Lines} lines: {string.Join("  =  ", d.Locations)}")));
    }

    [Fact]
    public void Analyzer_FindsTheProductionCode()
    {
        // Guards the gate against passing vacuously, e.g. if the repository root or the file filter goes wrong.
        var methods = ProductionMethods.ToList();
        Assert.True(methods.Count > 500, $"Only {methods.Count} production methods found.");
        Assert.Contains(methods, m => m is { Type: "MessageProcessor", Name: "ProcessMessageAsync" });
        Assert.Contains(methods, m => m.Area == "shared");
        Assert.True(Report.Value.ProductionCodeLines > 5000, $"Only {Report.Value.ProductionCodeLines} production code lines found.");
    }

    private static void WriteRequestedOutputs()
    {
        if (Environment.GetEnvironmentVariable(ReportVariable) is { Length: > 0 } reportPath)
            File.WriteAllText(reportPath, JsonSerializer.Serialize(Report.Value, new JsonSerializerOptions { WriteIndented = true }));

        if (Environment.GetEnvironmentVariable(SummaryVariable) is { Length: > 0 } summaryPath)
            File.AppendAllText(summaryPath, CodeHealthSummary.Markdown(Report.Value, Exceptions.Length));
    }
}
