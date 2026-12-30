using System.Xml.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace NymBroker.Tests.CodeHealth;

/// <summary>Code that the metrics can't see. In production code this fails the gate, so nothing is left out in silence.</summary>
internal sealed record UnmeasuredCode(string File, string Area, int Line, string Reason);

/// <summary>
/// Which code is measured (docs/architecture.md#code-health): the files in the folders of the solution's projects and in
/// <c>shared/</c>, read with the symbols of the build that ships. The projects are not evaluated, because that takes
/// longer than the whole test; <c>SourceScopeTests</c> checks the result against what the compiler was given.
/// </summary>
internal static class SourceScope
{
    public const string Solution = "NymBroker.slnx";

    /// <summary>Source compiled into several packages through Directory.Build.targets. It is measured once.</summary>
    private const string Shared = "shared";

    /// <summary>The symbols of a Release build for the current .NET, which the packages target.</summary>
    private static readonly string[] Symbols =
    [
        "RELEASE", "TRACE", "NET", "NETCOREAPP", $"NET{Environment.Version.Major}_0",
        "NETCOREAPP1_0_OR_GREATER", "NETCOREAPP1_1_OR_GREATER", "NETCOREAPP2_0_OR_GREATER", "NETCOREAPP2_1_OR_GREATER",
        "NETCOREAPP2_2_OR_GREATER", "NETCOREAPP3_0_OR_GREATER", "NETCOREAPP3_1_OR_GREATER",
        .. Enumerable.Range(5, Environment.Version.Major - 4).Select(v => $"NET{v}_0_OR_GREATER"),
    ];

    private static readonly CSharpParseOptions Options = CSharpParseOptions.Default.WithPreprocessorSymbols(Symbols);

    /// <summary>The project files in the solution, relative to <paramref name="root"/> and with forward slashes.</summary>
    public static List<string> Projects(string root)
        => XDocument.Load(Path.Combine(root, Solution)).Descendants("Project")
            .Select(p => p.Attribute("Path")!.Value.Replace('\\', '/')).ToList();

    /// <summary>The source files to measure, relative to <paramref name="root"/> and with forward slashes.</summary>
    public static List<string> Files(string root)
        => Projects(root).Select(p => p[..p.LastIndexOf('/')]).Append(Shared)
            .SelectMany(folder => Directory.EnumerateFiles(Path.Combine(root, folder), "*.cs", SearchOption.AllDirectories))
            .Select(path => Path.GetRelativePath(root, path).Replace('\\', '/'))
            .Where(file => !IsGenerated(file))
            .Distinct().Order(StringComparer.Ordinal).ToList();

    /// <summary>In a build output folder, below the repository's root.</summary>
    public static bool IsGenerated(string file) => file.Split('/').SkipLast(1).Any(folder => folder is "bin" or "obj");

    public static SyntaxNode Parse(string text) => CSharpSyntaxTree.ParseText(text, Options).GetRoot();

    /// <summary>The branches that conditional compilation leaves out, and the first error when the file can't be parsed.</summary>
    public static IEnumerable<UnmeasuredCode> Unmeasured(SyntaxNode root, string file, string area)
    {
        foreach (var inactive in root.DescendantTrivia().Where(t => t.IsKind(SyntaxKind.DisabledTextTrivia)))
            yield return new UnmeasuredCode(file, area, Line(inactive.GetLocation()), "conditional compilation leaves this code out");
        if (root.GetDiagnostics().FirstOrDefault(d => d.Severity == DiagnosticSeverity.Error) is { } error)
            yield return new UnmeasuredCode(file, area, Line(error.Location), $"the file can't be parsed ({error.Id})");
    }

    private static int Line(Location location) => location.GetLineSpan().StartLinePosition.Line + 1;
}
