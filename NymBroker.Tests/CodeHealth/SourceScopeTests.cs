using System.Reflection.Metadata;

namespace NymBroker.Tests.CodeHealth;

/// <summary>Which code is measured, on a small tree, and that it is the code the packages are built from.</summary>
public sealed class SourceScopeTests
{
    [Fact]
    public void Files_AreThoseOfTheSolutionsProjects_AndShared()
    {
        var root = Directory.CreateTempSubdirectory("nymbroker-scope-").FullName;
        try
        {
            File.WriteAllText(Path.Combine(root, SourceScope.Solution), """
                <Solution>
                  <Project Path="Core/Core.csproj" />
                  <Folder Name="/samples/">
                    <Project Path="samples/One/One.csproj" />
                  </Folder>
                </Solution>
                """);
            string[] measured = ["Core/A.cs", "Core/Sub/B.cs", "samples/One/Program.cs", "shared/Queue/C.cs"];
            string[] left = ["Stray.cs", "NotInTheSolution/D.cs", "samples/Two/Program.cs", "artifacts/E.cs",
                "Core/obj/Debug/F.g.cs", "Core/bin/G.cs", "shared/obj/H.cs", "Core/notes.txt"];
            foreach (var file in measured.Concat(left))
            {
                Directory.CreateDirectory(Path.GetDirectoryName(Path.Combine(root, file))!);
                File.WriteAllText(Path.Combine(root, file), "");
            }

            Assert.Equal(measured, SourceScope.Files(root));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public void AProjectWithoutItsFolder_IsAnError()
    {
        var root = Directory.CreateTempSubdirectory("nymbroker-scope-").FullName;
        try
        {
            File.WriteAllText(Path.Combine(root, SourceScope.Solution), """<Solution><Project Path="Gone/Gone.csproj" /></Solution>""");

            Assert.Throws<DirectoryNotFoundException>(() => SourceScope.Files(root));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public void ConditionalCode_IsMeasuredAsItShips_AndTheRestIsReported()
    {
        const string source = """
            class C
            {
            #if NET8_0_OR_GREATER && !DEBUG
                void Ships(bool a) { if (a) { } }
            #else
                void LeftOut(bool a) { if (a) { } }
            #endif
            #if DEBUG
                void AlsoLeftOut() { }
            #endif
            #if RELEASE && NETCOREAPP3_1_OR_GREATER
                void ShipsToo() { }
            #endif
            }
            """;

        var report = CodeMetrics.Analyze([new("P/C.cs", "P", source)]);

        Assert.Equal(["Ships", "ShipsToo"], report.Methods.Select(m => m.Name));
        Assert.Equal([6, 9], report.Unmeasured.Select(u => u.Line));
        Assert.All(report.Unmeasured, u => Assert.Contains("conditional compilation", u.Reason, StringComparison.Ordinal));
    }

    [Fact]
    public void AFileThatCannotBeParsed_IsReported()
    {
        var report = CodeMetrics.Analyze([new("P/C.cs", "P", "class C\n{\n    void M( { }\n}\n")]);

        var unmeasured = Assert.Single(report.Unmeasured);
        Assert.Equal(("P/C.cs", 3), (unmeasured.File, unmeasured.Line));
        Assert.Contains("can't be parsed", unmeasured.Reason, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryProjectOnDisk_IsInTheSolution()
    {
        // A package that is missing from the solution would not be measured (or built by CI).
        var root = CodeMetrics.FindRepoRoot();
        var projects = Directory.EnumerateDirectories(root, "NymBroker.*").Append(Path.Combine(root, "samples"))
            .SelectMany(folder => Directory.EnumerateFiles(folder, "*.csproj", SearchOption.AllDirectories))
            .Select(path => Path.GetRelativePath(root, path).Replace('\\', '/'))
            .Where(project => !SourceScope.IsGenerated(project));

        Assert.Empty(projects.Except(SourceScope.Projects(root)));
    }

    [Fact]
    public void TheMeasuredProductionFiles_AreTheCompiledOnes()
    {
        var root = CodeMetrics.FindRepoRoot();
        var compiled = SourceScope.Projects(root)
            .Where(project => CodeMetrics.IsProduction(project.Split('/')[0]))
            .SelectMany(project => CompiledFiles(root, Path.GetFileNameWithoutExtension(project)))
            .Distinct().Order(StringComparer.Ordinal).ToList();
        var measured = SourceScope.Files(root).Where(file => CodeMetrics.IsProduction(file.Split('/')[0])).ToList();

        Assert.True(compiled.SequenceEqual(measured),
            "The code-health gate must measure what the packages are built from. If a file was just added or removed, " +
            "build first; if a project has a rule of its own for its files, SourceScope needs it too." +
            $"\n  Compiled but not measured: {string.Join(", ", compiled.Except(measured))}" +
            $"\n  Measured but not compiled: {string.Join(", ", measured.Except(compiled))}");
    }

    /// <summary>The source files that the compiler was given, from the assembly's portable PDB; without generated ones.</summary>
    private static List<string> CompiledFiles(string root, string assembly)
    {
        var pdb = Path.Combine(AppContext.BaseDirectory, assembly + ".pdb");
        Assert.True(File.Exists(pdb), $"{assembly}.pdb is not next to the tests: NymBroker.Tests must reference every production project.");
        using var provider = MetadataReaderProvider.FromPortablePdbStream(File.OpenRead(pdb));
        var reader = provider.GetMetadataReader();
        return reader.Documents
            .Select(handle => RelativeTo(root, reader.GetString(reader.GetDocument(handle).Name)))
            .Where(file => !SourceScope.IsGenerated(file)).ToList();
    }

    /// <summary>A CI build writes <c>/_/</c> for the repository's root (deterministic source paths).</summary>
    private static string RelativeTo(string root, string document)
    {
        var path = document.Replace('\\', '/');
        var prefix = root.Replace('\\', '/').TrimEnd('/') + "/";
        if (path.StartsWith(prefix, OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
            return path[prefix.Length..];
        return path.StartsWith("/_/", StringComparison.Ordinal) ? path["/_/".Length..] : path;
    }
}
