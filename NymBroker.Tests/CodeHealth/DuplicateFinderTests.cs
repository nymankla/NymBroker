namespace NymBroker.Tests.CodeHealth;

/// <summary>What counts as duplicated code: 10 consecutive code lines that occur more than once in production code.</summary>
public sealed class DuplicateFinderTests
{
    private const string Production = "NymBroker.Core";

    [Fact]
    public void ABlockInTwoFiles_IsDuplicated()
    {
        var report = Analyze(("A.cs", Lines("a", 3) + Lines("same", 10)), ("B.cs", Lines("same", 10) + Lines("b", 3)));

        var group = Assert.Single(report.Duplicates);
        Assert.Equal([$"{Production}/A.cs", $"{Production}/B.cs"], group.Files);
        Assert.Equal(20, report.DuplicatedLines);
        Assert.Equal(26, report.ProductionCodeLines);
        Assert.Equal(100.0 * 20 / 26, report.DuplicationPercent, precision: 6);
    }

    [Fact]
    public void ABlockOneLineTooShort_IsNot()
    {
        var report = Analyze(("A.cs", Lines("a", 3) + Lines("same", 9)), ("B.cs", Lines("same", 9) + Lines("b", 3)));

        Assert.Empty(report.Duplicates);
        Assert.Equal(0, report.DuplicatedLines);
    }

    [Fact]
    public void ABlockTwiceInOneFile_IsDuplicated()
    {
        var report = Analyze(("A.cs", Lines("same", 10) + Lines("between", 2) + Lines("same", 10)));

        Assert.Equal([$"{Production}/A.cs"], Assert.Single(report.Duplicates).Files);
        Assert.Equal(20, report.DuplicatedLines);
    }

    [Fact]
    public void OverlappingWindows_CountEachLineOnce()
    {
        // 13 equal lines are four windows of ten in each file.
        var report = Analyze(("A.cs", Lines("same", 13)), ("B.cs", Lines("same", 13)));

        Assert.Equal(4, Assert.Single(report.Duplicates).Windows);
        Assert.Equal(26, report.DuplicatedLines);
        Assert.Equal(100, report.DuplicationPercent);
    }

    [Fact]
    public void ARunOfEqualLines_DuplicatesItself()
    {
        // Windows of one file may overlap: lines 1-10 and 2-11 are the same ten lines of code.
        var run = string.Concat(Enumerable.Repeat("Repeat();\n", 11));

        Assert.Equal(11, Analyze(("A.cs", run)).DuplicatedLines);
        Assert.Equal(0, Analyze(("A.cs", run[..^"Repeat();\n".Length])).DuplicatedLines);
    }

    [Fact]
    public void LinesWithOnlyBraces_AndUsings_AreNotPartOfABlock()
    {
        var report = Analyze(
            ("A.cs", "using System;\n" + Lines("same", 5) + "{\n}\n" + Lines("more", 5)),
            ("B.cs", "using System;\n" + Lines("same", 5) + "\n" + Lines("more", 5)));

        Assert.Equal(20, report.DuplicatedLines);
    }

    [Theory]
    [InlineData("NymBroker.Tests")]
    [InlineData("samples")]
    public void TestsAndSamples_AreNotCompared(string area)
    {
        var report = CodeMetrics.Analyze(
        [
            new($"{Production}/A.cs", Production, Lines("same", 12)),
            new($"{area}/B.cs", area, Lines("same", 12)),
            new($"{area}/C.cs", area, Lines("same", 12)),
        ]);

        Assert.Empty(report.Duplicates);
        Assert.Equal(0, report.DuplicatedLines);
    }

    private static CodeHealthReport Analyze(params (string File, string Text)[] files)
        => CodeMetrics.Analyze(files.Select(f => new CodeMetrics.Source($"{Production}/{f.File}", Production, f.Text)));

    /// <summary>Different statements, one per line: <c>name1(); name2(); …</c></summary>
    private static string Lines(string name, int count)
        => string.Concat(Enumerable.Range(1, count).Select(i => $"{name}{i}();\n"));
}
