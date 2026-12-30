namespace NymBroker.Tests.CodeHealth;

/// <summary>What counts as duplicated code: 10 consecutive code lines that occur more than once in production code.</summary>
public sealed class DuplicateFinderTests
{
    private const string Production = "NymBroker.Core";

    [Fact]
    public void ABlockInTwoFiles_IsDuplicated()
    {
        var report = Analyze(("A.cs", Lines("a", 3) + Lines("same", 10)), ("B.cs", Lines("same", 10) + Lines("b", 3)));

        AssertBlock(report, 10, "A.cs:4-13", "B.cs:1-10");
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

        AssertBlock(report, 10, "A.cs:1-10", "A.cs:13-22");
        Assert.Equal(20, report.DuplicatedLines);
    }

    [Fact]
    public void OverlappingWindows_CountEachLineOnce()
    {
        // 13 equal lines are four windows of ten in each file, and one block.
        var report = Analyze(("A.cs", Lines("same", 13)), ("B.cs", Lines("same", 13)));

        AssertBlock(report, 13, "A.cs:1-13", "B.cs:1-13");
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

        AssertBlock(report, 10, "A.cs:2-13", "B.cs:2-12");
        Assert.Equal(20, report.DuplicatedLines);
    }

    [Fact]
    public void ALineInSeveralBlocks_IsCountedOnce()
    {
        // A and B share 20 lines; C has the last 10 of them too.
        var report = Analyze(("A.cs", Lines("same", 20)), ("B.cs", Lines("same", 20)), ("C.cs", Lines("same", 20)[(Lines("same", 10).Length)..]));

        Assert.Equal(2, report.Duplicates.Count);
        Assert.Equal([$"{Production}/A.cs:1-20", $"{Production}/B.cs:1-20"], report.Duplicates[0].Locations);
        Assert.Equal([$"{Production}/A.cs:11-20", $"{Production}/B.cs:11-20", $"{Production}/C.cs:1-10"], report.Duplicates[1].Locations);
        Assert.Equal(50, report.DuplicatedLines);
        Assert.Equal(100, report.DuplicationPercent);
    }

    [Fact]
    public void SpacingAndComments_DoNotHideACopy()
    {
        const string formatted = """
            /// <summary>A comment above.</summary>
                Call( a,b );   // a comment at the end

            /* a comment
               over two lines */
            var x=a+b;
            """;
        const string plain = """
            Call(a, b);
            var x = a + b;
            """;

        var report = Analyze(("A.cs", formatted + "\n" + Lines("same", 8)), ("B.cs", plain + "\n" + Lines("same", 8)));

        AssertBlock(report, 10, "A.cs:2-14", "B.cs:1-10");
        Assert.Equal((20, 20), (report.DuplicatedLines, report.ProductionCodeLines));
    }

    [Theory]
    [InlineData("Run(\"a b\");", "Run(\"a b\");", true)]
    [InlineData("Run(\"a b\");", "Run(\"a  b\");", false)]
    [InlineData("Run(\"a\");", "Run(\"b\");", false)]
    [InlineData("Run(\"// a\");", "Run(\"// b\");", false)]
    [InlineData("Run(1);", "Run(2);", false)]
    [InlineData("Run(a);", "Run(b);", false)]
    public void Literals_AndNames_AreCompared(string first, string second, bool same)
    {
        var report = Analyze(("A.cs", first + "\n" + Lines("same", 9)), ("B.cs", second + "\n" + Lines("same", 9)));

        Assert.Equal(same ? 1 : 0, report.Duplicates.Count);
    }

    [Fact]
    public void AStringOverSeveralLines_IsComparedLineByLine()
    {
        // Lines that would be left out as a comment, a using or a bracket are text here. The indentation is not compared.
        static string Script(string indent, string comment)
            => "Run(\"\"\"\n" + string.Concat(new[] { "BEGIN", comment, "using x", "(", "a", "b", ")", ";", "END" }.Select(l => $"{indent}{l}\n")) + $"{indent}\"\"\");\n";

        AssertBlock(Analyze(("A.cs", Script("  ", "// one")), ("B.cs", Script("    ", "// one"))), 11, "A.cs:1-11", "B.cs:1-11");
        Assert.Empty(Analyze(("A.cs", Script("  ", "// one")), ("B.cs", Script("  ", "// two"))).Duplicates);
    }

    [Fact]
    public void CodeLines_AreTheLinesWithCode()
    {
        var file = Assert.Single(Analyze(("A.cs", "// comment\n\nclass C /* c */\n{\n    /* only\n       a comment */\n}\n")).Files);

        Assert.Equal((8, 3), (file.Lines, file.Code));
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

    private static void AssertBlock(CodeHealthReport report, int lines, params string[] locations)
    {
        var block = Assert.Single(report.Duplicates);
        Assert.Equal(lines, block.Lines);
        Assert.Equal(locations.Select(l => $"{Production}/{l}"), block.Locations);
    }

    /// <summary>Different statements, one per line: <c>name1(); name2(); …</c></summary>
    private static string Lines(string name, int count)
        => string.Concat(Enumerable.Range(1, count).Select(i => $"{name}{i}();\n"));
}
