namespace NymBroker.Tests.CodeHealth;

/// <summary>The rules of the gate and its exceptions, on small sources of their own.</summary>
public sealed class CodeHealthGateTests
{
    private const string Reason = "A reason that is long enough to say why splitting this method would make the code worse.";

    /// <summary>Five parameters: one above the limit.</summary>
    private const string TooMany = "int a, int b, int c, int d, int e";

    private const string Target = "P1/N.C.M(int, int, int, int, int)";

    [Fact]
    public void AnException_CoversOnlyItsTarget()
    {
        const string source = $$"""
            namespace N
            {
                class C
                {
                    void M({{TooMany}}) { }
                    void M({{TooMany}}, int f) { }
                    void M(string a, int b, int c, int d, int e) { }
                    void M<T>({{TooMany}}) { }
                    class Outer { class C { void M({{TooMany}}) { } } }
                }
                class C<T> { void M({{TooMany}}) { } }
            }
            namespace Other { class C { void M({{TooMany}}) { } } }
            """;
        var methods = CodeMetrics.MeasureMethods(source, "P1").Concat(CodeMetrics.MeasureMethods(source, "P2")).ToList();
        Assert.Equal(14, CodeHealthGate.MethodViolations(methods, []).Count);

        CodeHealthException[] exceptions = [new(Target, "Parameters", 5, Reason)];
        var violations = CodeHealthGate.MethodViolations(methods, exceptions);

        Assert.Equal(13, violations.Count);
        Assert.DoesNotContain(violations, v => v.Contains($" {Target}:", StringComparison.Ordinal));
        Assert.Empty(CodeHealthGate.ExceptionProblems(methods, exceptions));
    }

    [Theory]
    [InlineData("void M(int a) { }", "M(int)")]
    [InlineData("void M(ref int a, out string b, params int[] c) { }", "M(ref int, out string, int[])")]
    [InlineData("void M<T>(Dictionary<string,\n    T?> a) { }", "M`1(Dictionary<string, T?>)")]
    [InlineData("void I.M() { }", "I.M()")]
    [InlineData("C(int a) { }", ".ctor(int)")]
    [InlineData("static C() { }", ".cctor()")]
    [InlineData("public static C operator +(C a, C b) => a;", "op+(C, C)")]
    [InlineData("public static implicit operator string(C a) => \"\";", "op implicit string(C)")]
    [InlineData("static C I<C>.operator +(C a, C b) => a;", "I<C>.op+(C, C)")]
    [InlineData("static explicit I<C>.operator int(C a) => 1;", "I<C>.op explicit int(C)")]
    [InlineData("int P => _a ?? 0;", "P.get")]
    [InlineData("int I.P { set => _a ??= value; }", "I.P.set")]
    [InlineData("int this[string key] => _a ?? 0;", "this[string].get")]
    [InlineData("int this[string key] { get => _a ?? 0; }", "this[string].get")]
    public void Identity_OfAMember(string member, string expected)
        => Assert.Equal($"P/N.C.{expected}", Assert.Single(CodeMetrics.MeasureMethods($"namespace N;\nclass C\n{{\n{member}\n}}", "P")).Id);

    [Fact]
    public void Identity_OfALocalFunction_NamesTheMethodItIsIn()
    {
        const string source = """
            class C
            {
                void M(int a) { void Local() { } }
                void M(string a) { void Local() { } }
                int P { get { return Local(); int Local() => 1; } }
            }
            """;

        Assert.Equal(["P/C.M(int).local:Local()", "P/C.M(string).local:Local()", "P/C.P.get.local:Local()"], LocalFunctions(source));
    }

    [Fact]
    public void Identity_OfALocalFunction_InTwoBlocksOfOneMethod_HasANumber()
    {
        const string source = """
            class C
            {
                void M()
                {
                    { void L() { void L() { } } }
                    { void L() { } void L2() { } }
                }
            }
            """;

        Assert.Equal(["P/C.M().local:L()", "P/C.M().local:L().local:L()", "P/C.M().local:L()#2", "P/C.M().local:L2()"], LocalFunctions(source));
        Assert.Equal(["P/local:L()", "P/local:L()#2"], LocalFunctions("{ void L() { } } { void L() { } }"));   // top-level statements
    }

    private static IEnumerable<string> LocalFunctions(string source)
        => CodeMetrics.MeasureMethods(source, "P").Select(m => m.Id).Where(id => id.Contains("local:", StringComparison.Ordinal));

    [Fact]
    public void Identity_OfAnExtensionBlock_NamesItsReceiver()
    {
        const string source = """
            static class E
            {
                extension(string a) { public void M() { } }
                extension(int a) { public void M() { } }
            }
            """;

        var methods = CodeMetrics.MeasureMethods(source, "P");

        Assert.Equal(["P/E.extension(string).M()", "P/E.extension(int).M()"], methods.Select(m => m.Id));
        Assert.All(methods, m => Assert.Equal("E", m.Type));   // the block has no name to show
        Assert.Equal("E", Assert.Single(CodeMetrics.MeasureTypes(source)).Name);   // and is not a type of its own
    }

    [Fact]
    public void Identity_DoesNotChangeWhenTheCodeMoves()
    {
        const string source = "class C { void M(int a) { } }";

        Assert.Equal(CodeMetrics.MeasureMethods(source)[0].Id, CodeMetrics.MeasureMethods("// a new line above\n\n" + source)[0].Id);
    }

    [Fact]
    public void EachSample_IsAProjectOfItsOwn()
    {
        var types = CodeMetrics.Analyze(
        [
            new("samples/One/Program.cs", "samples", "partial class Program { }"),
            new("samples/Two/Program.cs", "samples", "partial class Program { }"),
        ]).Types;

        Assert.Equal(["samples/One/Program", "samples/Two/Program"], types.Select(t => t.Id));
    }

    [Theory]
    [InlineData(Target, "Parameters", 5, null)]
    [InlineData(Target, "Parameters", 6, "dropped to 5; lower Max from 6")]
    [InlineData(Target, "Lines", 40, "is acceptable now; remove the exception")]
    [InlineData(Target, "Colour", 5, "unknown metric")]
    [InlineData("C.M", "Parameters", 5, "no such production method")]
    [InlineData("P1/N.C.M(int)", "Parameters", 5, "no such production method")]
    public void AnException_IsARatchet(string method, string metric, int max, string? problem)
    {
        var methods = CodeMetrics.MeasureMethods($"namespace N; class C {{ void M({TooMany}) {{ }} }}", "P1");

        var problems = CodeHealthGate.ExceptionProblems(methods, [new(method, metric, max, Reason)]);

        if (problem is null)
            Assert.Empty(problems);
        else
            Assert.Contains(problem, Assert.Single(problems), StringComparison.Ordinal);
    }

    [Fact]
    public void AnException_NeedsAReason_AndIsListedOnce()
    {
        var methods = CodeMetrics.MeasureMethods($"namespace N; class C {{ void M({TooMany}) {{ }} }}", "P1");

        var problems = CodeHealthGate.ExceptionProblems(methods, [new(Target, "Parameters", 5, Reason), new(Target, "Parameters", 5, "Easier.")]);

        Assert.Collection(problems,
            p => Assert.Contains("the reason must explain", p, StringComparison.Ordinal),
            p => Assert.Contains("listed twice", p, StringComparison.Ordinal));
    }

    [Fact]
    public void AMethodAboveItsCeiling_IsAViolation()
    {
        var methods = CodeMetrics.MeasureMethods($"namespace N; class C {{ void M({TooMany}, int f) {{ }} }}", "P1");

        var violation = Assert.Single(CodeHealthGate.MethodViolations(methods, [new("P1/N.C.M(int, int, int, int, int, int)", "Parameters", 5, Reason)]));

        Assert.EndsWith("parameters 6 > 5 (its exception's ceiling)", violation, StringComparison.Ordinal);
    }

    [Fact]
    public void ConstructorParameters_AreMeasured_ButNotAWarning()
    {
        const string wideCtor = $"class A {{ A({TooMany}) {{ }} }}";
        var ctorOnly = CodeMetrics.Analyze([new("P1/A.cs", "P1", wideCtor)]);
        var both = CodeMetrics.Analyze([new("P1/A.cs", "P1", wideCtor), new("P1/B.cs", "P1", $"class B {{ void M({TooMany}) {{ }} }}")]);

        Assert.Equal(5, Assert.Single(ctorOnly.Methods).Parameters);
        Assert.Empty(CodeHealthGate.MethodViolations(ctorOnly.Methods, []));
        Assert.Equal("| Parameters | 0 | 0 | 0 |  | 4 |", Row(ctorOnly, "Parameters"));
        Assert.Equal("| Constructor parameters | | | | 5 (`A`) | measured, not enforced |", Row(ctorOnly, "Constructor parameters"));

        Assert.Contains("P1/B.M(", Assert.Single(CodeHealthGate.MethodViolations(both.Methods, [])), StringComparison.Ordinal);
        Assert.Matches(@"^\| Parameters \| 0 \(0.0 %\) \| 0 \(0.0 %\) \| 1 \(100.0 %\) \| 5 \(`B\.M`\) \| 4 \|$", Row(both, "Parameters"));

        static string Row(CodeHealthReport report, string metric)
            => Assert.Single(CodeHealthSummary.Markdown(report, exceptions: 0).Split(Environment.NewLine),
                line => line.StartsWith($"| {metric} |", StringComparison.Ordinal));
    }

    [Fact]
    public void AConstructor_NeedsNoExceptionForItsParameters_ButIsGatedOnTheRest()
    {
        var body = string.Concat(Enumerable.Repeat("Go();\n", 40));
        var methods = CodeMetrics.MeasureMethods($"class C\n{{\nC({TooMany})\n{{\n{body}}}\n}}", "P1");

        Assert.EndsWith(": lines 43 > 30", Assert.Single(CodeHealthGate.MethodViolations(methods, [])), StringComparison.Ordinal);
        Assert.Contains("not enforced for constructors", Assert.Single(CodeHealthGate.ExceptionProblems(methods,
            [new("P1/C..ctor(int, int, int, int, int)", "Parameters", 5, Reason)])), StringComparison.Ordinal);
    }

    [Fact]
    public void ALargeType_CoversOnlyItsTarget_AndIsARatchet()
    {
        var big = "namespace N;\nclass C\n{\n" + new string('\n', CodeHealthGate.TypeAcceptable) + "}\n";
        var types = CodeMetrics.Analyze(
        [
            new("P1/C.cs", "P1", big),
            new("P2/C.cs", "P2", big),
            new("P1/Nested.cs", "P1", $"class Outer\n{{\n{big.Replace("namespace N;\n", "", StringComparison.Ordinal)}}}"),
        ]).Types.ToList();
        var lines = types.Single(t => t.Id == "P1/N.C").Lines;

        LargeType[] exact = [new("P1/N.C", lines, Reason)];
        Assert.Equal(["P1/Outer", "P1/Outer.C", "P2/N.C"], types.Where(t => CodeHealthGate.TypeViolations([t], exact).Count > 0).Select(t => t.Id).Order(StringComparer.Ordinal));
        Assert.Empty(CodeHealthGate.LargeTypeProblems(types, exact));

        Assert.Contains($"lower Max from {lines + 1}", Assert.Single(CodeHealthGate.LargeTypeProblems(types, [new("P1/N.C", lines + 1, Reason)])), StringComparison.Ordinal);
        Assert.Contains("the type is gone", Assert.Single(CodeHealthGate.LargeTypeProblems(types, [new("C", lines, Reason)])), StringComparison.Ordinal);
    }
}
