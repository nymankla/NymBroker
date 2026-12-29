namespace NymBroker.Tests.CodeHealth;

/// <summary>What each metric counts, on small sources of their own: independent of the production code and its baseline.</summary>
public sealed class CodeMetricsTests
{
    [Fact]
    public void Metrics_OfAKnownMethod()
    {
        const string source = """
            class C
            {
                void M(int a, bool b)
                {
                    if (a > 0)
                    {
                        for (var i = 0; i < a; i++)
                        {
                            if (b && a > 1) { }
                        }
                    }
                    else { }
                }
            }
            """;

        var m = Assert.Single(CodeMetrics.MeasureMethods(source));

        Assert.Equal(("C", "M", 3), (m.Type, m.Name, m.Line));
        Assert.Equal(11, m.Lines);
        Assert.Equal(5, m.Cyclomatic);   // 1 + if + for + if + &&
        Assert.Equal(8, m.Cognitive);    // if 1, for 2 (nested), inner if 3, && 1, else 1
        Assert.Equal(3, m.Nesting);
        Assert.Equal(2, m.Parameters);
    }

    [Fact]
    public void Metrics_LocalFunctionsAndElseIf()
    {
        const string source = """
            class C
            {
                int M(int a)
                {
                    if (a == 1) return 1;
                    else if (a == 2) return 2;
                    return Local(a);

                    int Local(int x) => x > 0 ? x : -x;
                }
            }
            """;

        var methods = CodeMetrics.MeasureMethods(source);
        var outer = Assert.Single(methods, m => m.Name == "M");
        var local = Assert.Single(methods, m => m.Name == "local:Local");

        Assert.Equal((3, 2), (outer.Cyclomatic, outer.Cognitive));   // the local function's ?: is not counted here
        Assert.Equal((2, 1), (local.Cyclomatic, local.Cognitive));
    }

    [Fact]
    public void Metrics_DoNotCountACancellationToken()
    {
        const string source = """
            using System.Threading;
            class C
            {
                void M(int a, string b, CancellationToken ct) { }
                void N(int a, System.Threading.CancellationToken cancellationToken = default) { }
            }
            """;

        var methods = CodeMetrics.MeasureMethods(source);

        Assert.Equal(2, Assert.Single(methods, m => m.Name == "M").Parameters);
        Assert.Equal(1, Assert.Single(methods, m => m.Name == "N").Parameters);
    }

    [Fact]
    public void TypeSize_AddsUpTheFilesOfAPartialClass()
    {
        const string part = """
            namespace N;
            partial class C
            {
                void M() { }
            }
            """;
        const string others = """
            namespace N;
            partial class C<T>
            {
            }
            class D { partial class C { } }
            """;

        var types = CodeMetrics.MeasureTypes(part, part, others);

        Assert.Equal((8, 2, 2), types.Where(t => t.Declarations > 1).Select(t => (t.Lines, t.Methods, t.Declarations)).Single());
        Assert.Equal(4, types.Count);   // C, C<T>, D and D.C
    }

    [Fact]
    public void SwitchExpression_CountsEveryArm_AndOneCognitiveStep()
    {
        var m = Measure("""
            string M(int a, bool b) => a switch
            {
                1 => "one",
                2 when b && a > 0 => "two",
                3 or 4 => "few",
                _ => "many",
            };
            """);

        Assert.Equal(6, m.Cyclomatic);   // 1 + four arms, also the discard + &&; `or` in a pattern is not a branch
        Assert.Equal(2, m.Cognitive);    // the switch 1, && 1; the arms cost nothing
        Assert.Equal(1, m.Nesting);
    }

    [Fact]
    public void SwitchExpression_InAnArm_CostsItsNesting()
    {
        var m = Measure("""
            int M(int a, int b) => a switch
            {
                1 => b switch { 1 => 11, _ => 10 },
                _ => b > 0 ? 1 : 0,
            };
            """);

        Assert.Equal(6, m.Cyclomatic);   // 1 + two arms + two inner arms + ?:
        Assert.Equal(5, m.Cognitive);    // the switch 1, the inner switch 2, ?: 2
        Assert.Equal(2, m.Nesting);
    }

    [Fact]
    public void SwitchStatement_DoesNotCountTheDefaultLabel()
    {
        var m = Measure("""
            int M(object a)
            {
                switch (a)
                {
                    case 1: return 1;
                    case string s when s.Length > 0: return 2;
                    default: return 0;
                }
            }
            """);

        Assert.Equal((3, 1, 1), (m.Cyclomatic, m.Cognitive, m.Nesting));
    }

    [Fact]
    public void Lambda_CostsNothingItself_ButItsBodyIsOneLevelDeeper()
    {
        var plain = Measure("void M() { Run(() => Go()); }");
        var branch = Measure("void M() { Run(x => { if (x) Go(); }); }");
        var nested = Measure("void M() { Run(x => Run(delegate(bool y) { if (y) Go(); })); }");

        Assert.Equal((1, 0, 0), (plain.Cyclomatic, plain.Cognitive, plain.Nesting));
        Assert.Equal((2, 2, 2), (branch.Cyclomatic, branch.Cognitive, branch.Nesting));
        Assert.Equal((2, 3, 3), (nested.Cyclomatic, nested.Cognitive, nested.Nesting));
    }

    [Fact]
    public void Lambda_BelongsToTheMethodItIsIn()
    {
        var m = Measure("async Task M() { await Run(async x => { await Go(); return x ?? 1; }); }");

        Assert.Equal((2, 2), (m.Cyclomatic, m.Awaits));
    }

    [Fact]
    public void LogicalOperators_CostOnePerRunOfTheSameOperator()
    {
        Assert.Equal(1, Measure("bool M(bool a, bool b, bool c) => a && b && c;").Cognitive);
        Assert.Equal(2, Measure("bool M(bool a, bool b, bool c) => a && b || c;").Cognitive);
        Assert.Equal(3, Measure("bool M(bool a, bool b, bool c) => a && b && c;").Cyclomatic);
    }

    [Fact]
    public void ExpressionBodiedProperty_WithBranches_IsMeasuredAsItsGetter()
    {
        var m = Measure("""
            string P => _a switch
            {
                1 => "one",
                _ when _b && _c => "two",
                _ => "many",
            };
            """);

        Assert.Equal(("P.get", 6), (m.Name, m.Lines));
        Assert.Equal((5, 2, 1, 0), (m.Cyclomatic, m.Cognitive, m.Nesting, m.Parameters));   // 1 + three arms + &&
    }

    [Theory]
    [InlineData("int P => _a ?? 0;", "P.get")]
    [InlineData("int P { get => _a ?? 0; set => _a = value; }", "P.get")]
    [InlineData("int P { get { return 1; } set { if (value > 0) _a = value; } }", "P.set")]
    [InlineData("int this[int i] => i > 0 ? i : 0;", "this[].get")]
    [InlineData("int this[int i] { get => i > 0 ? i : 0; }", "this[].get")]
    [InlineData("event Action E { add { if (_a > 0) _e += value; } remove { _e -= value; } }", "E.add")]
    public void ShortPropertyCode_IsMeasuredWhenItBranches(string property, string name)
    {
        var m = Measure(property);

        Assert.Equal((name, 2), (m.Name, m.Cyclomatic));
    }

    [Theory]
    [InlineData("int P => _a;")]
    [InlineData("int P => Compute(_a, 1);")]
    [InlineData("int P { get; set; } = 1;")]
    [InlineData("int P { get => _a; set => _a = value; }")]
    [InlineData("int this[int i] => _a;")]
    public void SimplePropertyCode_IsLeftOut(string property)
        => Assert.Empty(CodeMetrics.MeasureMethods($"class C\n{{\n{property}\n}}"));

    [Fact]
    public void LongPropertyCode_IsMeasuredWithoutABranch()
    {
        var expression = Measure("string P =>\n\"a\" +\n\"b\" +\n\"c\" +\n\"d\";");
        var accessor = Measure("int P\n{\nget\n{\nGo();\nreturn 1;\n}\n}");

        Assert.Equal((5, 1), (expression.Lines, expression.Cyclomatic));
        Assert.Equal((5, 1), (accessor.Lines, accessor.Cyclomatic));
    }

    private static MethodMetrics Measure(string method) => Assert.Single(CodeMetrics.MeasureMethods($"class C\n{{\n{method}\n}}"));
}
