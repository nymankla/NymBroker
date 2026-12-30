using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace NymBroker.Tests.CodeHealth;

/// <summary>
/// The names of measured code. <c>Name</c> is the short one for reports. <c>Of</c> is the identity that an exception
/// refers to: <c>project/Namespace.Outer.Type.Method(parameter types)</c>, unique in the repository and unchanged when
/// the code moves to another line or file of the project.
/// </summary>
internal static partial class CodeIdentity
{
    [GeneratedRegex(@"\s+")]
    private static partial Regex Whitespace();

    /// <summary>The identity of a type, or of a method or property code in it.</summary>
    public static string Of(SyntaxNode node, string project) => $"{project}/{Path(node)}";

    /// <summary>The short name: no type, no parameters.</summary>
    public static string Name(SyntaxNode m) => m switch
    {
        MethodDeclarationSyntax md => md.Identifier.Text,
        ConstructorDeclarationSyntax c => c.Modifiers.Any(x => x.IsKind(SyntaxKind.StaticKeyword)) ? ".cctor" : ".ctor",
        LocalFunctionStatementSyntax lf => "local:" + lf.Identifier.Text,
        AccessorDeclarationSyntax ad => PropertyName(ad.Parent?.Parent) + "." + ad.Keyword.Text,
        BasePropertyDeclarationSyntax p => PropertyName(p) + ".get",   // the accessor that `=>` stands for
        OperatorDeclarationSyntax od => "op" + od.CheckedKeyword.Text + od.OperatorToken.Text,
        ConversionOperatorDeclarationSyntax co => $"op {co.ImplicitOrExplicitKeyword.Text} {co.CheckedKeyword.Text}{Text(co.Type)}",
        _ => m.Kind().ToString(),
    };

    private static string PropertyName(SyntaxNode? property) => property switch
    {
        PropertyDeclarationSyntax p => p.Identifier.Text,
        EventDeclarationSyntax e => e.Identifier.Text,
        _ => "this[]",
    };

    private static string Path(SyntaxNode node)
    {
        var parent = node.Ancestors().FirstOrDefault(IsPart);
        // An accessor's property is no part of its own: "P.get" already names it.
        return (parent is null ? "" : Path(parent) + ".") + Part(node) + Ordinal(node, parent);
    }

    /// <summary>Two blocks of one method may each have a local function of the same name: the second one is <c>#2</c>.</summary>
    private static string Ordinal(SyntaxNode node, SyntaxNode? parent)
    {
        if (node is not LocalFunctionStatementSyntax) return "";
        var before = (parent ?? node.SyntaxTree.GetRoot()).DescendantNodes().OfType<LocalFunctionStatementSyntax>().TakeWhile(l => l != node)
            .Count(l => l.Ancestors().FirstOrDefault(IsPart) == parent && Part(l) == Part(node));
        return before == 0 ? "" : $"#{before + 1}";
    }

    private static bool IsPart(SyntaxNode n) => n is BaseNamespaceDeclarationSyntax or TypeDeclarationSyntax or BaseMethodDeclarationSyntax
        or LocalFunctionStatementSyntax or AccessorDeclarationSyntax or BasePropertyDeclarationSyntax { AccessorList: null };

    private static string Part(SyntaxNode n) => n switch
    {
        BaseNamespaceDeclarationSyntax ns => ns.Name.ToString(),
        // `extension(T x) { }` has no name; its receiver tells it from another block in the same class.
        TypeDeclarationSyntax t when t.Identifier.Text.Length == 0 => t.Keyword.Text + Arity(t.TypeParameterList) + Types(t.ParameterList),
        TypeDeclarationSyntax t => t.Identifier.Text + Arity(t.TypeParameterList),
        MethodDeclarationSyntax m => Explicit(m.ExplicitInterfaceSpecifier) + Name(m) + Arity(m.TypeParameterList) + Types(m.ParameterList),
        OperatorDeclarationSyntax o => Explicit(o.ExplicitInterfaceSpecifier) + Name(o) + Types(o.ParameterList),
        ConversionOperatorDeclarationSyntax c => Explicit(c.ExplicitInterfaceSpecifier) + Name(c) + Types(c.ParameterList),
        BaseMethodDeclarationSyntax m => Name(m) + Types(m.ParameterList),
        LocalFunctionStatementSyntax l => Name(l) + Arity(l.TypeParameterList) + Types(l.ParameterList),
        AccessorDeclarationSyntax { Parent.Parent: BasePropertyDeclarationSyntax p } a => Property(p) + "." + a.Keyword.Text,
        BasePropertyDeclarationSyntax p => Property(p) + ".get",
        _ => Name(n),
    };

    private static string Property(BasePropertyDeclarationSyntax p)
        => Explicit(p.ExplicitInterfaceSpecifier) + (p is IndexerDeclarationSyntax i ? $"this[{List(i.ParameterList)}]" : PropertyName(p));

    private static string Explicit(ExplicitInterfaceSpecifierSyntax? specifier) => specifier is null ? "" : Text(specifier.Name) + ".";

    private static string Arity(TypeParameterListSyntax? parameters) => parameters is null ? "" : $"`{parameters.Parameters.Count}";

    private static string Types(ParameterListSyntax? parameters) => $"({(parameters is null ? "" : List(parameters))})";

    private static string List(BaseParameterListSyntax parameters) => string.Join(", ", parameters.Parameters.Select(p =>
        // Overloads can differ in ref, out or in; `this`, `params` and `scoped` don't tell two methods apart.
        string.Concat(p.Modifiers.Where(m => m.Kind() is SyntaxKind.RefKeyword or SyntaxKind.OutKeyword or SyntaxKind.InKeyword
            or SyntaxKind.ReadOnlyKeyword).Select(m => m.Text + " ")) + (p.Type is null ? "" : Text(p.Type))));

    private static string Text(SyntaxNode type) => Whitespace().Replace(type.ToString(), " ");
}
