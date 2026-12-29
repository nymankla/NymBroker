using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace NymBroker.Tests.CodeHealth;

/// <summary>
/// A line with code on it, as its tokens with one space between them: comments and spacing are gone, the text of
/// literals is kept. <paramref name="Compared"/> is false for a <c>using</c> directive and for a line of only brackets
/// and separators, which say nothing about duplication.
/// </summary>
internal sealed record CodeLine(int Number, string Text, bool Compared)
{
    public static List<CodeLine> Of(SyntaxNode root)
        => root.DescendantTokens().SelectMany(Parts)
            .GroupBy(part => part.Line)
            .Select(line => new CodeLine(line.Key, string.Join(' ', line.Select(part => part.Text)), line.Any(part => part.Compared)))
            .ToList();

    /// <summary>A token is on one line, except a string over several lines, which is a part of each of them.</summary>
    private static IEnumerable<(int Line, string Text, bool Compared)> Parts(SyntaxToken token)
    {
        if (token.Text.Length == 0) yield break;   // the end of the file, or a token the parser added
        var line = token.GetLocation().GetLineSpan().StartLinePosition.Line + 1;
        var texts = token.Text.Split('\n');
        var compared = !IsSeparator(token) && token.Parent?.FirstAncestorOrSelf<UsingDirectiveSyntax>() is null;
        for (var i = 0; i < texts.Length; i++)
            // The indentation of a string over several lines is formatting, as it is for other code.
            if ((texts.Length == 1 ? texts[i] : texts[i].Trim()) is { Length: > 0 } text)
                yield return (line + i, text, compared);
    }

    private static bool IsSeparator(SyntaxToken token) => token.Kind() is SyntaxKind.OpenBraceToken or SyntaxKind.CloseBraceToken
        or SyntaxKind.OpenParenToken or SyntaxKind.CloseParenToken or SyntaxKind.OpenBracketToken or SyntaxKind.CloseBracketToken
        or SyntaxKind.SemicolonToken or SyntaxKind.CommaToken;
}

/// <summary>
/// Finds code that occurs more than once: every window of <see cref="Window"/> consecutive compared lines is looked up
/// in all files, and windows that follow each other in the same places are joined to one block.
/// </summary>
internal static class DuplicateFinder
{
    private const int Window = 10;

    /// <summary>Where a window starts: a file, and an index in its compared lines.</summary>
    private readonly record struct Place(int File, int Index);

    /// <returns>The duplicated blocks, the longest first, and the number of lines in them, each counted once.</returns>
    public static (List<DuplicateBlock> Blocks, int Lines) Find(IEnumerable<(string File, List<CodeLine> Code)> files)
    {
        var compared = files.Select(f => (f.File, Code: f.Code.Where(line => line.Compared).ToList())).ToList();
        var repeated = compared.SelectMany((f, file) => Enumerable.Range(0, Math.Max(0, f.Code.Count - Window + 1)).Select(index => new Place(file, index)))
            .GroupBy(p => string.Join('\n', compared[p.File].Code.GetRange(p.Index, Window).Select(line => line.Text)), StringComparer.Ordinal)
            .Select(g => g.ToList()).Where(places => places.Count > 1).ToList();

        var lines = repeated.SelectMany(places => places)
            .SelectMany(p => Enumerable.Range(p.Index, Window).Select(index => new Place(p.File, index))).Distinct().Count();
        var blocks = Join(repeated)
            .Select(b => new DuplicateBlock(b.Length, b.Starts.Select(p => Location(compared[p.File].File, compared[p.File].Code, p.Index, b.Length)).ToArray()))
            .OrderByDescending(b => b.Lines).ThenBy(b => b.Locations[0], StringComparer.Ordinal).ToList();
        return (blocks, lines);
    }

    private static string Location(string file, List<CodeLine> code, int index, int length)
        => $"{file}:{code[index].Number}-{code[index + length - 1].Number}";

    /// <summary>Joins windows that start one line after each other in all their places; the length is in compared lines.</summary>
    private static IEnumerable<(List<Place> Starts, int Length)> Join(List<List<Place>> repeated)
    {
        var known = repeated.Select(places => Key(places, 0)).ToHashSet(StringComparer.Ordinal);
        foreach (var places in repeated.Where(places => !known.Contains(Key(places, -1))))
        {
            var more = 0;
            while (known.Contains(Key(places, more + 1))) more++;
            yield return (places, Window + more);
        }
    }

    private static string Key(List<Place> places, int offset) => string.Join(',', places.Select(p => $"{p.File}:{p.Index + offset}"));
}
