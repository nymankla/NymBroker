using System.Reflection;
using System.Text.RegularExpressions;
using NymBroker.Endpoint.MySql;
using NymBroker.Endpoint.Postgres;
using NymBroker.Endpoint.Sqlite;
using NymBroker.Endpoint.SqlServer;
using NymBroker.Tests.CodeHealth;

namespace NymBroker.Tests;

/// <summary>
/// Keeps the four SQL queue endpoints from drifting apart: what one of them offers, the others must offer too, or it is
/// listed in <see cref="Differences"/> with the reason. How they behave is compared by <see cref="FailedMessageContractTests{TEndPoint}"/>.
/// </summary>
public sealed partial class SqlEndPointParityTests
{
    /// <summary>One endpoint package; <paramref name="Db"/> is the prefix of its type names.</summary>
    private sealed record Package(string Db, Type EndPoint, object DefaultSettings)
    {
        public Type Settings => DefaultSettings.GetType();

        /// <summary>The name with this package's own prefix taken out, so that the packages can be compared.</summary>
        public string Neutral(string name) => name.Replace(Db, "<Db>", StringComparison.Ordinal);
    }

    private static readonly Package[] Packages =
    [
        new("Sqlite", typeof(SqliteEndPoint), new SqliteSettings()),
        new("Postgres", typeof(PostgresEndPoint), new PostgresSettings()),
        new("SqlServer", typeof(SqlServerEndPoint), new SqlServerSettings()),
        new("MySql", typeof(MySqlEndPoint), new MySqlSettings()),
    ];

    /// <summary>
    /// How each database is meant to differ from the others, as a part of the item's text: something only it has, or
    /// something it lacks or has another value for. Add one only with the reason.
    /// </summary>
    private static readonly Dictionary<string, string[]> Differences = new()
    {
        ["Sqlite"] =
        [
            "JournalMode", "Synchronous", "BusyTimeout",   // pragmas of a database file; the others are servers
            "ReadAsync(",                                  // reads without a broker, for tests and samples
            "String Sql", "WithSql(",                      // the earlier config type name (#155)
        ],
        ["Postgres"] =
        [
            "UseNotifications",                            // LISTEN/NOTIFY has no equivalent in the others
            "Npgsql.NpgsqlDataSource",                     // the application's own data source (#138); the others pool by connection string
        ],
        ["SqlServer"] = [],
        ["MySql"] = [],
    };

    /// <summary>What is compared, by name: each lists everything a package has of that kind.</summary>
    private static readonly Dictionary<string, Func<Package, IEnumerable<string>>> Aspects = new()
    {
        ["interfaces"] = p => p.EndPoint.GetInterfaces().Select(i => i.ToString()),
        ["endpoint members"] = p => PublicMembers(p, p.EndPoint),
        ["settings"] = p => PublicMembers(p, p.Settings),
        ["setting defaults"] = p => p.Settings.GetProperties()
            .Where(s => s.Name != "TableName")   // follows the naming style of its database
            .Select(s => $"{s.Name} = {s.GetValue(p.DefaultSettings)}"),
        ["other public types"] = p => p.EndPoint.Assembly.GetExportedTypes()   // Add…EndPoint, With…, the config type names
            .Where(t => !t.IsNested && t != p.EndPoint && t != p.Settings)
            .SelectMany(t => PublicMembers(p, t).Prepend(p.Neutral(t.Name))),
    };

    public static TheoryData<string> AspectNames => [.. Aspects.Keys];

    [Theory]
    [MemberData(nameof(AspectNames))]
    public void EndPoints_OfferTheSame(string aspect)
    {
        var problems = NotInAll(aspect)
            .Where(d => !d.With.All(db => IsListed(db, d.Item)) && !d.Without.All(db => IsListed(db, d.Item)))
            .Select(d => $"  {d.Item}\n    in {string.Join(", ", d.With)}, not in {string.Join(", ", d.Without)}")
            .ToList();

        Assert.True(problems.Count == 0,
            $"The SQL endpoints differ in their {aspect}. Make them the same, or list it in Differences with the reason:\n" + string.Join("\n", problems));
    }

    [Fact]
    public void Differences_AreStillDifferences()
    {
        var items = Aspects.Keys.SelectMany(NotInAll).ToList();
        Assert.All(Packages, p => Assert.All(Differences[p.Db], entry =>
            Assert.Contains(items, d => d.Item.Contains(entry) && (d.With.SequenceEqual([p.Db]) || d.Without.SequenceEqual([p.Db])))));
    }

    private static bool IsListed(string db, string item) => Differences[db].Any(item.Contains);

    /// <summary>What some packages have and others don't.</summary>
    private static IEnumerable<(string Item, string[] With, string[] Without)> NotInAll(string aspect)
    {
        var found = Packages.Select(p => (p.Db, Items: Aspects[aspect](p).ToHashSet())).ToList();
        return found.SelectMany(f => f.Items).Distinct().Order()
            .Select(item => (Item: item,
                With: found.Where(f => f.Items.Contains(item)).Select(f => f.Db).ToArray(),
                Without: found.Where(f => !f.Items.Contains(item)).Select(f => f.Db).ToArray()))
            .Where(d => d.Without.Length > 0);
    }

    /// <summary>
    /// Opening a connection and creating the table is <c>shared/Queue/QueueTableSchema.cs</c>, with one subclass per
    /// database. A connection opened any other way may find no table.
    /// </summary>
    [Fact]
    public void EndPoints_OpenConnectionsOnlyThroughTheSharedSchemaClass()
        => Assert.All(Packages, p =>
        {
            Assert.Equal("QueueTableSchema`1", p.EndPoint.Assembly.GetType($"{p.EndPoint.Namespace}.{p.Db}QueueSchema")?.BaseType?.Name);

            var folder = Path.Combine(CodeMetrics.FindRepoRoot(), p.EndPoint.Namespace!);
            var opened = Directory.GetFiles(folder, "*.cs").SelectMany(File.ReadLines)
                .SelectMany(line => OpenCall().Matches(line)).Select(m => m.Groups["on"].Value).Distinct().Order();
            // SQLite's health check probes with a connection of its own, so it doesn't wait for the endpoint's lock.
            Assert.Equal(p.Db == "Sqlite" ? ["_schema", "probe"] : ["_schema"], opened);
        });

    [GeneratedRegex(@"(?<on>\w+)\.Open(Connection)?(Async)?\(")]
    private static partial Regex OpenCall();

    private static IEnumerable<string> PublicMembers(Package package, Type type)
        => type.GetMembers(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly)
            .Where(m => m is not MethodInfo { IsSpecialName: true } and not Type)
            .Select(m => $"{package.Neutral(type.Name)}: {package.Neutral(m.ToString()!)}");
}
