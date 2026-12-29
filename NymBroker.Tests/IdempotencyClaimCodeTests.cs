using System.Globalization;
using NymBroker.Core.Idempotency;
using NymBroker.Idempotency.MySql;
using NymBroker.Idempotency.Postgres;
using NymBroker.Idempotency.Sqlite;
using NymBroker.Idempotency.SqlServer;

namespace NymBroker.Tests;

/// <summary>The codes that a one-statement claim returns (#300), for each store that uses them.</summary>
public sealed class IdempotencyClaimCodeTests
{
    [Fact]
    public void Postgres_KnownCodesHaveTheirResult_AndAnUnknownOneThrows() => AssertCodes(PostgresIdempotencySql.ClaimResult);

    [Fact]
    public void SqlServer_KnownCodesHaveTheirResult_AndAnUnknownOneThrows() => AssertCodes(SqlServerIdempotencySql.ClaimResult);

    [Fact]
    public void TheClaimSql_DoesNotDependOnTheCulture()
    {
        static string[] Build(string culture)
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(culture);   // flows with this test only
            return [PostgresIdempotencySql.Claim("t"), SqlServerIdempotencySql.Claim("t"), MySqlIdempotencySql.Claim("t"), SqliteIdempotencySql.Claim("t")];
        }

        Assert.Equal(Build(""), Build("sv-SE"));   // Swedish writes a negative number with U+2212
    }

    private static void AssertCodes(Func<object?, IdempotencyClaimResult> result)
    {
        Assert.Equal(IdempotencyClaimResult.Claimed, result(0));
        Assert.Equal(IdempotencyClaimResult.Duplicate, result(1));
        Assert.Equal(IdempotencyClaimResult.InProgress, result(2));
        Assert.Equal(IdempotencyClaimResult.InProgress, result(null));           // no row
        Assert.Equal(IdempotencyClaimResult.InProgress, result(DBNull.Value));
        Assert.Contains("unknown code 4", Assert.Throws<InvalidOperationException>(() => result(4)).Message);
        Assert.Contains("a status that this version", Assert.Throws<InvalidOperationException>(() => result(3)).Message);   // #326
    }
}
