using NymBroker.Core.Idempotency;
using NymBroker.Idempotency.Postgres;
using NymBroker.Idempotency.SqlServer;

namespace NymBroker.Tests;

/// <summary>The codes that a one-statement claim returns (#300), for each store that uses them.</summary>
public sealed class IdempotencyClaimCodeTests
{
    [Fact]
    public void Postgres_KnownCodesHaveTheirResult_AndAnUnknownOneThrows() => AssertCodes(PostgresIdempotencySql.ClaimResult);

    [Fact]
    public void SqlServer_KnownCodesHaveTheirResult_AndAnUnknownOneThrows() => AssertCodes(SqlServerIdempotencySql.ClaimResult);

    private static void AssertCodes(Func<object?, IdempotencyClaimResult> result)
    {
        Assert.Equal(IdempotencyClaimResult.Claimed, result(0));
        Assert.Equal(IdempotencyClaimResult.Duplicate, result(1));
        Assert.Equal(IdempotencyClaimResult.InProgress, result(2));
        Assert.Equal(IdempotencyClaimResult.InProgress, result(null));           // no row
        Assert.Equal(IdempotencyClaimResult.InProgress, result(DBNull.Value));
        Assert.Contains("unknown code 3", Assert.Throws<InvalidOperationException>(() => result(3)).Message);
    }
}
