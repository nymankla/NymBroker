using NymBroker.Endpoint.SqlServer;

namespace NymBroker.Tests;

public sealed class SqlServerQueueSqlTests
{
    [Fact]
    public void SqlServerSettings_Defaults_AreExpected()
    {
        var settings = new SqlServerSettings();

        Assert.Equal("dbo.nymbroker_messages", settings.TableName);
        Assert.Equal(10, settings.BatchSize);
        Assert.True(settings.AutoCreateTable);
        Assert.Equal(5, settings.MaxRetryCount);
        Assert.Equal(TimeSpan.FromMinutes(5), settings.LeaseTimeout);
        Assert.Empty(settings.ConnectionString);   // no default (#154)
    }

    [Fact]
    public void QuoteQualifiedIdentifier_BracketsSchemaAndTable()
    {
        Assert.Equal("[dbo].[orders]", SqlServerQueueSql.QuoteQualifiedIdentifier("dbo.orders"));
        Assert.Equal("[orders]", SqlServerQueueSql.QuoteQualifiedIdentifier("orders"));
    }

    [Fact]
    public void QuoteSimpleIdentifier_EscapesClosingBracket()
    {
        Assert.Equal("[odd]]name]", SqlServerQueueSql.QuoteSimpleIdentifier("odd]name"));
    }

    [Fact]
    public void QuoteQualifiedIdentifier_ThrowsForEmptyIdentifier()
    {
        Assert.Throws<InvalidOperationException>(() => SqlServerQueueSql.QuoteQualifiedIdentifier(" "));
    }

    [Fact]
    public void CreateSchema_IsIdempotent_ClusteredOnQueueId_WithFilteredActiveIndex()
    {
        var sql = SqlServerQueueSql.CreateSchema("dbo.orders");

        Assert.Contains("IF OBJECT_ID(N'[dbo].[orders]', N'U') IS NULL", sql);
        Assert.Contains("CREATE TABLE [dbo].[orders]", sql);
        Assert.Contains("payload          VARBINARY(MAX)   NOT NULL", sql);
        Assert.Contains("CONSTRAINT [pk_dbo_orders] PRIMARY KEY CLUSTERED (queue_id)", sql);
        Assert.Contains("CREATE INDEX [ix_dbo_orders_active]", sql);
        Assert.Contains("WHERE status IN (0, 1)", sql);
        Assert.Contains("WHERE name = N'ix_dbo_orders_active'", sql);
        Assert.Contains("sys.sp_getapplock", sql);
        Assert.Contains("@Resource = N'NymBroker:QueueSchema'", sql);
        Assert.Contains("@LockOwner = N'Transaction'", sql);
        Assert.Contains("IF @lockResult < 0", sql);
        Assert.Contains("IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;", sql);
        Assert.True(sql.IndexOf("sys.sp_getapplock", StringComparison.Ordinal) < sql.IndexOf("IF OBJECT_ID", StringComparison.Ordinal));
        Assert.True(sql.IndexOf("CREATE INDEX [ix_dbo_orders_deferred_due]", StringComparison.Ordinal) < sql.IndexOf("COMMIT TRANSACTION", StringComparison.Ordinal));
        // message_id is per-insert and never looked up, so it carries no (random GUID) unique index.
        Assert.Contains("message_id       UNIQUEIDENTIFIER NOT NULL,", sql);
        Assert.DoesNotContain("NOT NULL UNIQUE", sql);
    }

    [Theory]
    [InlineData("dbo.orders")]
    [InlineData("orders")]
    [InlineData("dbo.ordérs")]
    [InlineData("dbo.other")]
    public void CreateSchema_UsesDatabaseWideLockForAllIdentifiers(string tableName)
    {
        var sql = SqlServerQueueSql.CreateSchema(tableName);

        Assert.Contains("@Resource = N'NymBroker:QueueSchema'", sql);
    }

    [Fact]
    public void CreateSchema_EscapesQuotesInObjectIdLiteral()
    {
        var sql = SqlServerQueueSql.CreateSchema("o'brien");

        Assert.Contains("OBJECT_ID(N'[o''brien]', N'U')", sql);
    }

    [Fact]
    public void InsertMessage_UsesParameters_AndPendingLiteral()
    {
        var sql = SqlServerQueueSql.InsertMessage("orders");

        Assert.Contains("INSERT INTO [orders]", sql);
        Assert.Contains("(@messageId, 0, SYSUTCDATETIME(), 0, @payload)", sql);
    }

    // #205: DELETE TOP takes no ORDER BY and the insert had none, so the due order was up to the plan. The integration
    // test Deferred_Overdue_AreHandledInDueTimeOrder passes on the old SQL too (the plan happens to read the due index
    // in order), so this checks the SQL states the order.
    [Fact]
    public void PromoteDue_PicksAndInsertsTheEarliestDueFirst()
    {
        var sql = SqlServerQueueSql.PromoteDue("orders");

        Assert.Contains("SELECT TOP (@batchSize) deliver_at_utc, deferred_id, message_id, payload", sql);
        Assert.Contains("ORDER BY deliver_at_utc, deferred_id)\n", sql.ReplaceLineEndings("\n"));
        Assert.EndsWith("FROM @due ORDER BY deliver_at_utc, deferred_id;", sql.ReplaceLineEndings("\n").Split('\n').Single(l => l.Contains("FROM @due", StringComparison.Ordinal)).Trim());
        Assert.DoesNotContain("DELETE TOP", sql);
    }

    [Fact]
    public void FinalizeAndClaim_IsOneTransactionalBatch()
    {
        var sql = SqlServerQueueSql.FinalizeAndClaim("orders");

        Assert.Contains("SET XACT_ABORT ON;", sql);
        Assert.Contains("BEGIN TRANSACTION;", sql);
        Assert.Contains("COMMIT TRANSACTION;", sql);
        Assert.True(sql.IndexOf("UPDATE target", StringComparison.Ordinal) < sql.IndexOf("WITH claimed AS", StringComparison.Ordinal),
            "the previous batch must be finalized before the next one is claimed");
    }

    [Fact]
    public void FinalizeAndClaim_ClaimUsesReadPast_LiteralStatuses_AndOutputsPayload()
    {
        var sql = SqlServerQueueSql.FinalizeAndClaim("orders");

        Assert.Contains("WITH (UPDLOCK, READPAST, ROWLOCK)", sql);
        Assert.Contains("SELECT TOP (@batchSize)", sql);
        // Literals (not parameters) so the optimizer can match the filtered index.
        Assert.Contains("WHERE status IN (0, 1)", sql);
        Assert.Contains("ORDER BY queue_id", sql);
        Assert.Contains("DATEADD(SECOND, @leaseTimeout, SYSUTCDATETIME())", sql);
        Assert.Contains("OUTPUT inserted.queue_id, inserted.message_id, inserted.payload, inserted.attempt_count", sql);
    }

    /// <summary>The statement every batch runs must not write the attempt count: that cost about 10 % of the throughput (#271).</summary>
    [Fact]
    public void FinalizeAndClaim_WritesTheAttemptCount_OnlyWhenAsked()
    {
        const string takeBack = "attempt_count = target.attempt_count - CASE";

        Assert.DoesNotContain(takeBack, SqlServerQueueSql.FinalizeAndClaim("orders"));
        Assert.Contains(takeBack, SqlServerQueueSql.FinalizeAndClaim("orders", takeBackAttempts: true));
        Assert.Contains(takeBack, SqlServerQueueSql.Finalize("orders"));   // only on shutdown
    }

    [Fact]
    public void Finalize_SeeksByQueueId_AndGuardsOnInProgressAndAttempt()
    {
        var sql = SqlServerQueueSql.Finalize("orders");

        Assert.Contains("IF @items IS NOT NULL", sql);
        Assert.Contains("FROM OPENJSON(@items) WITH (", sql);
        Assert.Contains("INNER LOOP JOIN [orders] AS target WITH (FORCESEEK)", sql);
        Assert.Contains("status   INT           '$.status'", sql);
        Assert.Contains("WHERE target.status = 1", sql);
        Assert.Contains("AND target.attempt_count = source.attempt", sql);
        Assert.Contains("CASE WHEN source.status = 2 THEN SYSUTCDATETIME() ELSE NULL END", sql);
        Assert.Contains("CASE WHEN source.status = 3 THEN SYSUTCDATETIME() ELSE NULL END", sql);
        Assert.DoesNotContain("WITH claimed AS", sql);
    }
}
