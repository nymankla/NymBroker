using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using System.Security.Cryptography;
using NymBroker.Benchmarks;
using NymBroker.Core.DI;
using NymBroker.Core.Endpoint;
using NymBroker.Core.Factory;
using NymBroker.Core;
using NymBroker.Core.Route;
using NymBroker.Core.Splitter;
using NymBroker.Dashboard;
using Microsoft.Extensions.Hosting;
using NymBroker.Endpoint.Sqlite;
using NymBroker.Endpoint.Postgres;
using NymBroker.Endpoint.RabbitMq;
using NymBroker.Endpoint.SqlServer;
using NymBroker.Endpoint.AzureServiceBus;
using NymBroker.Endpoint.AwsSqs;
using NymBroker.Endpoint.MySql;
using NymBroker.Endpoint.Http;
using NymBroker.Idempotency.Postgres;
using NymBroker.Idempotency.Sqlite;
using NymBroker.Idempotency.SqlServer;
using NymBroker.Idempotency.MySql;
using NymBroker.Outbox.Sqlite;
using NymBroker.Outbox.Postgres;
using NymBroker.Outbox.SqlServer;
using NymBroker.Outbox.MySql;
using NymBroker.Core.Consume;
using NymBroker.Core.Diagnostics;
using NymBroker.Core.Idempotency;
using NymBroker.Core.Message;
using NymBroker.Core.Outbox;
using NymBroker.Core.Protection;
using NymBroker.Core.Resilience;
using System.Data.Common;
using Microsoft.Data.Sqlite;
using MySqlConnector;
using Amazon.Runtime;
using Amazon.SQS;
using Azure.Messaging.ServiceBus;
using Npgsql;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

const int    MemoryCount  = 50_000;
const int    FileCount    = 100;
const int    SqlCount     = 1_000;
const int    PgCount      = 1_000;
const int    MssqlCount   = 1_000;
const int    SbCount      = 200;      // the emulator limits this to about 35 messages a second
const int    RabbitCount  = 1_000;
const int    SqsCount     = 1_000;
const int    MySqlCount   = 1_000;
const int    SplitCount   = 200;
const int    SplitThresholdBytes = 16 * 1024;
const int    BacklogFactor = 5;       // a drain scenario reads this many times the transport's message count
const int    SlowPathCount = 10_000;  // scenarios that do far more per message than the fast in-process ones
const int    LargeCount    = 5_000;
// A consumer that waits like one doing I/O (#126): one message at a time against MaxConcurrentCalls.
const int    SlowConsumerCount = 400;
var SlowConsumerDelay = TimeSpan.FromMilliseconds(5);
// In-process scenarios finish in about a second, so one run is mostly noise and JIT warm-up. They get their own
// warm-up pass, then several measured runs; the median run is reported.
const int    InProcessWarmup = 10_000;
const int    InProcessRuns   = 5;
const string PgConnStr    = "Host=localhost;Database=nymbroker;Username=postgres;Password=postgres";
// Service Bus emulator (scripts/setup-servicebus.ps1); AMQP on 5673 because RabbitMQ owns 5672.
const string SbConnStr    = "Endpoint=sb://localhost:5673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
const string SbQueue      = "nymbroker.bench";
const string MssqlConnStr = "Server=localhost,1433;Database=nymbroker;User Id=sa;Password=NymBroker!Dev123;TrustServerCertificate=True";
const string MssqlTable   = "dbo.nymbroker_bench";
const string RabbitQueue  = "nymbroker.bench";
const string RabbitMgmt   = "http://localhost:15672";
// ElasticMQ (scripts/setup-sqs.ps1); the bench queue is created on first run.
const string SqsServiceUrl = "http://localhost:9324";
const string SqsQueue      = "nymbroker-bench";
const string MySqlConnStr  = "Server=localhost;Port=3306;Database=nymbroker;User ID=root;Password=NymBroker!Dev123";
const string MySqlTable    = "nymbroker_bench";
const string IdempotencyTable   = "nymbroker_bench_idempotency";
const string OutboxTable        = "nymbroker_bench_outbox";
const string MssqlOutboxTable   = "dbo.nymbroker_bench_outbox";
const string MssqlIdempotencyTable = "dbo.nymbroker_bench_idempotency";
// The outbox and the inbox need a database file that the application's connection and the broker's share.
var SqliteOutboxConnStr = $"Data Source={Path.Combine(AppContext.BaseDirectory, "bench-outbox.db")}";
var SqliteInboxConnStr  = $"Data Source={Path.Combine(AppContext.BaseDirectory, "bench-inbox.db")}";
// A committed row is sent within this time; the default 1 s would make the outbox rows show the poll interval.
var OutboxPollInterval = TimeSpan.FromMilliseconds(10);
var Settings = Path.Combine(AppContext.BaseDirectory, "benchmarksettings.json");
// --latency: also collect the broker's own metrics (slows the run; see LatencyRecorder).
var Latency = args.Contains("--latency");
// --filter <text>: run only the scenarios whose name contains the text.
var filterAt = Array.IndexOf(args, "--filter");
var Filter = filterAt >= 0 && filterAt + 1 < args.Length ? args[filterAt + 1] : null;

Console.OutputEncoding = System.Text.Encoding.UTF8;
Console.WriteLine("NymBroker Throughput Benchmarks");
Console.WriteLine(new string('=', 42));
Console.WriteLine($"  In-process scenarios: median of {InProcessRuns} runs, each after its own warm-up");
Console.WriteLine($"  Other scenarios     : one run after one warm-up message or batch; transports are skipped if not reachable");
if (Filter != null) Console.WriteLine($"  --filter           : only scenarios containing '{Filter}'");
if (Latency) Console.WriteLine("  --latency        : broker metrics collected; Msg/sec is lower than without it");
Console.WriteLine();

// Large, highly compressible payload — big enough to require several split parts at
// SplitThresholdBytes, and repetitive enough that compression noticeably shrinks it.
var splitPayload = string.Concat(Enumerable.Repeat("The quick brown fox jumps over the lazy dog. ", 6_000));
// As large, but about as hard to compress as text gets: Base64 of random bytes.
var randomPayload = Convert.ToBase64String(RandomNumberGenerator.GetBytes(200_000));
var largePayload = new string('X', 64 * 1024);

Console.Write("Warming up... ");
// A full in-process scenario, not a token run: the first scenarios measured otherwise ran up to 2× slower than the
// same scenario later in the process (GC budgets, thread pool and shared JIT code still settling).
await RunAsync("_warmup", "Memory", MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup);
Console.WriteLine("done");
Console.WriteLine();

Console.WriteLine("Running scenarios:");
var results = new List<BenchmarkResult?>
{
    // ── The pipeline ─────────────────────────────────────────────────────────────────────────────────────
    await RunAsync("Memory – direct",      "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup),
    // The same with the dashboard's metric collector listening: what having the dashboard costs per message.
    await RunAsync("Memory – + dashboard",  "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, dashboard: true),
    await RunAsync("Memory – 8 producers", "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, producers: 8),
    await RunAsync("Memory – batch/100",   "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, postBatchSize: 100),
    await RunAsync("Memory – 64 KB",       "Memory",  LargeCount,  runs: InProcessRuns, warmup: LargeCount,
        messageFactory: i => new BenchmarkMessage(i, largePayload)),
    await RunAsync("Memory – routed",      "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => b.AddRoute<BenchmarkMessage>(r => r.To("MemoryRouted").WhenFrom("Memory"))),
    // 19 routes read the message and do not match; the 20th sends it on.
    await RunAsync("Memory – 20 routes",   "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b =>
        {
            for (var i = 0; i < 19; i++)
                b.AddRoute<BenchmarkMessage>(r => r.To("MemoryRouted").When(m => m.GetProperty("seq").GetInt32() < 0).WhenFrom("Memory"));
            b.AddRoute<BenchmarkMessage>(r => r.To("MemoryRouted").WhenFrom("Memory"));
        }),
    await RunAsync("Memory – wire tap",    "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => AddSink(b, "Tap", signal: false).AddWireTap("Tap")),
    await RunAsync("Memory – 2 wire taps", "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => AddSink(AddSink(b, "Tap1", signal: false), "Tap2", signal: false).AddWireTap("Tap1").AddWireTap("Tap2")),
    await RunAsync("Memory – background tap", "Memory", MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => AddSink(b, "Tap", signal: false).AddWireTap("Tap", o => o.SendInBackground = true)),
    await RunAsync("Input transformer",    "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, bareInput: true,
        configureBuilder: b => b.AddInputTransformer<BareJsonInputTransformer>("Memory")),
    await RunAsync("Output transformer",   "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b =>
        {
            AddSink(b, "Partner", signal: true).AddOutputTransformer<BareJsonOutputTransformer>("Partner");
            b.AddRoute<BenchmarkMessage>(r => r.To("Partner").WhenFrom("Memory"));
        }),
    // The built-in filter logs at Debug; the benchmark logs at Error, so this is the filter stage as in production.
    await RunAsync("Memory – logging filter", "Memory", MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => b.AddMessageLoggingFilter()),
    await RunAsync("Memory – TTL check",   "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => b.DiscardMessagesOlderThan(TimeSpan.FromMinutes(5))),
    // An ActivityListener that records every activity, as an OpenTelemetry exporter would.
    await RunAsync("Memory – tracing",     "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, tracing: true),
    await RunAsync("Memory – AES-GCM",     "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => b.ProtectPayloads(
            new AesGcmPayloadProtector(new AesGcmPayloadProtectorOptions { CurrentKeyId = "bench" }.AddKey("bench", RandomNumberGenerator.GetBytes(32))),
            o => o.ForEndpoints("Memory"))),
    // Limits far above the rate reached, so the rows show what checking them costs, not a wait.
    await RunAsync("Memory – send limit",  "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => b.LimitSendsTo("Memory", o =>
        {
            o.RateLimit        = new RateLimitOptions { PermitsPerPeriod = 10_000_000 };
            o.ConcurrencyLimit = 64;
        })),

    // ── Consumer resilience ──────────────────────────────────────────────────────────────────────────────
    await RunAsync("Consumer – timeout+breaker", "Memory", MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        consumerOptions: o =>
        {
            o.Timeout        = TimeSpan.FromSeconds(30);
            o.CircuitBreaker = new CircuitBreakerOptions();
        }),
    await RunAsync("Consumer – rate+concurrency", "Memory", MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        consumerOptions: o =>
        {
            o.RateLimit        = new RateLimitOptions { PermitsPerPeriod = 10_000_000 };
            o.ConcurrencyLimit = 64;
        }),

    // ── Topics ───────────────────────────────────────────────────────────────────────────────────────────
    await RunAsync("PubSub – 3 subs",     "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, usePubSub: true,
        signalsPerMessage: 3,
        configureBuilder: b =>
        {
            b.AddTopic<BenchmarkMessage>("bench.pubsub.3")
                .SubscribeWith<BenchmarkSubscriberA>()
                .SubscribeWith<BenchmarkSubscriberB>()
                .SubscribeWith<BenchmarkSubscriberC>()
                .Build();
        }),

    await RunAsync("PubSub – batch/100",  "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, usePubSub: true,
        postBatchSize: 100, signalsPerMessage: 3,
        configureBuilder: b =>
        {
            b.AddTopic<BenchmarkMessage>("bench.pubsub.batch")
                .SubscribeWith<BenchmarkSubscriberA>()
                .SubscribeWith<BenchmarkSubscriberB>()
                .SubscribeWith<BenchmarkSubscriberC>()
                .Build();
        }),

    // Topic fans out to PubSubDest endpoint; consumer on that endpoint signals.
    // WhenNotFrom prevents re-matching when the copy arrives at the destination endpoint.
    await RunAsync("PubSub – endpoint",   "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup, usePubSub: true,
        configureBuilder: b =>
        {
            b.AddTopic<BenchmarkMessage>("bench.pubsub.ep")
                .When(new NotFromRouteCondition("PubSubDest"))
                .SubscribeTo("PubSubDest")
                .Build();
        }),

    // ── Reliability ──────────────────────────────────────────────────────────────────────────────────────
    await RunAsync("Idempotent – memory", "Memory",  MemoryCount, runs: InProcessRuns, warmup: InProcessWarmup,
        configureBuilder: b => b.AddIdempotentReceiver()),
    await RunAsync("Idempotent – SQLite", "Memory",  SqlCount,
        configureBuilder: b => b.AddSqliteIdempotency(new SqliteIdempotencySettings { ConnectionString = "Data Source=:memory:", CleanupInterval = TimeSpan.Zero })),
    // Every consumer call throws, and the broker dead-letters the message: what a run of poison messages costs.
    await RunAsync("Consumer fails → DLQ", "Memory", SlowPathCount, runs: InProcessRuns, warmup: SlowPathCount, consumerFails: true,
        configureBuilder: b => AddSink(b, "Dlq", signal: true).WithDeadLetterEndpoint("Dlq")),
    // Due in a second, so Msg/sec mostly shows that wait; Alloc/msg is the cost of holding a message in the broker.
    await RunAsync("Deferred – in broker", "Plain", 20_000, deferBy: TimeSpan.FromSeconds(1),
        configureBuilder: b =>
        {
            b.Services.AddKeyedSingleton<IEndPoint>("Plain", (_, _) => new NonDeferringEndPoint("Plain"));
            b.RegisterEndpoint("Plain");
        }),
    // Each message is written in its own committed transaction, then sent by the outbox dispatcher to the consumer.
    await RunOutboxAsync("Outbox – SQLite", SqlCount, b => b.AddSqliteOutbox(
            new SqliteOutboxSettings { ConnectionString = SqliteOutboxConnStr, TableName = OutboxTable }, o => o.PollInterval = OutboxPollInterval),
        () => new SqliteConnection(SqliteOutboxConnStr), before: () => DeleteSqliteFile(SqliteOutboxConnStr)),
    // The consumer records each message as handled in its own transaction, beside the broker's own claim and record.
    await RunAsync("Inbox – SQLite",      "Memory",  SqlCount,
        configureBuilder: b =>
        {
            DeleteSqliteFile(SqliteInboxConnStr);
            b.AddSqliteIdempotency(new SqliteIdempotencySettings { ConnectionString = SqliteInboxConnStr, CleanupInterval = TimeSpan.Zero });
        },
        consumerWork: InboxWork(() => new SqliteConnection(SqliteInboxConnStr))),

    // ── Large messages ───────────────────────────────────────────────────────────────────────────────────
    await RunAsync("Split+Compress – direct", "Memory", SplitCount,
        messageFactory: i => new BenchmarkMessage(i, splitPayload),
        splitThresholdBytes: SplitThresholdBytes, compress: true),

    await RunAsync("Split – no compress",     "Memory", SplitCount,
        messageFactory: i => new BenchmarkMessage(i, splitPayload),
        splitThresholdBytes: SplitThresholdBytes, compress: false),

    await RunAsync("Split+Compress – random", "Memory", SplitCount,
        messageFactory: i => new BenchmarkMessage(i, randomPayload),
        splitThresholdBytes: SplitThresholdBytes, compress: true),

    await RunAsync("Split+Compress – brotli", "Memory", SplitCount,
        messageFactory: i => new BenchmarkMessage(i, splitPayload),
        splitThresholdBytes: SplitThresholdBytes, compress: true,
        configureBuilder: b => b.Services.AddSingleton<ICompressor, BrotliCompressor>()),

    await RunAsync("Split+brotli – random",   "Memory", SplitCount,
        messageFactory: i => new BenchmarkMessage(i, randomPayload),
        splitThresholdBytes: SplitThresholdBytes, compress: true,
        configureBuilder: b => b.Services.AddSingleton<ICompressor, BrotliCompressor>()),

    // ── Transports that need no service ──────────────────────────────────────────────────────────────────
    await RunAsync("File   – direct",     "FileLoop", FileCount, fileDir: "bench-in"),

    // No network and no server: what the HTTP endpoint and HttpClient add per request.
    await RunAsync("HTTP – no network",   "HttpBench", SlowPathCount, runs: InProcessRuns, warmup: SlowPathCount,
        configureBuilder: b => b.AddHttpEndPoint("HttpBench", new HttpSettings { Url = "http://localhost/bench", MaxRetryAttempts = 0 },
            client => client.ConfigurePrimaryHttpMessageHandler(sp => new CountingHandler(sp.GetRequiredService<CompletionTracker>())))),
};

var sqliteSettings = new SqliteSettings
{
    ConnectionString = "Data Source=:memory:",
    TableName        = "BenchMessages",
    BatchSize        = 100,
    PollInterval     = TimeSpan.Zero
};
results.Add(await RunAsync("SQLite – direct", "SqlBench", SqlCount,
    configureBuilder: b => b.AddSqliteEndPoint("SqlBench", sqliteSettings)));
results.Add(await RunAsync("SQLite – batch/100", "SqlBench", SqlCount, postBatchSize: 100,
    configureBuilder: b => b.AddSqliteEndPoint("SqlBench", sqliteSettings)));
results.Add(await RunAsync("SQLite – drain backlog", "SqlBench", SqlCount * BacklogFactor, drainBacklog: true,
    configureBuilder: b => b.AddSqliteEndPoint("SqlBench", sqliteSettings)));
// A time in the past: every message goes through the deferred table and is moved to the queue at once.
results.Add(await RunAsync("SQLite – deferred", "SqlBench", SqlCount, deferBy: TimeSpan.FromMinutes(-1),
    configureBuilder: b => b.AddSqliteEndPoint("SqlBench", sqliteSettings)));
// From a backlog: posting one by one would feed the queue more slowly than eight handlers drain it.
results.Add(await RunAsync("SQLite – 5 ms consumer", "SqlBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
    configureBuilder: b => b.AddSqliteEndPoint("SqlBench", sqliteSettings)));
results.Add(await RunAsync("SQLite – 5 ms consumer ×8", "SqlBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
    configureBuilder: b => b.AddSqliteEndPoint("SqlBench", new SqliteSettings
    {
        ConnectionString   = sqliteSettings.ConnectionString,
        TableName          = sqliteSettings.TableName,
        BatchSize          = sqliteSettings.BatchSize,
        PollInterval       = sqliteSettings.PollInterval,
        MaxConcurrentCalls = 8
    })));

if (await IsPostgresAvailableAsync())
{
    await CleanPgTableAsync();
    var pgSettings = new PostgresSettings
    {
        ConnectionString = PgConnStr,
        TableName        = "nymbroker_bench",
        BatchSize        = 50,
        AutoCreateTable  = true,
        PollInterval     = TimeSpan.Zero
    };
    results.Add(await RunAsync("Postgres – direct", "PgBench", PgCount,
        configureBuilder: b => b.AddPostgresEndPoint("PgBench", pgSettings)));
    await CleanPgTableAsync();
    results.Add(await RunAsync("Postgres – batch/100", "PgBench", PgCount, postBatchSize: 100,
        configureBuilder: b => b.AddPostgresEndPoint("PgBench", pgSettings)));
    await CleanPgTableAsync();
    results.Add(await RunAsync("Postgres – drain backlog", "PgBench", PgCount * BacklogFactor, drainBacklog: true,
        configureBuilder: b => b.AddPostgresEndPoint("PgBench", pgSettings)));
    await CleanPgTableAsync();
    results.Add(await RunAsync("Postgres – deferred", "PgBench", PgCount, deferBy: TimeSpan.FromMinutes(-1),
        configureBuilder: b => b.AddPostgresEndPoint("PgBench", pgSettings)));
    await CleanPgTableAsync();
    results.Add(await RunAsync("Postgres – 5 ms consumer", "PgBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
        configureBuilder: b => b.AddPostgresEndPoint("PgBench", pgSettings)));
    await CleanPgTableAsync();
    results.Add(await RunAsync("Postgres – 5 ms consumer ×8", "PgBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
        configureBuilder: b => b.AddPostgresEndPoint("PgBench", new PostgresSettings
        {
            ConnectionString   = pgSettings.ConnectionString,
            TableName          = pgSettings.TableName,
            BatchSize          = pgSettings.BatchSize,
            AutoCreateTable    = pgSettings.AutoCreateTable,
            PollInterval       = pgSettings.PollInterval,
            MaxConcurrentCalls = 8
        })));
    await CleanPgTableAsync();
    results.Add(await RunAsync("Idempotent – Postgres", "Memory", PgCount,
        configureBuilder: b => b.AddPostgresIdempotency(new PostgresIdempotencySettings
        {
            ConnectionString = PgConnStr,
            TableName        = IdempotencyTable,
            CleanupInterval  = TimeSpan.Zero
        })));
    await CleanPgTableAsync();
    results.Add(await RunOutboxAsync("Outbox – Postgres", PgCount, b => b.AddPostgresOutbox(
            new PostgresOutboxSettings { ConnectionString = PgConnStr, TableName = OutboxTable }, o => o.PollInterval = OutboxPollInterval),
        () => new NpgsqlConnection(PgConnStr)));
    await CleanPgTableAsync();
}
else
{
    Console.WriteLine("  Postgres – direct        ... skipped (Postgres not available)");
}

if (await IsSqlServerAvailableAsync())
{
    await CleanSqlServerTableAsync();
    var mssqlSettings = new SqlServerSettings
    {
        ConnectionString = MssqlConnStr,
        TableName        = MssqlTable,
        BatchSize        = 50,
        AutoCreateTable  = true,
        PollInterval     = TimeSpan.Zero
    };
    results.Add(await RunAsync("SqlServer – direct", "MssqlBench", MssqlCount,
        configureBuilder: b => b.AddSqlServerEndPoint("MssqlBench", mssqlSettings)));
    await CleanSqlServerTableAsync();
    results.Add(await RunAsync("SqlServer – batch/100", "MssqlBench", MssqlCount, postBatchSize: 100,
        configureBuilder: b => b.AddSqlServerEndPoint("MssqlBench", mssqlSettings)));
    await CleanSqlServerTableAsync();
    results.Add(await RunAsync("SqlServer – drain backlog", "MssqlBench", MssqlCount * BacklogFactor, drainBacklog: true,
        configureBuilder: b => b.AddSqlServerEndPoint("MssqlBench", mssqlSettings)));
    await CleanSqlServerTableAsync();
    results.Add(await RunAsync("SqlServer – deferred", "MssqlBench", MssqlCount, deferBy: TimeSpan.FromMinutes(-1),
        configureBuilder: b => b.AddSqlServerEndPoint("MssqlBench", mssqlSettings)));
    await CleanSqlServerTableAsync();
    results.Add(await RunAsync("SqlServer – 5 ms consumer", "MssqlBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
        configureBuilder: b => b.AddSqlServerEndPoint("MssqlBench", mssqlSettings)));
    await CleanSqlServerTableAsync();
    results.Add(await RunAsync("SqlServer – 5 ms consumer ×8", "MssqlBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
        configureBuilder: b => b.AddSqlServerEndPoint("MssqlBench", new SqlServerSettings
        {
            ConnectionString   = mssqlSettings.ConnectionString,
            TableName          = mssqlSettings.TableName,
            BatchSize          = mssqlSettings.BatchSize,
            AutoCreateTable    = mssqlSettings.AutoCreateTable,
            PollInterval       = mssqlSettings.PollInterval,
            MaxConcurrentCalls = 8
        })));
    await CleanSqlServerTableAsync();
    results.Add(await RunAsync("Idempotent – SqlServer", "Memory", MssqlCount,
        configureBuilder: b => b.AddSqlServerIdempotency(new SqlServerIdempotencySettings
        {
            ConnectionString = MssqlConnStr,
            TableName        = MssqlIdempotencyTable,
            CleanupInterval  = TimeSpan.Zero
        })));
    await CleanSqlServerTableAsync();
    results.Add(await RunOutboxAsync("Outbox – SqlServer", MssqlCount, b => b.AddSqlServerOutbox(
            new SqlServerOutboxSettings { ConnectionString = MssqlConnStr, TableName = MssqlOutboxTable }, o => o.PollInterval = OutboxPollInterval),
        () => new SqlConnection(MssqlConnStr)));
    await CleanSqlServerTableAsync();
}
else
{
    Console.WriteLine("  SqlServer – direct       ... skipped (SQL Server not available)");
}

if (await IsMySqlAvailableAsync())
{
    await CleanMySqlTableAsync();
    var mySqlSettings = new MySqlSettings
    {
        ConnectionString = MySqlConnStr,
        TableName        = MySqlTable,
        BatchSize        = 50,
        AutoCreateTable  = true,
        PollInterval     = TimeSpan.Zero
    };
    results.Add(await RunAsync("MySQL – direct", "MySqlBench", MySqlCount,
        configureBuilder: b => b.AddMySqlEndPoint("MySqlBench", mySqlSettings)));
    await CleanMySqlTableAsync();
    results.Add(await RunAsync("MySQL – batch/100", "MySqlBench", MySqlCount, postBatchSize: 100,
        configureBuilder: b => b.AddMySqlEndPoint("MySqlBench", mySqlSettings)));
    await CleanMySqlTableAsync();
    results.Add(await RunAsync("MySQL – drain backlog", "MySqlBench", MySqlCount * BacklogFactor, drainBacklog: true,
        configureBuilder: b => b.AddMySqlEndPoint("MySqlBench", mySqlSettings)));
    await CleanMySqlTableAsync();
    results.Add(await RunAsync("MySQL – deferred", "MySqlBench", MySqlCount, deferBy: TimeSpan.FromMinutes(-1),
        configureBuilder: b => b.AddMySqlEndPoint("MySqlBench", mySqlSettings)));
    await CleanMySqlTableAsync();
    results.Add(await RunAsync("MySQL – 5 ms consumer", "MySqlBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
        configureBuilder: b => b.AddMySqlEndPoint("MySqlBench", mySqlSettings)));
    await CleanMySqlTableAsync();
    results.Add(await RunAsync("MySQL – 5 ms consumer ×8", "MySqlBench", SlowConsumerCount, consumerDelay: SlowConsumerDelay, drainBacklog: true,
        configureBuilder: b => b.AddMySqlEndPoint("MySqlBench", new MySqlSettings
        {
            ConnectionString   = mySqlSettings.ConnectionString,
            TableName          = mySqlSettings.TableName,
            BatchSize          = mySqlSettings.BatchSize,
            AutoCreateTable    = mySqlSettings.AutoCreateTable,
            PollInterval       = mySqlSettings.PollInterval,
            MaxConcurrentCalls = 8
        })));
    await CleanMySqlTableAsync();
    results.Add(await RunAsync("Idempotent – MySQL", "Memory", MySqlCount / 2,   // about 30 ms a message on Docker: 1 000 would pass the 30 s limit
        configureBuilder: b => b.AddMySqlIdempotency(new MySqlIdempotencySettings
        {
            ConnectionString = MySqlConnStr,
            TableName        = IdempotencyTable,
            CleanupInterval  = TimeSpan.Zero
        })));
    await CleanMySqlTableAsync();
    results.Add(await RunOutboxAsync("Outbox – MySQL", MySqlCount, b => b.AddMySqlOutbox(
            new MySqlOutboxSettings { ConnectionString = MySqlConnStr, TableName = OutboxTable }, o => o.PollInterval = OutboxPollInterval),
        () => new MySqlConnection(MySqlConnStr)));
    await CleanMySqlTableAsync();
}
else
{
    Console.WriteLine("  MySQL – direct           ... skipped (MySQL not available)");
}

if (await IsServiceBusAvailableAsync())
{
    await DrainServiceBusQueueAsync();
    var sbSettings = new AzureServiceBusSettings
    {
        ConnectionString = SbConnStr,
        QueueName        = SbQueue,
        PrefetchCount    = 100
    };
    results.Add(await RunAsync("ServiceBus – direct", "SbBench", SbCount,
        configureBuilder: b => b.AddAzureServiceBusEndPoint("SbBench", sbSettings)));
}
else
{
    Console.WriteLine("  ServiceBus – direct      ... skipped (Service Bus emulator or queue not available)");
}

if (await IsRabbitMqAvailableAsync())
{
    var rabbitSettings = new RabbitMqSettings { HostName = "localhost", ReadQueueName = RabbitQueue, WriteQueueName = RabbitQueue };
    await PurgeRabbitQueueAsync();
    results.Add(await RunAsync("RabbitMQ – direct", "RabbitBench", RabbitCount,
        configureBuilder: b => b.AddRabbitMqEndPoint("RabbitBench", rabbitSettings)));
    await PurgeRabbitQueueAsync();
    results.Add(await RunAsync("RabbitMQ – batch/100", "RabbitBench", RabbitCount, postBatchSize: 100,
        configureBuilder: b => b.AddRabbitMqEndPoint("RabbitBench", new RabbitMqSettings
        {
            HostName       = rabbitSettings.HostName,
            ReadQueueName  = RabbitQueue,
            WriteQueueName = RabbitQueue,
            BatchAckSize   = 100
        })));
    await PurgeRabbitQueueAsync();
    results.Add(await RunAsync("RabbitMQ – not durable", "RabbitBench", RabbitCount,
        configureBuilder: b => b.AddRabbitMqEndPoint("RabbitBench", new RabbitMqSettings
        {
            HostName       = rabbitSettings.HostName,
            ReadQueueName  = RabbitQueue,
            WriteQueueName = RabbitQueue,
            DurablePublish = false
        })));
    await PurgeRabbitQueueAsync();
    results.Add(await RunAsync("RabbitMQ – drain backlog", "RabbitBench", RabbitCount * BacklogFactor, drainBacklog: true,
        configureBuilder: b => b.AddRabbitMqEndPoint("RabbitBench", rabbitSettings)));
    await PurgeRabbitQueueAsync();
}
else
{
    Console.WriteLine("  RabbitMQ – direct        ... skipped (RabbitMQ not available)");
}

if (await TryCreateSqsQueueAsync() is { } sqsQueueUrl)
{
    var sqsSettings = new AwsSqsSettings
    {
        QueueUrl        = sqsQueueUrl,
        ServiceUrl      = SqsServiceUrl,
        Credentials     = new BasicAWSCredentials("local", "local"),
        WaitTimeSeconds = 1
    };
    await PurgeSqsQueueAsync(sqsQueueUrl);
    results.Add(await RunAsync("SQS – direct", "SqsBench", SqsCount,
        configureBuilder: b => b.AddAwsSqsEndPoint("SqsBench", sqsSettings)));
    await PurgeSqsQueueAsync(sqsQueueUrl);
    results.Add(await RunAsync("SQS – batch/100", "SqsBench", SqsCount, postBatchSize: 100,
        configureBuilder: b => b.AddAwsSqsEndPoint("SqsBench", sqsSettings)));
    await PurgeSqsQueueAsync(sqsQueueUrl);
    results.Add(await RunAsync("SQS – drain backlog", "SqsBench", SqsCount * BacklogFactor, drainBacklog: true,
        configureBuilder: b => b.AddAwsSqsEndPoint("SqsBench", sqsSettings)));
}
else
{
    Console.WriteLine("  SQS – direct             ... skipped (ElasticMQ not available)");
}

PrintTable(results.OfType<BenchmarkResult>().ToList());

// ─── sqs helpers ─────────────────────────────────────────────────────────────

AmazonSQSClient CreateSqsClient()
    => new(new BasicAWSCredentials("local", "local"), new AmazonSQSConfig { ServiceURL = SqsServiceUrl, AuthenticationRegion = "us-east-1", MaxErrorRetry = 0 });

async Task<string?> TryCreateSqsQueueAsync()
{
    try
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        using var client = CreateSqsClient();
        return (await client.CreateQueueAsync(SqsQueue, cts.Token)).QueueUrl;   // returns the existing queue's URL
    }
    catch { return null; }
}

async Task PurgeSqsQueueAsync(string queueUrl)
{
    using var client = CreateSqsClient();
    await client.PurgeQueueAsync(queueUrl);
}

// ─── postgres helpers ────────────────────────────────────────────────────────

async Task<bool> IsPostgresAvailableAsync()
{
    try
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        await using var ds   = NpgsqlDataSource.Create(PgConnStr);
        await using var conn = await ds.OpenConnectionAsync(cts.Token);
        return true;
    }
    catch { return false; }
}

async Task CleanPgTableAsync()
{
    await using var ds   = NpgsqlDataSource.Create(PgConnStr);
    await using var conn = await ds.OpenConnectionAsync();
    await using var cmd  = conn.CreateCommand();
    cmd.CommandText = $"DROP TABLE IF EXISTS nymbroker_bench, nymbroker_bench_deferred, {IdempotencyTable}, {OutboxTable}";
    await cmd.ExecuteNonQueryAsync();
}

// ─── mysql helpers ───────────────────────────────────────────────────────────

async Task<bool> IsMySqlAvailableAsync()
{
    try
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        await using var conn = new MySqlConnection(MySqlConnStr);
        await conn.OpenAsync(cts.Token);
        return true;
    }
    catch { return false; }
}

async Task CleanMySqlTableAsync()
{
    await using var conn = new MySqlConnection(MySqlConnStr);
    await conn.OpenAsync();
    await using var cmd = new MySqlCommand($"DROP TABLE IF EXISTS {MySqlTable}, {MySqlTable}_deferred, {IdempotencyTable}, {OutboxTable}", conn);
    await cmd.ExecuteNonQueryAsync();
}

// ─── sql server helpers ──────────────────────────────────────────────────────

async Task<bool> IsSqlServerAvailableAsync()
{
    try
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        await using var conn = new SqlConnection(MssqlConnStr);
        await conn.OpenAsync(cts.Token);
        return true;
    }
    catch { return false; }
}

async Task CleanSqlServerTableAsync()
{
    await using var conn = new SqlConnection(MssqlConnStr);
    await conn.OpenAsync();
    await using var cmd = conn.CreateCommand();
    cmd.CommandText = $"DROP TABLE IF EXISTS {MssqlTable}, {MssqlTable}_deferred, {MssqlIdempotencyTable}, {MssqlOutboxTable}";
    await cmd.ExecuteNonQueryAsync();
}

// ─── service bus helpers ─────────────────────────────────────────────────────

async Task<bool> IsServiceBusAvailableAsync()
{
    try
    {
        // Peeking proves both the emulator and the bench queue (scripts/servicebus/Config.json) exist.
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var client = new ServiceBusClient(SbConnStr);
        await using var receiver = client.CreateReceiver(SbQueue);
        await receiver.PeekMessageAsync(cancellationToken: cts.Token);
        return true;
    }
    catch { return false; }
}

async Task DrainServiceBusQueueAsync()
{
    await using var client = new ServiceBusClient(SbConnStr);
    foreach (var subQueue in new[] { SubQueue.None, SubQueue.DeadLetter })
    {
        await using var receiver = client.CreateReceiver(SbQueue, new ServiceBusReceiverOptions { SubQueue = subQueue });
        IReadOnlyList<ServiceBusReceivedMessage> batch;
        while ((batch = await receiver.ReceiveMessagesAsync(200, TimeSpan.FromMilliseconds(500))).Count > 0)
            foreach (var m in batch) await receiver.CompleteMessageAsync(m);
    }
}

// ─── rabbitmq helpers ───────────────────────────────────────────────────────

async Task<bool> IsRabbitMqAvailableAsync()
{
    try
    {
        using var cts  = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        using var http = new HttpClient();
        http.DefaultRequestHeaders.Authorization =
            new AuthenticationHeaderValue("Basic",
                Convert.ToBase64String("guest:guest"u8.ToArray()));
        var resp = await http.GetAsync($"{RabbitMgmt}/api/overview", cts.Token);
        return resp.IsSuccessStatusCode;
    }
    catch { return false; }
}

async Task PurgeRabbitQueueAsync()
{
    try
    {
        using var http = new HttpClient();
        http.DefaultRequestHeaders.Authorization =
            new AuthenticationHeaderValue("Basic",
                Convert.ToBase64String("guest:guest"u8.ToArray()));
        await http.DeleteAsync($"{RabbitMgmt}/api/queues/%2F/{RabbitQueue}/contents");
    }
    catch { }
}

// ─── scenario runner ────────────────────────────────────────────────────────

NymBrokerBuilder AddSink(NymBrokerBuilder builder, string name, bool signal)
{
    builder.Services.AddKeyedSingleton<IEndPoint>(name, (sp, _) => new SinkEndPoint(sp.GetRequiredService<CompletionTracker>(), signal));
    builder.RegisterEndpoint(name);
    return builder;
}

async Task<BenchmarkResult?> RunAsync(
    string name,
    string endpoint,
    int count,
    Action<NymBrokerBuilder>? configureBuilder = null,
    bool usePubSub = false,
    int signalsPerMessage = 1,
    string? fileDir = null,
    Func<int, BenchmarkMessage>? messageFactory = null,
    int? splitThresholdBytes = null,
    bool compress = true,
    int? postBatchSize = null,
    int runs = 1,
    int warmup = 0,
    int producers = 1,
    bool bareInput = false,
    bool consumerFails = false,
    TimeSpan? deferBy = null,
    bool drainBacklog = false,
    TimeSpan? consumerDelay = null,
    bool dashboard = false,
    Action<ConsumerOptions>? consumerOptions = null,
    bool tracing = false,
    Func<IServiceProvider, BenchmarkMessage, Task>? post = null,
    Func<IServiceProvider, Func<IMessageContext, CancellationToken, Task>>? consumerWork = null)
{
    var isWarmup = name.StartsWith('_');
    if (!isWarmup && Filter != null && !name.Contains(Filter, StringComparison.OrdinalIgnoreCase))
        return null;
    if (!isWarmup) Console.Write($"  {name,-24} ... ");

    if (fileDir != null)
        CleanDir(fileDir);

    var services = new ServiceCollection();
    services.AddLogging(b => b.SetMinimumLevel(LogLevel.Error));
    services.AddSingleton<CompletionTracker>();

    var builder = services.AddNymBroker().LoadConfiguration(Settings);
    if (consumerOptions != null) builder.AddConsumer<BenchmarkConsumer>(consumerOptions);
    else builder.AddConsumer<BenchmarkConsumer>();

    configureBuilder?.Invoke(builder);
    builder.Build();
    if (dashboard) services.AddNymBrokerDashboard();

    using var activityListener = tracing ? StartTracing() : null;
    await using var provider = services.BuildServiceProvider();
    var broker  = provider.GetRequiredService<INymBroker>();
    var tracker = provider.GetRequiredService<CompletionTracker>();
    tracker.ConsumerFails = consumerFails;
    tracker.ConsumerDelay = consumerDelay ?? TimeSpan.Zero;
    tracker.ConsumerWork  = consumerWork?.Invoke(provider);

    // A drain scenario starts the broker itself, once the backlog is there.
    if (!drainBacklog)
        await broker.StartAsync();

    // The other hosted services (the dashboard's metric collector, the outbox dispatcher) are started here, after the
    // broker as the host would, since the scenario starts the broker itself instead of through its hosted service.
    var hostedServices = provider.GetServices<IHostedService>().Where(s => s.GetType().Name != "NymBrokerHostedService").ToList();
    foreach (var service in hostedServices) await service.StartAsync(CancellationToken.None);

    // Warm up this scenario's own code path (filter, routing, topics…) and give tiered JIT time to install the
    // optimized code, so the measured runs don't include compilation. A scenario without its own warm-up still sends
    // one message (one batch for a batch scenario) first: its broker and connections are new, and the first send opens
    // connections and loads the transport's types. "Postgres – batch/100" posts only ten batches, and that first one
    // took about 500 ms of its 640 ms. A drain scenario starts the broker inside the measurement, so it gets none.
    var warmupMessages = warmup > 0 ? warmup : drainBacklog ? 0 : postBatchSize ?? 1;
    if (warmupMessages > 0)
    {
        await MeasureAsync(warmupMessages, collectLatency: false);
        await Task.Delay(500);
    }

    var measuredRuns = new List<BenchmarkResult>(runs);
    for (var run = 0; run < runs; run++)
        measuredRuns.Add(await MeasureAsync(count, collectLatency: Latency && !isWarmup));
    var result = measuredRuns.OrderBy(r => r.ElapsedMs).ElementAt(runs / 2);   // median run

    foreach (var service in hostedServices) await service.StopAsync(CancellationToken.None);
    await broker.StopAsync();

    if (fileDir != null)
        CleanDir(fileDir);

    if (!isWarmup) Console.WriteLine("done");

    return result;

    async Task<BenchmarkResult> MeasureAsync(int messages, bool collectLatency)
    {
        if (drainBacklog)
            await PostAllAsync(messages, batchSize: 100);

        // Clean GC baseline before measuring.
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);

        var gen0Before  = GC.CollectionCount(0);
        var gen1Before  = GC.CollectionCount(1);
        var gen2Before  = GC.CollectionCount(2);
        var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

        using var recorder = collectLatency ? new LatencyRecorder() : null;
        var completion = tracker.Prepare(messages * signalsPerMessage);
        var sw         = Stopwatch.StartNew();

        if (drainBacklog)
            await broker.StartAsync();
        else if (producers > 1)
            await Task.WhenAll(Enumerable.Range(0, producers).Select(_ => Task.Run(() => PostAllAsync(messages / producers, postBatchSize))));
        else
            await PostAllAsync(messages, postBatchSize);

        try { await completion.WaitAsync(TimeSpan.FromSeconds(30)); }
        catch (TimeoutException)
        {
            Console.WriteLine($"\n  [TIMEOUT] processed {tracker.Processed}/{messages * signalsPerMessage}");
        }
        sw.Stop();

        var gen0      = GC.CollectionCount(0) - gen0Before;
        var gen1      = GC.CollectionCount(1) - gen1Before;
        var gen2      = GC.CollectionCount(2) - gen2Before;
        var allocated = (long)(GC.GetTotalAllocatedBytes(precise: true) - allocBefore);
        return new BenchmarkResult(name, messages, sw.ElapsedMilliseconds, gen0, gen1, gen2, allocated, recorder?.Stop());
    }

    async Task PostAllAsync(int messages, int? batchSize)
    {
        var payload = new string('X', 32);
        var pending = new List<BenchmarkMessage>(batchSize ?? 0);
        for (var i = 0; i < messages; i++)
        {
            var msg = messageFactory != null ? messageFactory(i) : new BenchmarkMessage(i, payload);
            if (post != null)
                await post(provider, msg);
            else if (bareInput)
                await broker.PostRawAsync(endpoint, Encoding.UTF8.GetBytes($$"""{"seq":{{i}},"data":"{{payload}}"}""").AsMemory());
            else if (deferBy is { } delay)
                await broker.PostDeferredAsync(endpoint, msg, DateTimeOffset.UtcNow + delay);
            else if (batchSize.HasValue)
            {
                pending.Add(msg);
                if (pending.Count == batchSize.Value)
                {
                    await SendBatchAsync(pending);
                    pending.Clear();
                }
            }
            else if (usePubSub)
                await broker.PublishAsync(msg);
            else
                await broker.PostAsync(endpoint, msg, splitThresholdBytes: splitThresholdBytes, compress: compress);
        }
        if (pending.Count > 0)
            await SendBatchAsync(pending);
    }

    Task SendBatchAsync(List<BenchmarkMessage> batch) => usePubSub
        ? broker.PublishBatchAsync(batch)
        : broker.PostBatchAsync(endpoint, batch, splitThresholdBytes: splitThresholdBytes, compress: compress);
}

// A scenario that writes each message through the outbox in its own committed transaction; the dispatcher sends it to
// the Memory endpoint, whose consumer signals. Measures the whole way: insert, commit, claim, send, delete, consume.
Task<BenchmarkResult?> RunOutboxAsync(string name, int count, Action<NymBrokerBuilder> addOutbox, Func<DbConnection> connect, Action? before = null)
    => RunAsync(name, "Memory", count,
        configureBuilder: b => { before?.Invoke(); addOutbox(b); },
        post: async (sp, msg) =>
        {
            var outbox = sp.GetRequiredService<IOutbox>();
            await using var connection = connect();
            await connection.OpenAsync();
            await using var transaction = await connection.BeginTransactionAsync();
            await outbox.PostAsync("Memory", msg, transaction);
            await transaction.CommitAsync();
        });

// Consumer work that records the message as handled through the inbox, in a transaction of its own.
Func<IServiceProvider, Func<IMessageContext, CancellationToken, Task>> InboxWork(Func<DbConnection> connect) => sp =>
{
    var inbox = sp.GetRequiredService<IInbox>();
    return async (context, ct) =>
    {
        await using var connection = connect();
        await connection.OpenAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await inbox.MarkHandledAsync(context, transaction, ct);
        await transaction.CommitAsync(ct);
    };
};

// Records every NymBroker activity, as a tracing exporter would.
ActivityListener StartTracing()
{
    var listener = new ActivityListener
    {
        ShouldListenTo = source => source.Name == NymBrokerActivitySource.InstrumentationName,
        Sample         = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
    };
    ActivitySource.AddActivityListener(listener);
    return listener;
}

void DeleteSqliteFile(string connectionString)
{
    SqliteConnection.ClearAllPools();
    var path = new SqliteConnectionStringBuilder(connectionString).DataSource;
    foreach (var file in new[] { path, path + "-wal", path + "-shm", path + "-journal" })
        if (File.Exists(file)) File.Delete(file);
}

// ─── output ─────────────────────────────────────────────────────────────────

void PrintTable(List<BenchmarkResult> rows)
{
    const string fmt = "{0,-27} {1,11} {2,11} {3,6} {4,6} {5,6} {6,13}";
    Console.WriteLine();
    Console.WriteLine(string.Format(fmt,
        "Scenario", "Msg/sec", "Elapsed", "Gen0", "Gen1", "Gen2", "Alloc/msg"));
    Console.WriteLine(new string('─', 86));
    foreach (var r in rows)
    {
        var msgsPerSec  = r.ElapsedMs > 0 ? (long)(r.MessageCount * 1000.0 / r.ElapsedMs) : 0;
        var allocPerMsg = r.MessageCount > 0 ? r.AllocatedBytes / r.MessageCount : 0;
        Console.WriteLine(string.Format(fmt,
            r.Name,
            $"{msgsPerSec:N0}",
            $"{r.ElapsedMs:N0} ms",
            r.Gen0, r.Gen1, r.Gen2,
            $"{FormatBytes(allocPerMsg)}/msg"));
    }
    Console.WriteLine();

    if (!Latency) return;
    const string lfmt = "{0,-27} {1,11} {2,11} {3,11} {4,8} {5,8}";
    Console.WriteLine(string.Format(lfmt, "Scenario", "Proc p50", "Proc p99", "Age p99", "Failed", "Retries"));
    Console.WriteLine(new string('─', 86));
    foreach (var r in rows.Where(r => r.Latency != null))
    {
        var l = r.Latency!;
        Console.WriteLine(string.Format(lfmt, r.Name,
            FormatMs(l.ProcessingP50Ms), FormatMs(l.ProcessingP99Ms), FormatMs(l.AgeP99Ms), l.Failed, l.Retries));
    }
    Console.WriteLine();
}

string FormatMs(double ms) => double.IsNaN(ms) ? "–" : ms < 10 ? $"{ms:F3} ms" : $"{ms:N0} ms";

string FormatBytes(long bytes) => bytes switch
{
    >= 1_048_576 => $"{bytes / 1_048_576.0:F1} MB",
    >= 1_024     => $"{bytes / 1_024.0:F1} KB",
    _            => $"{bytes} B"
};

void CleanDir(string relativePath)
{
    var full = Path.Combine(AppContext.BaseDirectory, relativePath);
    if (!Directory.Exists(full)) return;
    foreach (var f in Directory.GetFiles(full))
        try { File.Delete(f); } catch { /* best-effort on leftover locked files */ }
}
