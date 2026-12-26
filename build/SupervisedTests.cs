using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;
using Bobcat.Ledger;
using Bobcat.Resilience;
using Bobcat.Supervisor;
using Microsoft.Data.SqlClient;
using Nuke.Common;
using Nuke.Common.IO;
using Nuke.Common.Tools.DotNet;
using Serilog;
using static Nuke.Common.Tools.DotNet.DotNetTasks;

// The supervised test runner: every CI test job runs its test project through Bobcat's Supervisor
// (https://github.com/JasperFx/bobcat) instead of invoking the test host once. JasperFx/bobcat#565,
// following Wolverine's rollout (bobcat's design/wolverine-ci-rollout.md) — every lesson there was
// paid for, and each one is applied below where it bites.
//
//   - Worker processes, partitioned by test CLASS. xUnit's isolation contract is per class, so a
//     class's fixtures and static state assume one process; the supervisor never splits one.
//   - A catalog per lane, and the lanes are the SUITE's. The core suites isolate by DatabaseSchemaName
//     inside ONE catalog, which separates classes from each other but not two processes from each
//     other — so each worker is pointed at its own catalog through POLECAT_TESTING_DATABASE
//     (Polecat.TestUtils/ConnectionSource). Anything a test creates at SERVER scope goes through
//     ConnectionSource.Scoped(), which carries the lane's catalog name, so sibling databases do not
//     collide either. Each suite's catalogs carry its own prefix (polecat_docs_w0, polecat_aspnet_w0,
//     polecat_efcore_w0) and a suite drops only its own, so the three suites can run at the same time
//     against one SQL Server — which is what the LocalGate target (build/LocalGate.cs) does.
//   - Retries are opt-in, per test. A failure is reported as a failure unless that test says, in the
//     code, [Trait("Retry", "2")] — and then it gets one more attempt in a FRESH process, because the
//     process is the only reset bracket an xUnit test has. That is Bobcat's DefaultFailurePolicy
//     since 1.0 (bobcat#661), so no policy of our own is registered. A pass on retry is never folded
//     into a clean pass: it is the flaky ledger.
//   - Stalls and the heartbeat are reported, never acted on.
//   - The ledger balances lanes by measured duration. It is a CI artifact, not a committed file:
//     each run downloads the last green main run's, balances on it, folds its own results in and
//     uploads it again (test-template.yml). Bobcat 1.0 keys it by display name (bobcat#730).
//
// The workflow runs `./build.sh CIPolecat --framework net11.0 --storage default` (or net10.0 with edge) and owns
// nothing but the services: SQL Server comes from docker compose (docker-compose.yml for default,
// the standalone docker-compose.edge.yml for edge).
partial class Build
{
    /// <summary>
    ///     Overrides a target's committed worker count (<c>--test-workers 4</c>) AND bypasses the
    ///     <c>ProcessorCount / 2</c> clamp. Measuring past the ceiling is a legitimate thing to ask
    ///     for; the clamp exists for the run nobody configured.
    /// </summary>
    [Parameter("Worker processes for a supervised run; overrides the committed count and the ProcessorCount/2 clamp")]
    readonly int? TestWorkers;

    /// <summary>
    ///     Turns off even opted-in retries (<c>--disable-test-retry</c>). Measure with this first: a
    ///     green run at a new fleet size is a stronger claim without a retry budget.
    /// </summary>
    [Parameter("Disable the opt-in retries entirely")]
    readonly bool DisableTestRetry;

    /// <summary>
    ///     A substring of a test's display name, for running one class or test through the supervisor.
    ///     A filter that matches NOTHING fails the run: an emptied filter after a rename must never
    ///     read as a green job.
    /// </summary>
    [Parameter("Run only tests whose display name contains this text; matching nothing fails")]
    readonly string TestFilter;

    /// <summary>
    ///     Which SQL Server the run is against — the workflow's <c>storage_type</c> matrix axis
    ///     (<c>default</c> = SQL Server 2025 on 11433 from docker-compose.yml, <c>edge</c> = SQL Server
    ///     2022 on 11435 from docker-compose.edge.yml). It picks the server (<c>--connection-string</c>
    ///     or <c>--edge-connection-string</c>, unless POLECAT_TESTING_DATABASE names one), and with it
    ///     whether the tests run with MARS (on for default, off for edge, #1184; see
    ///     <see cref="EdgeConnectionString" />). It also keys the ledger, the run report and the TRX, because
    ///     the two servers cost very differently per test and a balancer fed one's durations would plan
    ///     the other's lanes badly, and because a default and an edge run must not overwrite each other.
    /// </summary>
    [Parameter("The SQL Server the run is against (default | edge); picks the server and keys the ledger, report and TRX")]
    readonly string Storage = "default";

    /// <summary>
    ///     Which slice of the suite this run owns (<c>--test-shard 2 --test-shard-count 3</c>), 1-based.
    ///     CI spreads one storage leg across several runners this way: the suite's ~180 test-minutes on
    ///     one 4-vCPU runner was a ~50 minute job, and no single test was the problem (the long tail of
    ///     5–15s tests was). Unset, the run owns the whole suite.
    /// </summary>
    /// <remarks>
    ///     A test CLASS goes to <c>hash(class) mod count</c>, with a hash that is the same in every
    ///     process (SHA-256 of the name, never <c>string.GetHashCode</c>, which .NET randomizes per
    ///     process). That is deliberate rather than balanced by the ledger's durations: a duration plan
    ///     is only consistent if every shard reads the SAME ledger, the ledger fetch is best-effort, and
    ///     two shards that planned from different ledgers would run a class twice or — silently — not at
    ///     all. A hash needs no input, so every class lands in exactly one shard by construction; the
    ///     price measured on the 2026-11-08 run is an imbalance of about 1.1 at three shards. Classes are
    ///     never split, because xUnit's fixture and static-state contract is per class.
    /// </remarks>
    [Parameter("This run's shard of the suite, 1-based; needs --test-shard-count")]
    readonly int? TestShard;

    [Parameter("How many shards the suite is split into; needs --test-shard")]
    readonly int? TestShardCount;

    bool IsSharded => TestShardCount is > 1;

    /// <summary>
    ///     The storage leg plus the shard, for anything one CI job writes that a sibling job of the same
    ///     run must not overwrite or be confused with: the TRX, the run report, log titles and the job
    ///     summary. NOT the ledger's name: every shard of a leg reads and writes the same ledger file, so
    ///     the next run merges all of them (TestLedger.Merge dedupes by run id).
    /// </summary>
    string Leg => IsSharded ? $"{Storage}.shard{TestShard}of{TestShardCount}" : Storage;

    /// <summary>The shard a test class belongs to, 1-based. Stable across processes and machines.</summary>
    static int shardOf(string testClass, int count)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(testClass));
        return (int)(BitConverter.ToUInt32(hash, 0) % (uint)count) + 1;
    }

    /// <summary>
    ///     The class a discovered test is declared on: MTP's location when the worker reported one, else
    ///     the display name less its arguments and method — xUnit's default display name is
    ///     <c>Namespace.Class.Method(args)</c>.
    /// </summary>
    static string testClassOf(WorkerTest test)
    {
        if (!string.IsNullOrEmpty(test.TestClass)) return test.TestClass;

        var name = test.DisplayName;
        var paren = name.IndexOf('(');
        if (paren >= 0) name = name[..paren];
        var dot = name.LastIndexOf('.');
        return dot > 0 ? name[..dot] : name;
    }

    void validateShard()
    {
        if (TestShard is null && TestShardCount is null) return;
        if (TestShard is not { } shard || TestShardCount is not { } count)
            throw new ArgumentException("--test-shard and --test-shard-count go together.");
        if (count < 1 || shard < 1 || shard > count)
            throw new ArgumentException($"--test-shard {shard} is outside 1..{count}.");
    }

    /// <summary>
    ///     The edge leg's server, and the one place the two legs differ in more than the server: <b>MARS is
    ///     off here</b> (#1184), so CI covers both connection modes. <c>MultipleActiveResultSets=False</c> is
    ///     SqlClient's default and what most applications run, and nothing else in CI ran the suites that way:
    ///     two of them only passed because MARS let a test leave a reader open. MARS is also SqlClient's
    ///     least-exercised transport path on Linux, where #1184's one-off SqlException came from: SQL Server
    ///     reported a syntax error with binary bytes as the token, between two result sets of one batch it
    ///     had already compiled, which that batch's own text cannot produce. The default leg keeps MARS
    ///     on, and a test that is about MARS turns it on for itself.
    /// </summary>
    [Parameter("SQL Server connection string for --storage edge (docker-compose.edge.yml).")]
    readonly string EdgeConnectionString =
        "Server=localhost,11435;User Id=sa;Password=P@55w0rd;Timeout=5;MultipleActiveResultSets=False;Initial Catalog=master;Encrypt=False";

    /// <summary>
    ///     #1184's experiment: on the edge leg, how many parameters one of a store migration's batched catalog
    ///     reads may carry (POLECAT_TESTING_INTROSPECTION_BUDGET, read by Polecat.TestUtils' ConnectionSource).
    ///     Weasel's own budget is 2000, a whole store's tables in one multi-statement request, and every
    ///     occurrence of #1184's error 102 with a token that is not text has come from a request like that.
    ///     The default of 1 reads one schema object per request, so if the rate follows the batch size the
    ///     edge leg stops showing it. 0 leaves Weasel's budget alone. The default leg never sets it.
    /// </summary>
    [Parameter("On --storage edge, the parameter budget for a store migration's batched catalog reads (#1184); 0 keeps Weasel's own")]
    readonly int EdgeIntrospectionBudget = 1;

    /// <summary>
    ///     The caller's promise that the test hosts are already built for this configuration and
    ///     framework (<c>--skip-build</c>), so a shared Release build is reused instead of rebuilt per
    ///     target. A missing host is still reported, with the path it was looked for at.
    /// </summary>
    [Parameter("Reuse the test hosts already built for this configuration and framework; build nothing")]
    readonly bool SkipBuild;

    /// <summary>
    ///     Two attempts, and only for tests that opted in. That is the previous supervised harness's
    ///     REAL ceiling (MaxAttemptsPerTest = 2, wolverine-ci-rollout lesson 8) — the difference is
    ///     that it used to spend it on every failure, and now spends it only where a test says it is
    ///     known to be flaky.
    /// </summary>
    const int MaxAttemptsPerTest = 2;

    const int MaxRetriesPerRun = 25;

    static AbsolutePath LedgerOutput => RootDirectory / "artifacts" / "test-ledger";
    static AbsolutePath ReportOutput => RootDirectory / "artifacts" / "test-reports";
    static AbsolutePath PreviousLedgers => RootDirectory / "previous-ledger";

    // ─── CI targets: one per workflow ──────────────────────────────────

    /// <summary>
    ///     One supervised test project: where it is, its committed worker count, and the prefix of its
    ///     lane catalogs (<c>{LanePrefix}_{Lanes}_w{lane}</c>, <c>polecat_docs_w0</c> by default). The prefix is what lets the three suites run
    ///     at the same time on one SQL Server: each one drops and recreates only its own catalogs.
    /// </summary>
    sealed record SupervisedSuite(string Lanes, string ProjectPath, int Workers)
    {
        public string Name => Path.GetFileNameWithoutExtension(ProjectPath);

        /// <summary>
        ///     The frameworks the project builds for, when it is not the repository's whole
        ///     <c>&lt;TargetFrameworks&gt;</c>. The gate falls back to a project's newest declared
        ///     framework when the selected one isn't among them, so a net11.0-only suite runs on
        ///     net11.0 under every <c>--framework</c>.
        /// </summary>
        public string[]? Frameworks { get; init; }
    }

    // #1063: Polecat.Tests was one project of ~8,700 tests per framework, the critical path of every gate
    // by an order of magnitude, and it couldn't be split across tracks. It is now six projects, each a suite
    // with lane catalogs of its own, so LocalGate runs them side by side.

    /// <summary>Documents, sessions, storage, schema, metadata and patching: about half the tests.</summary>
    static readonly SupervisedSuite DocumentDbTests =
        new("docs", "src/Polecat.DocumentDbTests/Polecat.DocumentDbTests.csproj", Workers: 2);

    /// <summary>LINQ and querying.</summary>
    static readonly SupervisedSuite LinqTests =
        new("linq", "src/Polecat.LinqTests/Polecat.LinqTests.csproj", Workers: 1);

    /// <summary>Events, DCB, projections and subscriptions.</summary>
    static readonly SupervisedSuite EventSourcingTests =
        new("events", "src/Polecat.EventSourcingTests/Polecat.EventSourcingTests.csproj", Workers: 2);

    /// <summary>The async daemon, whose tests are few but long.</summary>
    static readonly SupervisedSuite DaemonTests =
        new("daemon", "src/Polecat.DaemonTests/Polecat.DaemonTests.csproj", Workers: 2);

    /// <summary>Multi-tenancy: separate databases, the master table and tenant partitioning.</summary>
    static readonly SupervisedSuite MultiTenancyTests =
        new("mt", "src/Polecat.MultiTenancyTests/Polecat.MultiTenancyTests.csproj", Workers: 1);

    /// <summary>The JasperFx cross-store compliance suites.</summary>
    static readonly SupervisedSuite ComplianceTests =
        new("compliance", "src/Polecat.ComplianceTests/Polecat.ComplianceTests.csproj", Workers: 1);

    /// <summary>What Polecat.Tests used to be, longest first. <see cref="CIPolecat" /> runs them in turn.</summary>
    static readonly SupervisedSuite[] CoreSuites =
        [DocumentDbTests, EventSourcingTests, DaemonTests, LinqTests, ComplianceTests, MultiTenancyTests];

    /// <summary>Two minutes end to end; one worker is parity, and more would buy nothing.</summary>
    static readonly SupervisedSuite AspNetCoreTests =
        new("aspnet", "src/Polecat.AspNetCore.Testing/Polecat.AspNetCore.Testing.csproj", Workers: 1);

    /// <summary>Two minutes end to end; one worker is parity, and more would buy nothing.</summary>
    static readonly SupervisedSuite EfCoreTests =
        new("efcore", "src/Polecat.EntityFrameworkCore.Tests/Polecat.EntityFrameworkCore.Tests.csproj", Workers: 1);

    /// <summary>
    ///     #808: the Bobcat specifications for union support, about a second. net11.0 only (C# 15
    ///     unions), so <see cref="CISpecs" /> runs it on net11.0 whatever <c>--framework</c> says.
    /// </summary>
    static readonly SupervisedSuite PolecatSpecs =
        new("specs", "src/Polecat.Specs/Polecat.Specs.csproj", Workers: 1) { Frameworks = ["net11.0"] };

    /// <summary>Every supervised suite, longest first.</summary>
    static readonly SupervisedSuite[] Suites = [..CoreSuites, AspNetCoreTests, EfCoreTests, PolecatSpecs];

    /// <summary>
    ///     Every core suite (<see cref="CoreSuites" />), one after another. A red suite doesn't stop the
    ///     ones after it; the target fails at the end, naming every red one.
    /// </summary>
    Target CIPolecat => _ => _
        .Executes(() =>
        {
            var failures = new List<string>();
            foreach (var suite in CoreSuites)
            {
                try
                {
                    RunSupervised(suite);
                }
                catch (InvalidOperationException e)
                {
                    Log.Error("{Message}", e.Message);
                    failures.Add(e.Message);
                }
            }

            if (failures.Count > 0)
            {
                throw new InvalidOperationException(string.Join(Environment.NewLine, failures));
            }
        });

    Target CIAspNetCore => _ => _
        .Executes(() => RunSupervised(AspNetCoreTests));

    Target CIEfCore => _ => _
        .Executes(() => RunSupervised(EfCoreTests));

    /// <summary>The union specifications (<see cref="PolecatSpecs" />), always on net11.0.</summary>
    Target CISpecs => _ => _
        .Executes(() => RunSupervised(PolecatSpecs));

    /// <summary>
    ///     Every supervised suite, one after another — what the three workflows run between them.
    ///     LocalGate runs the same suites at once.
    /// </summary>
    Target CI => _ => _
        .DependsOn(CIPolecat, CIAspNetCore, CIEfCore, CISpecs);

    // ─── The run ───────────────────────────────────────────────────────

    void RunSupervised(SupervisedSuite suite)
    {
        var workers = suite.Workers;

        // A committed count is tuned on a developer machine; the machine running decides what it can
        // carry (wolverine-ci-rollout lesson 3). Several test hosts beside a database can kill a
        // 4-vCPU hosted runner outright — "The runner has received a shutdown signal" is the runner
        // dying, not a test — and SQL Server is memory-hungry. An explicit --test-workers bypasses it.
        var ceiling = Math.Max(1, Environment.ProcessorCount / 2);
        if (TestWorkers is { } asked)
        {
            workers = asked;
        }
        else if (workers > ceiling)
        {
            Log.Information("Clamping {Asked} workers to {Ceiling} for this machine's {Cores} core(s)",
                workers, ceiling, Environment.ProcessorCount);
            workers = ceiling;
        }

        var framework = string.IsNullOrEmpty(Framework) ? "net10.0" : Framework;

        // A suite that builds for fewer frameworks than the repository runs on its newest one, the
        // same fallback LocalGate makes, so a net11.0-only suite still runs under --framework net10.0.
        if (suite.Frameworks is { Length: > 0 } declared && !declared.Contains(framework))
        {
            framework = declared[^1];
        }

        var projectName = suite.Name;

        if (SkipBuild)
        {
            Log.Information("--skip-build: reusing the {Configuration} {Framework} host of {Project}", Configuration, framework, projectName);
        }
        else
        {
            DotNetBuild(s => s
                .SetProjectFile(suite.ProjectPath)
                .SetConfiguration(Configuration)
                .SetFramework(framework));
        }

        var executable = testHostFor(suite.ProjectPath, framework);

        Log.Information("=== {Project} ({Framework}, {Leg}): supervised run, {Workers} worker(s){Retry} ===",
            projectName, framework, Leg, workers, DisableTestRetry ? ", retries OFF" : "");

        ensureLaneDatabases(suite, workers);

        var ledger = loadLedger(ledgerNameFor(suite));
        var supervisor = new Supervisor(workerFactoryFor(suite, executable))
        {
            MaxParallelWorkers = workers,
            Log = message => Log.Information("  {Message}", message)
        };
        configureSupervisor(supervisor, ledger);

        Log.Information("  ledger: {Count} measured duration(s) for {Name}", supervisor.KnownTestDurations?.Count ?? 0, ledgerNameFor(suite));

        var startedAt = DateTime.UtcNow;
        var stopwatch = Stopwatch.StartNew();
        var results = supervisor.Run().GetAwaiter().GetResult();
        stopwatch.Stop();

        // A filter that matched nothing is a renamed class, not a pass.
        if (!string.IsNullOrEmpty(TestFilter) && results.Tests.Count == 0)
        {
            throw new InvalidOperationException(
                $"--test-filter '{TestFilter}' matched no test in {projectName}. Refusing to report an empty run as a pass.");
        }

        var recorded = recordRun(suite, framework, executable, results, startedAt, ledger);

        report(projectName, framework, workers, stopwatch.Elapsed, results, recorded);

        if (results.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"{projectName} ({framework}, {Leg}): {results.Summarize()} — exit code {results.ExitCode}");
        }
    }

    /// <summary>
    ///     Everything a suite's supervisor is told beyond its workers and its log — the same for a CI
    ///     target and for the suite's unit in LocalGate, so a gate run is the CI run, only overlapped.
    /// </summary>
    void configureSupervisor(Supervisor supervisor, TestLedger ledger)
    {
        var known = ledger.KnownDurations();
        supervisor.KnownTestDurations = known.Count > 0 ? known : null;

        validateShard();
        Func<WorkerTest, bool>? byName = string.IsNullOrEmpty(TestFilter)
            ? null
            : test => test.DisplayName.Contains(TestFilter, StringComparison.OrdinalIgnoreCase);

        if (IsSharded)
        {
            var shard = TestShard!.Value;
            var count = TestShardCount!.Value;
            supervisor.TestFilter = test => shardOf(testClassOf(test), count) == shard && (byName is null || byName(test));

            // A shard that keeps nothing is a broken split, not a pass.
            supervisor.FailWhenNoTests = true;
        }
        else
        {
            supervisor.TestFilter = byName;
        }

        // Opt-in retries, with one exception: Bobcat's DefaultFailurePolicy retries a test that says
        // [Trait("Retry", "2")], once, in a fresh process, and SqlServerFramingRetryPolicy, which runs first,
        // retries any test once on exactly #1184's signature (a syntax error whose token is not SQL text). The
        // budget is the build's and covers both, so --disable-test-retry turns both off.
        supervisor.RetryBudget = DisableTestRetry
            ? RetryBudget.None
            : new RetryBudget { MaxAttemptsPerTest = MaxAttemptsPerTest, MaxRetriesPerRun = MaxRetriesPerRun };
        supervisor.AddFailurePolicy(new SqlServerFramingRetryPolicy());

        // A fresh-process retry with every lane still resident is workers + 1 hosts at once; that
        // OOM-killed 16GB runners twice in Wolverine's rollout, both times during a retry.
        supervisor.ReleaseIdleLanes = true;

        // Report-only, all of them: a test in flight past five minutes is named as it happens, a
        // progress line every 30s says where a wedged run stopped, and worker RSS is sampled so the
        // worker count is a measured decision rather than a hope.
        supervisor.StallThreshold = TimeSpan.FromMinutes(5);
        supervisor.StallAction = StallAction.Report;
        supervisor.HeartbeatInterval = TimeSpan.FromSeconds(30);
        supervisor.ResourceSampleInterval = TimeSpan.FromSeconds(15);

        // Tell a local Bobcat monitor about the run (topology, progress, retries, heartbeats), tagged with
        // BOBCAT_RUN_TAG so a plan gate sees the run it waits for. With no monitor listening -- every CI
        // runner -- the probe costs one refused local connection and publishes nothing; BOBCAT_MONITOR=0
        // turns it off.
        supervisor.PublishToMonitor = true;
    }

    /// <summary>
    ///     The suite's MTP host, each worker pointed at its own lane catalog. Discovery and any
    ///     isolated or fresh-process retry report lane 0, so the catalogs provisioned equal the workers
    ///     asked for rather than the processes launched.
    /// </summary>
    MtpWorkerFactory workerFactoryFor(SupervisedSuite suite, string executable) => new(executable)
    {
        EnvironmentFor = context =>
        {
            var environment = new Dictionary<string, string>
            {
                ["POLECAT_TESTING_DATABASE"] = laneConnectionString(suite, context.Lane)
            };

            if (Storage == "edge" && EdgeIntrospectionBudget > 0)
            {
                environment["POLECAT_TESTING_INTROSPECTION_BUDGET"] = EdgeIntrospectionBudget.ToString();
            }

            return environment;
        }
    };

    string ledgerNameFor(SupervisedSuite suite) => $"{suite.Name}.{Storage}.json";

    /// <summary>
    ///     What a finished run leaves behind: the ledger with this run folded in, the TRX the CI
    ///     reporter reads, and the supervisor's JSON report. Written even for a red run — a failing test
    ///     still measured something, and the ledger's flakiness evidence is exactly the runs that did
    ///     not go cleanly.
    /// </summary>
    TestLedger recordRun(SupervisedSuite suite, string framework, string executable, SupervisorResults results,
        DateTime startedAt, TestLedger ledger)
    {
        var runId = Environment.GetEnvironmentVariable("GITHUB_RUN_ID") is { Length: > 0 } ghRun
            ? $"{ghRun}.{Environment.GetEnvironmentVariable("GITHUB_RUN_ATTEMPT") ?? "1"}"
            : Guid.NewGuid().ToString("N");

        var recorded = ledger.Record(SupervisorLedger.From(results, runId, DateTimeOffset.UtcNow));
        recorded.Save(LedgerOutput / ledgerNameFor(suite));

        // The TRX dorny/test-reporter reads, where its **/TestResults/*.trx glob already looks. A
        // supervised run produces none on its own — no single worker knows the whole run — so it is
        // Bobcat's RunReport.WriteTrx (bobcat#699), which replaced build/TrxWriter.cs. The file name
        // carries the storage leg, so a default and an edge run of one build do not overwrite each
        // other; the framework is already in the directory.
        var trxPath = Path.Combine(Path.GetDirectoryName(executable)!, "TestResults", $"test-results.{Leg}.trx");
        RunReport.WriteTrx(results, trxPath, new TrxOptions { StartedAt = startedAt, Storage = executable });
        verifyTrx(trxPath, results.Tests.Count);

        // The supervisor's own JSON report, uploaded beside the ledger: the primary record of the run,
        // where the ledger is a compaction of it.
        Directory.CreateDirectory(ReportOutput);
        File.WriteAllText(ReportOutput / $"{suite.Name}.{framework}.{Leg}.report.json", RunReport.ToJson(results));

        return recorded;
    }

    /// <summary>
    ///     The last green main run's ledger, when the workflow fetched it (test-template.yml). Advisory:
    ///     an absent or unreadable ledger degrades lane balancing to test counts and never fails a run.
    /// </summary>
    /// <remarks>
    ///     Bobcat keeps the newest <see cref="TestLedger.DefaultMaxRunsPerTest" /> runs per test. A
    ///     ledger written by Bobcat 0.60 (version 1, keyed by uid) is re-keyed by display name on load.
    /// </remarks>
    TestLedger loadLedger(string name)
    {
        var ledger = TestLedger.Empty();

        var candidates = Directory.Exists(PreviousLedgers)
            ? Directory.EnumerateFiles(PreviousLedgers, name, SearchOption.AllDirectories)
            : [];

        foreach (var candidate in candidates)
        {
            try
            {
                ledger = ledger.Merge(TestLedger.Load(candidate));
            }
            catch (Exception e)
            {
                Log.Warning("Could not read ledger {File} ({Message}); balancing without it", candidate, e.Message);
            }
        }

        return ledger;
    }

    // ─── Reporting ─────────────────────────────────────────────────────

    void report(string projectName, string framework, int workers, TimeSpan wallClock, SupervisorResults results,
        TestLedger ledger)
    {
        Console.WriteLine(RunReport.ToText(results));

        var memory = RunResources.For(results);
        var peak = memory.IsMeasured && memory.PeakBytes is { } bytes ? RunResources.Humanize(bytes) : "not measured";

        Log.Information("=== {Project} ({Leg}): {Summary} — {Workers} worker(s), wall clock {Wall:mm\\:ss}, peak worker RSS {Peak} ===",
            projectName, Leg, results.Summarize(), workers, wallClock, peak);

        foreach (var flaky in results.PassedOnRetry)
            Log.Warning("  [FLAKY] {Test} — passed on attempt {Attempts}", flaky.DisplayName, flaky.AttemptCount);
        foreach (var fault in results.WorkerFaults)
            Log.Error("  [WORKER FAULT] {Fault}", fault);
        foreach (var stalled in results.StalledTests)
            Log.Warning("  [STALLED] {Test} — {Seconds}s in flight on lane {Lane}",
                stalled.DisplayName, (int)stalled.InFlight.TotalSeconds, stalled.Worker.Lane);
        foreach (var test in results.Indeterminate)
            Log.Error("  [INDETERMINATE] {Test} — {Error}", test.DisplayName, test.Final.Outcome.ErrorMessage);
        foreach (var test in results.Failed)
            Log.Error("  [FAILED] {Test} — {Error}", test.DisplayName, test.Final.Outcome.ErrorMessage);

        // The ledger's own reading of its history: hints it would propose and tests getting slower.
        // Proposals, never policy — a human accepts one by writing it into the test.
        var proposals = ledger.ProposeHints();
        foreach (var proposal in proposals)
            Log.Information("  [HINT PROPOSAL] {Suggestion} — {Tests}", proposal.Suggestion, string.Join(", ", proposal.Tests));

        if (Environment.GetEnvironmentVariable("GITHUB_ACTIONS") != "true") return;

        foreach (var flaky in results.PassedOnRetry)
            Console.WriteLine($"::warning title={projectName} ({Leg}) flaky::{flaky.DisplayName} passed on attempt {flaky.AttemptCount}");
        foreach (var stalled in results.StalledTests.DistinctBy(x => x.DisplayName))
            Console.WriteLine($"::warning title={projectName} ({Leg}) stalled::{stalled.DisplayName} was in flight {(int)stalled.InFlight.TotalSeconds}s");

        var summaryPath = Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY");
        if (string.IsNullOrEmpty(summaryPath)) return;

        try
        {
            var md = new StringBuilder();
            md.AppendLine($"## {projectName} ({framework}, {Leg}) — supervised");
            md.AppendLine();
            md.AppendLine("| Tests | Clean | Skipped | Passed on retry | Failed | Indeterminate | Worker faults | Stalled | Workers | Wall clock | Peak worker RSS |");
            md.AppendLine("|---|---|---|---|---|---|---|---|---|---|---|");
            md.AppendLine($"| {results.Tests.Count} | {results.CleanPasses.Count} | {results.Skipped.Count} | {results.PassedOnRetry.Count} | {results.Failed.Count} | " +
                          $"{results.Indeterminate.Count} | {results.WorkerFaults.Count} | {results.StalledTests.Select(x => x.DisplayName).Distinct().Count()} | " +
                          $"{workers} | {wallClock:mm\\:ss} | {peak} |");
            md.AppendLine();

            void list(string heading, IEnumerable<string> lines)
            {
                var items = lines.ToList();
                if (items.Count == 0) return;
                md.AppendLine($"**{heading}**");
                md.AppendLine();
                foreach (var line in items) md.AppendLine($"- {line}");
                md.AppendLine();
            }

            list("Flaky (passed on retry)", results.PassedOnRetry.Select(x => $"`{x.DisplayName}` — attempt {x.AttemptCount}"));
            list("Failed", results.Failed.Select(x => $"`{x.DisplayName}`"));
            list("Indeterminate", results.Indeterminate.Select(x => $"`{x.DisplayName}`"));
            list("Worker faults", results.WorkerFaults.Select(x => x.ToString()));
            list("Stalled (in flight past 5 minutes; reported, not acted on)",
                results.StalledTests.DistinctBy(x => x.DisplayName).Select(x => $"`{x.DisplayName}` — {(int)x.InFlight.TotalSeconds}s, lane {x.Worker.Lane}"));
            list("Ledger hint proposals", proposals.Select(x => $"{x.Suggestion} — {string.Join(", ", x.Tests)}"));

            md.AppendLine("<details><summary>Run report</summary>");
            md.AppendLine();
            md.AppendLine("```");
            md.AppendLine(RunReport.ToText(results));
            md.AppendLine("```");
            md.AppendLine("</details>");
            md.AppendLine();

            File.AppendAllText(summaryPath, md.ToString());
        }
        catch (Exception e)
        {
            // Reporting about the tests must never fail the tests.
            Log.Warning("Could not write the step summary: {Message}", e.Message);
        }
    }

    // ─── Test host and per-lane catalogs ───────────────────────────────

    string testHostFor(string projectPath, string framework)
    {
        var projectName = Path.GetFileNameWithoutExtension(projectPath);
        var host = (AbsolutePath)Path.GetDirectoryName(Path.GetFullPath(projectPath)) / "bin" / Configuration / framework / projectName;
        string executable = OperatingSystem.IsWindows() ? (string)host + ".exe" : (string)host;

        if (!File.Exists(executable))
        {
            throw new InvalidOperationException(
                $"{executable} does not exist " +
                (SkipBuild ? "and --skip-build was given, so nothing built it. " : $"after building {projectPath} for {framework}. ") +
                "The test host is the " +
                "xUnit v3 Microsoft.Testing.Platform executable (OutputType=Exe + UseMicrosoftTestingPlatformRunner).");
        }

        return executable;
    }

    /// <summary>
    ///     The server-level connection the lane catalogs are created through: POLECAT_TESTING_DATABASE
    ///     when CI (or a developer) set one, else <c>--connection-string</c> for the default storage and
    ///     <c>--edge-connection-string</c> for <c>--storage edge</c>.
    /// </summary>
    string serverConnectionString()
    {
        var configured = Environment.GetEnvironmentVariable("POLECAT_TESTING_DATABASE") is { Length: > 0 } fromEnvironment
            ? fromEnvironment
            : Storage switch
            {
                "default" => ConnectionString,
                "edge" => EdgeConnectionString,
                _ => throw new ArgumentException($"--storage '{Storage}' is neither 'default' nor 'edge'.")
            };

        return new SqlConnectionStringBuilder(configured) { InitialCatalog = "master" }.ConnectionString;
    }

    string laneConnectionString(SupervisedSuite suite, int lane) =>
        new SqlConnectionStringBuilder(serverConnectionString()) { InitialCatalog = laneDatabase(suite, lane) }.ConnectionString;

    string laneDatabase(SupervisedSuite suite, int lane) => $"{LanePrefix}_{suite.Lanes}_w{lane}";

    /// <summary>
    ///     The start of every lane catalog's name, <c>polecat</c> unless a run asks for another. Two runs
    ///     on one SQL Server at once (two worktrees) would otherwise drop each other's catalogs: give one
    ///     of them its own prefix. LocalGate makes the second of two gates with one prefix wait for the
    ///     first one's catalogs (<see cref="GateTrackLocks" />), so a prefix of its own is what lets it run
    ///     beside it; the single-suite CI targets take no such lock.
    /// </summary>
    [Parameter("The start of every lane catalog's name (default polecat), so two gates can share one SQL Server")]
    readonly string LanePrefix = "polecat";

    /// <summary>
    ///     One catalog per lane, created before any worker launches — a worker must not race another to
    ///     create its own, and CREATE DATABASE cannot run inside the connection it is the target of.
    /// </summary>
    /// <remarks>
    ///     Dropped and recreated rather than reused: a catalog holding the previous run's tables is the
    ///     false-green trap (a schema-shape change passes against stale tables locally and fails on CI's
    ///     fresh server). The lane's sibling databases — what <c>ConnectionSource.Scoped()</c> names,
    ///     <c>polecat_docs_w0_tenant_a</c> — are dropped with it for the same reason.
    ///     <para>
    ///     Only THIS suite's catalogs: every name here starts <c>polecat_{suite}_w</c>, so another
    ///     suite running at the same time on the same server (LocalGate) never loses its lanes.
    ///     </para>
    /// </remarks>
    void ensureLaneDatabases(SupervisedSuite suite, int workers)
    {
        // LocalGate starts units concurrently; CREATE DATABASE copies `model` under an exclusive
        // lock, so the catalogs are provisioned one suite at a time.
        lock (LaneProvisioning) provisionLanes(suite, workers);
    }

    static readonly object LaneProvisioning = new();

    void provisionLanes(SupervisedSuite suite, int workers)
    {
        using var connection = new SqlConnection(serverConnectionString());
        connection.Open();

        for (var lane = 0; lane < workers; lane++)
        {
            var name = laneDatabase(suite, lane);
            recreateDatabase(connection, name);
            Log.Information("  {Suite} lane {Lane} -> {Database}", suite.Name, lane, name);
        }
    }

    /// <summary>
    ///     Drops <paramref name="name"/> and every <c>{name}_*</c> sibling, then creates it empty. The
    ///     sibling match escapes <c>_</c>, which LIKE otherwise reads as "any one character".
    /// </summary>
    static void recreateDatabase(SqlConnection connection, string name)
    {
        var siblings = name.Replace("_", "[_]") + "[_]%";

        // Identifiers, not values — they cannot be parameterized. Generated in this build, never input.
        using var command = connection.CreateCommand();
        command.CommandTimeout = 300;
        command.CommandText = $"""
            DECLARE @sql nvarchar(max) = N'';
            SELECT @sql += N'ALTER DATABASE ' + QUOTENAME(name) + N' SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE ' + QUOTENAME(name) + N';'
            FROM sys.databases
            WHERE name = N'{name}' OR name LIKE N'{siblings}';
            EXEC sp_executesql @sql;
            CREATE DATABASE [{name}];
            """;
        command.ExecuteNonQuery();
    }

    /// <summary>
    ///     Re-reads the TRX just written and checks it holds one result per test.
    /// </summary>
    /// <remarks>
    ///     A short or malformed TRX is silent at dorny/test-reporter (it reports nothing and the job
    ///     looks fine), so the run that wrote it fails here instead. Bobcat writes one top-level
    ///     <c>UnitTestResult</c> per test and nests a retried test's attempts as <c>InnerResults</c>,
    ///     which are not counted.
    /// </remarks>
    static void verifyTrx(string path, int expectedTests)
    {
        XNamespace ns = "http://microsoft.com/schemas/VisualStudio/TeamTest/2010";
        var written = XDocument.Load(path).Root!.Element(ns + "Results")!.Elements(ns + "UnitTestResult").Count();

        if (written != expectedTests)
        {
            throw new InvalidOperationException(
                $"TRX check failed: {written} result(s) for {expectedTests} test(s) at '{path}'. "
                + "The CI reporter reads this file; a short or malformed one reports nothing rather than failing.");
        }
    }
}
