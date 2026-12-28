# Polecat - CLAUDE.md

## What is Polecat?

SQL Server 2025-backed Event Store and lightweight Document Database in the Critter Stack ecosystem. Think "Marten for SQL Server" — same API patterns, different database engine.

## Architecture & Key Decisions

- **Table prefix**: `pc_` (pc_events, pc_streams, pc_event_progression, pc_doc_{typename})
- **API naming**: Mirrors Marten — IDocumentStore, IDocumentSession, IQuerySession, IDocumentOperations
- **Stream IDs**: Both Guid and string, configurable via StreamIdentity (like Marten)
- **Session model**: Lightweight (no tracking) and IdentityMap only — **no dirty tracking**
- **Event appending**: QuickAppend only — direct INSERT statements, no stored procedures
- **JSON storage**: SQL Server 2025 native `JSON` type for event data, document bodies, headers, snapshots
- **Serialization**: System.Text.Json only — no Newtonsoft.Json support
- **Default schema**: `dbo`, configurable via StoreOptions
- **Code generation**: C# source generators (compile-time), NOT runtime code generation
- **Target framework**: .NET 10 only
- **Target database**: SQL Server 2025 (v17) only

## Dependencies

- **JasperFx** — core Critter Stack framework (NuGet)
- **JasperFx.Events** — event sourcing abstractions, projection base types, daemon abstractions (NuGet)
- **Weasel.SqlServer** — SQL Server schema management, table definitions, migrations (NuGet)
- **Microsoft.Data.SqlClient** — SQL Server connectivity
- **System.Text.Json** — serialization

Switch to local project references from ~/code/jasperfx and ~/code/weasel if unreleased features are needed.

## Related Codebases

| Codebase | Local Path | Purpose |
|----------|-----------|---------|
| Marten | ~/code/marten | PostgreSQL reference implementation — mirror its patterns |
| Weasel | ~/code/weasel | Schema management framework — use Weasel.SqlServer |
| JasperFx | ~/code/jasperfx | Core + Events framework — implement its interfaces |

## Key Patterns from Marten to Follow

- **DocumentStore** (singleton) creates sessions; `DocumentStore.For(opts => { ... })` factory
- **Sessions** wrap a connection + unit of work; `SaveChangesAsync()` flushes all pending operations
- **EventGraph** manages event store configuration, event type registry, schema table definitions
- **QuickEventAppender** translates stream actions into SQL operations during SaveChanges
- **Projection registration** via `StoreOptions.Projections.Add<T>(lifecycle)`
- **IntegrationContext** test base class pattern for integration tests

## SQL Server vs PostgreSQL Differences

| Feature | PostgreSQL (Marten) | SQL Server (Polecat) |
|---------|-------------------|---------------------|
| JSON storage | `jsonb` type | `json` type (SQL Server 2025) |
| Sequence | `bigserial` / sequences | `bigint IDENTITY(1,1)` |
| Upsert | `INSERT ... ON CONFLICT` | `MERGE` statement |
| Notify | `LISTEN/NOTIFY` | Polling (configurable interval, default 500ms) |
| Advisory locks | `pg_advisory_lock` | `sp_getapplock` / `sp_releaseapplock` |
| Timestamps | `timestamptz` + `now()` | `datetimeoffset` + `SYSDATETIMEOFFSET()` |
| Quick append | PostgreSQL function | Direct INSERT with UPDATE...OUTPUT for version |

**Never `JSON_MODIFY` a native `json` column directly on a write path.** On SQL Server 2025 RTM-CU5, a
`JSON_MODIFY` that adds a key can make the next one through an object write to the wrong member, which
has overwritten a document's `id`, and `DBCC CHECKTABLE` sees nothing (#907). Which documents show it
depends on their keys, so a passing test on a small document proves nothing. Go through
`CAST(data AS nvarchar(max))`, as `PatchOperation.Document` does.

## Event Store Schema (pc_ prefix)

**pc_streams**: id, type, version, timestamp, created, snapshot, snapshot_version, tenant_id, is_archived
**pc_events**: seq_id (IDENTITY PK), id, stream_id, version, data (JSON), type, timestamp, tenant_id, dotnet_type, correlation_id, causation_id, headers (JSON), is_archived
**pc_event_progression**: name (PK), last_seq_id, last_updated

## Project Structure

```
src/Polecat/                    — main library
src/Polecat.DocumentDbTests/    — documents, sessions, storage, schema, metadata, patching
src/Polecat.LinqTests/          — LINQ and querying
src/Polecat.EventSourcingTests/ — events, DCB, projections, subscriptions
src/Polecat.DaemonTests/        — the async daemon
src/Polecat.MultiTenancyTests/  — multi-tenancy and tenant partitioning
src/Polecat.ComplianceTests/    — the JasperFx compliance suite enrollments
src/Polecat.Tests.Shared/       — the harness, shared test types, the compliance suites and fixtures
```

These six test projects were one, `Polecat.Tests`, until #1063. Their namespaces kept the old
`Polecat.Tests.*` names. A type more than one of them uses goes in `Polecat.Tests.Shared`, and every
project imports `src/Polecat.Tests.Common.props` (packages, global usings, the collection definitions,
which xUnit only finds in the test assembly itself).

## Development Environment

- Docker Compose (`docker-compose.yml`) provides SQL Server 2025 (`mcr.microsoft.com/mssql/server:2025-latest`) on port **11433**
- SA password: `P@55w0rd`
- `2025-latest` is whatever was pulled last, and a stale local image can be months behind CI's (which
  pulls fresh). Builds before CU7 (17.0.4065.4) still have SQL Server's #907 `JSON_MODIFY` damage, so
  `docker compose pull` before trusting a local result on native `json`; `SELECT @@VERSION` says which
  CU you have.
- Connection (see `Polecat.TestUtils/ConnectionSource.cs`): `Server=localhost,11433;User Id=sa;Password=P@55w0rd;Timeout=5;MultipleActiveResultSets=True;Initial Catalog=master;Encrypt=False`
- Override the connection string via the `POLECAT_TESTING_DATABASE` environment variable (used in CI)
- Tests run against the `master` database, isolated per-test by `DatabaseSchemaName` — there is no dedicated `polecat_testing` database

## Development Stages (ordered by priority)

1. Project infrastructure & configuration (StoreOptions, serialization, connection factory)
2. Schema management with Weasel.SqlServer (table definitions, auto-creation)
3. Test infrastructure (IntegrationContext, fixtures)
4. IDocumentStore/IDocumentSession + basic document ops (Store, Insert, Update, Delete, Load)
5. Event store core (Append, StartStream, FetchStream)
6. DI registration (AddPolecat extension methods)
7. Inline projections (SingleStreamProjection)
8. Live aggregation (AggregateStreamAsync)
9. Conjoined multi-tenancy
10. Async daemon — high water mark & event loader
11. Async daemon — ProjectionDaemon
12. Additional projection types (Multi, Event, FlatTable)
13. FetchForWriting & advanced event operations
14. Separate database multi-tenancy
15. Subscriptions
16. Source generator optimization

Critical path for MVP: Stages 1–5, 7–8, 10–11

## Testing

- **Framework**: xUnit v3 on Microsoft Testing Platform (no VSTest bridge). Each test project is its
  own MTP executable, so `OutputType=Exe` is required — `Microsoft.NET.Test.Sdk` used to set it and is
  no longer referenced, along with `xunit.runner.visualstudio` and `coverlet.collector`.
- **Pattern**: Mirror Marten's IntegrationContext base class
- **Database**: Dockerized SQL Server 2025 on localhost:11433
- **Never run two test runs at once — the supervised targets excepted.** A plain `dotnet test` (or
  the bare test executable) isolates by `DatabaseSchemaName` inside `master`, not by database, so
  concurrent runs — a second `dotnet test`, a run started before an earlier one finished, or a run
  left alive after you killed its parent shell — step on each other's schemas and produce large,
  scattered, misleading failure sets across unrelated areas (query plans, flat tables, partitioning,
  subscriptions). Let a run finish, and confirm with `pgrep -f 'Polecat\.[A-Za-z]*Tests'` before starting another.
  A killed run in particular can leave its test host alive and its schemas half-torn-down; drop the
  leftovers before re-running. The exception is the supervised suites (`CIPolecat`, which runs the six
  core suites in turn, `CIAspNetCore`, `CIEfCore`, and `LocalGate`, which runs them all together): each
  suite's lanes have catalogs of their own (`polecat_docs_w*`, `polecat_linq_w*`, `polecat_events_w*`,
  `polecat_daemon_w*`, `polecat_mt_w*`, `polecat_compliance_w*`, `polecat_aspnet_w*`, `polecat_efcore_w*`), so one
  suite may run beside another — but never two runs of the SAME suite, which drop each other's
  catalogs, and never a plain `dotnet test` beside a `dotnet test`.
- **Test naming**: snake_case file names (e.g., `start_stream_tests.cs`)
- **Assertions**: Shouldly (or similar fluent assertions)
- **Lifecycle**: `IAsyncLifetime` is ValueTask-based and inherits `IAsyncDisposable`. If a class
  implements both `IAsyncDisposable` and `IDisposable`, v3 calls **only** `DisposeAsync` — cleanup put
  in `Dispose()` silently never runs.
- **Cancellation**: pass `TestContext.Current.CancellationToken` to async calls. xUnit1051 enforces
  this and the analyzers are fully enabled; a hung test is this suite's characteristic failure.
- **No entry points in test projects.** A v3 test assembly launches as a process and must own `Main`.
  Top-level statements in a test project make discovery time out and report zero tests. An app under
  test belongs in a factory (see `Polecat.AspNetCore.Testing/TestApp.cs`) driven by
  `AlbaHost.For(builder, configure)`, not in a `Program.cs`.
- **TRX for CI**: `dotnet test` cannot emit TRX under MTP — `--logger "trx;..."` and `-- --report-trx`
  both run, exit 0, and silently write nothing. CI runs the test executable directly with
  `--report-trx`; see `.github/workflows/test-template.yml`.
- **MTP extension packages must match xunit.v3's platform line.** xunit.v3 4.x (forced by
  JasperFx.Events.ComplianceTests 3.0.0) is built against Microsoft.Testing.Platform 2.x, so
  `TrxReport 2.5.1` / `CodeCoverage 18.12.0`; a mismatch makes every test run die at startup with a
  `TypeLoadException`. (Before JasperFx 3.0 this was the 1.x line: `TrxReport 1.9.1`, `CodeCoverage 18.0.6`.)

### Bobcat specifications (`src/Polecat.Specs`)

Given/When/Then specifications on Bobcat's store-only `CritterStackSpec`, today for C# union support
(#808). **net11.0 only**, so the net10.0 CI workflows never run them; `./build.sh LocalGate` does, as its
fourth suite, on every `--framework`. The project takes `WolverineFx.Bobcat` (where `CritterStackSpec`
ships from Bobcat 1.0.0-rc.2), and with it WolverineFx, which is why the specs are a project of their
own rather than a folder in a core test project. Specs run one at a time (store-only acts attribute events
by stream), and `ThenMatches` compares types, so an expected list must be the type the query returns.

### Cross-store compliance suites

Event sourcing behavior that Polecat and Marten both have belongs in
`JasperFx.Events.ComplianceTests` (source-only package; the suites compile into `Polecat.Tests.Shared`,
beside `PolecatComplianceFixture`, so JasperFx's aggregate source generator binds Polecat's session types).
The enrollments are in `src/Polecat.ComplianceTests/Compliance/`. Enroll a suite with an empty
subclass in `Compliance/polecat_event_store_compliance.cs`, implement whatever seam it needs on
`PolecatComplianceFixture`, and delete the Polecat-local copy. **About 146 enrolments, through wave 42
(JasperFx 3.42.0)** — the enrollment files are `Compliance/polecat_event_store_compliance*.cs` and
`Compliance/polecat_document_compliance*.cs`, mostly one per wave, and the fixtures' `Supports…` overrides are the
map of what Polecat has opted into (the JasperFx 3.35/3.36 ones are in the `*.Jfx335.cs` partials, 3.39's in `*.Jfx339.cs`, 3.42's in `*.Jfx342.cs`). The .NET
integration suites (`JasperFx.Events.ComplianceTests.DotNet`) are enrolled where their dependencies are:
streaming results in Polecat.AspNetCore.Testing, EF Core projections in Polecat.EntityFrameworkCore.Tests and vector
projections in Polecat.ComplianceTests.

**A fact that fails on a known Polecat bug is skipped by name, not by flag.** The flags gate whole groups of facts,
so `PolecatComplianceKnownGaps.SkipIfKnownGap` skips just the named facts from the enrolment's `InitializeAsync`,
each with the bug it is waiting on. Remove the entry when the bug is fixed.

That count goes stale every time a wave lands, so recompute it rather than trusting the number
above:

```
grep -cE '^\s*: [A-Za-z]+Compliance<' src/Polecat.ComplianceTests/Compliance/polecat_*_compliance*.cs
```

Note the "one file per wave" rule has an exception: a **document** suite is sometimes enrolled in the
base `polecat_event_store_compliance.cs` beside the other document suites rather than in a wave file
of its own, because its fixture is `PolecatDocumentComplianceFixture` and it shares nothing with the
event-sourcing wave it arrived in. `GuidOptimisticConcurrencyCompliance` (#592) is the current
example, and wave 19's `DocumentConjoinedTenancyCompliance` (#683) is the second — enrolled in the
wave file rather than the base one, because the product work it needed was the wave's.

**A `Supports…` flag that is false is a claim, and it needs a reason in a comment.** Most recent
gates default false so a store can enroll a suite across a package bump and flip the gate when the
behavior lands — so "false" means either "not built yet" or "deliberate divergence", and only a
comment tells the two apart. Polecat leaves exactly two false today, and both are deliberate
divergences rather than gaps: `SupportsCommitVisibilityProbe`, because SQL Server does not run READ
COMMITTED SNAPSHOT by default and the probe would deadlock against the commit hook holding the
transaction open; and `SupportsLiveAggregationRegistration`, because Polecat derives live aggregators
automatically from self-aggregating types and there is no explicit registration call to make.

**Enrolling a suite is the first time it has ever run.** JasperFx enrolls only the document suites,
so an event-sourcing suite arrives compile-checked and design-reasoned but never executed. Wave 15
(#556) is the worked example: adopting nine suites found **five genuine Polecat bugs** — two the
maintainer had already ruled on (#549, #553) and three nobody knew about, including two seams that
were silently stubbed empty. Budget for that, and read a failure as evidence before reading it as a
suite bug. When it *is* a suite bug, fix it upstream rather than weakening the assertion locally.

Wave 19 (#683, JasperFx 2.75.0 → 2.75.1) is the sharpest example yet, and it makes two further
points.

**The yield is not only in the NEW suite — read the package diff.** Enrolling
`DocumentConjoinedTenancyCompliance` found that Polecat's LINQ provider decided document tenancy from
`Options.Events.TenancyStyle` while every other read path decided it from the document's own mapping
— so a conjoined document in a single-tenanted store was correctly scoped on the keyed load path and
**completely unscoped on every LINQ shape**. But the *same package bump* also dropped six new facts
into `ConjoinedEventTenancyCompliance`, which Polecat had been enrolled in since wave 8, and one of
those — a rebuild spread across 200 tenants — found a connection-pool deadlock in the async daemon
with nothing to do with the new feature: the projection batch pinned one pooled connection per tenant
session for the batch's whole life, so a batch spanning more tenants than `MaxPoolSize` deadlocked at
101. The cheap way to see all of it is to unzip both `JasperFx.Events.ComplianceTests` nupkgs and
`diff -rq` their `contentFiles` trees.

**Two suites can contradict each other, and the tell is which fixture gates the fact off.**
`DocumentConjoinedTenancyCompliance.optimistic_concurrency_is_scoped_to_the_tenant_for_a_shared_id`
reused the instance it had just stored successfully as its "stale" write — while
`GuidOptimisticConcurrencyCompliance.a_successful_write_moves_the_instances_own_version_on` *pins*
that a committed write moves the stored instance's `Version` on, so no conforming store could satisfy
both. Polecat was the first store ever to run it: jasperfx's own
`InMemoryDocumentComplianceFixture` leaves `SupportsOptimisticConcurrency` false. Fixed upstream in
2.75.1 (jasperfx#903), not weakened here. **Before concluding a failing fact is a Polecat bug, check
whether jasperfx's in-memory fixture actually runs it, and whether an already-green suite pins the
opposite claim.**

Wave 17/18 (#591–#594, JasperFx 2.69.0) is the earlier worked example, and it sharpens the rule: a
suite that is **brand new upstream** — one no store has ever run — is higher-yield still.
`GuidOptimisticConcurrencyCompliance` was the first shared coverage of Guid document concurrency for
*any* store, and three of its five facts failed immediately. Polecat's guard was fed from the
session's own version tracker, so a document loaded in one session and stored through another was
refused **every time**, on an unmodified row. The same field had already broken this way in Fisher
(fisher#245) and Marten (marten#5372), found independently each time — a capability every store is
assumed to share, with nothing shared holding any of them to it, is exactly where these live.

To iterate on a suite before the JasperFx release, build against a working copy instead of the
package:

```
dotnet build src/Polecat.ComplianceTests/Polecat.ComplianceTests.csproj \
  -p:ComplianceSourceDir=$HOME/code/jasperfx/src/JasperFx.Events.ComplianceTests
```

**Two markers, opposite meanings.** `ported:` on a test file means it *duplicates* a test that also
exists in another store and should eventually move into a shared suite. The shared LINQ and document suites
(JasperFx 3.35) took most of `Linq/additional_linq_operator_tests.cs`; a Polecat test a shared fact fully covers is
deleted, matched through the `Polecat file.cs::method` provenance comments in the suites (#1250).
A bare `marten#NNNN` citation means the opposite: Polecat implemented the same feature and the issue
number is provenance. Do not treat a `marten#NNNN` count as a porting backlog; it grows with every
parity feature and never converges.

### Event hydration: one reader, five paths

Every path that turns a stored `pc_events` row into an `IEvent` reads through
`Events/Internal/PolecatEventRowReader`, on Weasel.Storage's `EventRowReaderBase` (#1279 item 4,
weasel#975). Change how a row hydrates there, once. The paths it serves:

| Path | Feeds |
|---|---|
| `QueryEventStore` fetch / `FetchStreamBatchItem.ReadEventsAsync` | `FetchStreamAsync`, live aggregation, `FetchForWriting`/`FetchLatest`, compaction, masking, natural-key fetches, batched stream fetch |
| `QueryEventStore.QueryByTagsAsync` (`QueryEventStore.Tags.cs`) | DCB tag queries |
| `EventOperations.ReadEventFromReader` | batched DCB tag queries (synchronous, so an async-only upcaster throws there) |
| `Events/Linq/EventListHandler` | `QueryAllRawEvents()`, `QueryEventsAsync`, `AggregateTo*` |
| `Events/Daemon/PolecatEventLoader` | **every** async projection and subscription, the per-identity rebuild and the stored-event rewrite |

They were five hand-copied loops until then, and every fix had to reach all five (#756, #1227, #1257,
#1258 and #1259 each did). `event_row_reader_tests.every_read_path_hydrates_a_row_the_same` holds them
together. The base owns the order: upcast first (#561, marten#4680: a registered transformation is the
authoritative reading of its stored name), then the type, the body, the envelope, the metadata. Polecat's
overrides supply the rest: the stored alias before `dotnet_type` (#1259, `EventGraph.ResolveStoredEventMapping`),
the pooled binary read (#981, `EventRow.BinaryDataOnReader`), the failure carrying stream and tenant (#1258,
marten#6003) and `PcEventsRowReader.ReadMetadata` (#756). The base's `Read`/`ReadAsync` answer null for a type
nothing resolves, which the daemon turns into a skip or a pause; a session's read goes through
`ReadOrThrow`/`ReadOrThrowAsync` instead (#1257). `ReadOrThrowAsync` is deliberately not `async`: a row with no
upcast completes synchronously, and an `async` wrapper would put a state machine back on every row.

Two reads resolve differently and are easy to miss: `DocumentStore.ProjectionReplay.ToDomainEvent`
keys on the event type ALIAS alone, and `QueryRawEventDataOnly<T>` bypasses `EventGraph` entirely (it
never builds an `IEvent`). The explorer's `PcEventsRowReader.ReadEventRecord` builds an `EventRecord`, not
an `IEvent`, and deserializes nothing.

**The daemon loader additionally pushes a `dotnet_type` allow list into its SQL**, so any read-time
reinterpretation of a row has to widen that filter too or the row is gone before hydration ever runs.

That allow list is built from the event types a projection *declares*, so **an event type the
FRAMEWORK writes is invisible to it** — no projection has an `Apply` for `Compacted<T>` or
`Archived`, so neither reaches `IncludedEventTypes` from user code. Since #989 the loader derives
from `Weasel.Storage.EventLoaderBase`, and the list is Weasel's `EventTypeAllowList`:
`EventTypeAllowList.FrameworkMarkerTypes` adds the markers back (#557), the list carries the upcast
sources, and an interface or abstract type makes it "read everything" (weasel#845). Polecat's own
part is `SqlServerEventPagingDialect`, which renders that one list either as a parameter per name or,
past `JsonValueList.Threshold`, as one OPENJSON array (weasel#846). Any widening belongs on the list,
never in one rendering; `the_marker_survives_an_allow_list_past_the_parameter_cap` exists to catch a
fix that reached only the short form. Note the asymmetry in what going missing
costs: a dropped `Archived` loses an archival, but a dropped `Compacted<T>` loses the stream's whole
pre-compaction history, because compaction *deletes* the events the marker replaces.

### Writing tests that survive being run in parallel processes

The suite is a candidate for being run across several worker processes at once (Bobcat's supervisor
drives the MTP executable directly; measured **15.9 min → 5.7 min at four workers**). Each worker is
pointed at its own catalog through `POLECAT_TESTING_DATABASE`. Two rules follow, and both were
learned by watching tests break:

**Never rewrite a connection string by text.** This was in three files and was silently wrong:

```csharp
// WRONG — only rewrites while the catalog happens to be "master"
ConnectionSource.ConnectionString.Replace("Initial Catalog=master", $"Database={name}")
```

Point `POLECAT_TESTING_DATABASE` at anything else and the literal is absent, so the replace matches
nothing, the "other" database quietly resolves to the *current* one, and the test asserts against
itself — passing or failing for reasons unrelated to what it is testing. Use the helpers on
`ConnectionSource` instead:

```csharp
ConnectionSource.ConnectionStringFor(name)   // another database on the same server
ConnectionSource.MasterConnectionString      // master, for DDL
ConnectionSource.DatabaseName                // the catalog this process is using
```

**Name every database a test creates with `ConnectionSource.Scoped(...)`.** A database a test
creates is a *sibling* of the process's own database, not a child of it — so giving each worker its
own catalog does **not** isolate them. A hardcoded `"polecat_tenant_a"` is one database shared by
every worker on the box, and they will race to create and drop it:

```csharp
// WRONG — every worker fights over the same database
private const string DbA = "polecat_tenant_a";

// RIGHT — "master_tenant_a" locally, "polecat_docs_w1_tenant_a" under the supervised runner
private static readonly string DbA = ConnectionSource.Scoped("tenant_a");
```

The same rule applies to anything else that lives at server scope rather than inside the catalog:
logins, linked servers, Agent jobs.

Schema names do **not** need scoping — they live inside the catalog, so per-worker databases already
separate them. That is why `SchemaName = "doc_usage"` appearing in nine files is fine.

### How CI runs the suites: Nuke targets over Bobcat's supervisor

Every test job runs a Nuke target — `CIPolecat`, `CIAspNetCore`, `CIEfCore` (`build/SupervisedTests.cs`)
— and the workflows only provide SQL Server. The same command works locally:

```
./build.sh CIPolecat --framework net10.0                     # committed 4 workers, clamped to cores/2
./build.sh CIPolecat --test-workers 4 --test-filter dcb_    # one slice; a filter matching nothing fails
./build.sh CIPolecat --disable-test-retry                   # measure without even opted-in retries
```

- **Lanes are whole test classes** and each lane gets its own catalog, named for its suite —
  `polecat_docs_w{lane}` (Polecat.DocumentDbTests), `polecat_aspnet_w{lane}`, `polecat_efcore_w{lane}` — dropped
  and recreated (with its `Scoped()` siblings) at the start of every run. A suite drops only its own
  prefix, which is what lets `LocalGate` run the three at once on one SQL Server (they all used
  `polecat_w{lane}` until #797, so a second suite would have dropped the first's lane 0 mid-run).
- **`--skip-build`** reuses hosts already built for the configuration and framework (a shared Release
  build) instead of building the project again; a missing host is reported with its path.
- **`--storage edge`** runs against SQL Server 2022 (`docker-compose.edge.yml`, container
  `polecat-sqlserver-edge`, port **11435**, `--edge-connection-string`) instead of 2025 on 11433. It is
  the CI matrix's second axis and an opt-in locally. The two servers are separate containers, so both
  can be up at once; the ledger, the report and the TRX (`bin/<config>/<tfm>/TestResults/test-results.<storage>.trx`)
  all carry the storage leg, so a default and an edge run never overwrite each other.
- **The edge leg runs with MARS off** (`MultipleActiveResultSets=False`, #1184); the default leg keeps it
  on. So a test must not lean on MARS by accident: close a reader before the next command on its
  connection. A test that is *about* MARS turns it on in its own connection string
  (`hilo_thread_pool_starvation_tests` is the example), never by asserting what the ambient one says.
- **The edge leg also reads the catalog one schema object per request** (#1184, `--edge-introspection-budget`,
  default 1; `0` restores Weasel's 2000-parameter batches). It reaches `PolecatDatabase`'s migrator through
  `POLECAT_TESTING_INTROSPECTION_BUDGET`, which `Polecat.TestUtils`' `ConnectionSource` reads; the default leg and
  every non-test store keep Weasel's own batching. It is an experiment: if #1184 stops showing on the edge leg, the
  size of the request was the trigger.
- **CI uploads every TRX** as `test-results-<target>-<storage>[-shardNofM]`. Bobcat's report and the
  ledger keep only a failure's message; the TRX keeps its stack trace.
- **Retries are opt-in per test, with one exception**: `[Trait("Retry", "2")]` buys one more attempt, alone, in a fresh
  process. That is Bobcat's own `DefaultFailurePolicy` since 1.0 (bobcat#661); the budget (2 attempts per test, 25
  retries per run) is the build's. A pass on retry is reported as flaky in the job summary and the ledger, never as a
  clean pass. Anything without the trait fails on its first failure — do not add the trait to make a red test green;
  add it only when the ledger shows a test passing alone after failing under load, and say so in a comment beside it.
  Never add `RetryWarm=true`: a warm retry reruns in the process the failure polluted.
  - **The exception is #1184's signature, and only that.** `build/SqlServerFramingRetryPolicy.cs` runs ahead of the
    default policy and retries any test once, in a fresh process, when it failed with a `SqlException` "Incorrect
    syntax near '…'" whose token is one to four characters with no ASCII in them: SQL Server reading request framing
    as statement text, never Polecat's own SQL. It spends the same budget (so `--disable-test-retry` turns it off)
    and a pass on it is reported as flaky like any other. Do not widen it into a general retry: a failure that is not
    exactly this signature, a genuine syntax error included, still fails on its first attempt. If it starts firing
    often, read #1184 before anything else.
  - **In front of it, the harness retries a fixture's schema setup once, in process**, on the same signature held
    tighter (a `SqlException` whose first error is number 102, message exactly "Incorrect syntax near '…'." over one to
    four non-ASCII characters): `Polecat.TestUtils/SqlServerFramingRetry.cs`, used through
    `ApplyAllConfiguredChangesForSetUpAsync()` by the compliance fixtures, `DefaultStoreFixture`, `IntegrationContext`,
    `OneOffConfigurationsContext` and two AspNetCore fixtures. Each retry is logged (test output, xUnit diagnostic
    message, stderr) because Bobcat's ledger never sees it. Use it for setup only, never around a fact's own body.
- **Stalls (a test in flight past 5 minutes) and a 30s heartbeat are reported, never acted on.**
- **The TRX** the reporter reads is Bobcat's `RunReport.WriteTrx` (bobcat#699), checked for one result
  per test before the run exits — a short TRX reports nothing rather than failing.
- **The ledger is a CI artifact, never committed.** Each run downloads the last green main run's
  `test-ledger-<target>-<storage>` artifact, balances lanes on it, folds its own results in and
  uploads it again (`test-template.yml`). Bobcat keys it by test **display name** (bobcat#730), so it
  is stable across machines; an older uid-keyed file is re-keyed on load. A local run finds no
  `previous-ledger/` and balances by test count, which is harmless. To balance a local run, download
  one into `previous-ledger/`: `gh run download <run id> --pattern 'test-ledger-*' --dir previous-ledger`.

### The local commit-and-push gate: `./build.sh LocalGate`

Run this before a push. It is Bobcat's `Gate` (Bobcat.Supervisor 1.0.0-rc.3,
[local-gates.md](https://github.com/JasperFx/bobcat/blob/main/docs/local-gates.md), #797), declared in
`build/LocalGate.cs`: it builds once, checks the SQL Server answers, then runs **the six core suites
(the projects Polecat.Tests was split into, #1063), Polecat.AspNetCore.Testing,
Polecat.EntityFrameworkCore.Tests and Polecat.Specs at the same time**, longest
first, inside one worker budget, and prints one report naming every unit. Each unit's supervisor is
configured by the same code as its CI target (`configureSupervisor`: the opt-in retry policy, stall
reporting, the ledger), and leaves the same ledger, TRX and JSON report behind.

```
docker compose up -d                          # the gate never starts a container
./build.sh LocalGate                          # newest framework (net10.0), SQL Server 2025
./build.sh LocalGate --framework all          # net10.0 and net9.0 (or --framework net10.0)
./build.sh LocalGate --aot                    # plus the aot-smoke and aot-runtime-smoke units
./build.sh LocalGate --skip-build             # hosts already built for this configuration
./build.sh LocalGate --worker-budget 6        # hosts at once across every unit (default cores / 2)
./build.sh LocalGate --test-filter dcb_       # one slice, every suite; matching nothing anywhere fails
./build.sh LocalGate --storage edge           # SQL Server 2022: docker compose -f docker-compose.edge.yml up -d
./build.sh AotSmoke                           # a single unit, as its workflow runs it
./build.sh AotRuntimeSmoke                    # native publish for the host RID, then run it (CI: --aot-runtime linux-x64)
```

- **No shared `sqlserver` track, on purpose.** A Bobcat track is exclusive, so one track held by
  all three suites would run them one after the other, which is what `./build.sh CI` already does.
  What made them collide was names, and the per-suite lane prefixes removed that. The gate declares
  one track per suite instead, named for its catalogs (`polecat_docs_w*`, ...): the suites
  overlap, and the two frameworks of one suite (`--framework all`) share its catalogs, so they run one
  after the other. Each track's preflight runs `SELECT 1`, not a port probe: under x64 emulation the
  port opens well before the server accepts a login.
- **The AOT units run after the test suites**, not beside them: a native publish takes every core
  for a minute or two, and timeouts it caused would be indistinguishable from real failures.
  `aot-runtime-smoke` gets a catalog of its own, `polecat_aot`.
- **The gate's duration record** (`.bobcat/gate-durations.<storage>.json`, git-ignored) orders the
  next run's units; a unit with no record goes first.
- **The exit code** is the worst unit's: 2 (indeterminate, aborted, never ran) over 1 (failed) over 0.
  A pass on retry is `~` and exit 0, reported as flaky, never clean. Every unit runs even after one
  is red.
- **What it cost on the 18-core development box before #1063 split Polecat.Tests** (Apple silicon, SQL Server 2025 under x64
  emulation, Debug, net10.0), measured for #797: **about 15 minutes**, and Polecat.Tests is
  all of it. A warm run was 14m33s for the three units against 15m52s one after the other
  (Polecat.Tests 14m24s at 4 workers, Polecat.AspNetCore.Testing 39s, Polecat.EntityFrameworkCore.Tests
  49s, both finished inside Polecat.Tests' first minute), and `CIPolecat` alone on main took 14m29s on
  the same box. `--aot` added 24s warm (aot-smoke 4s incremental, aot-runtime-smoke 20s including a
  14s native publish); expect a few minutes cold. `--framework all` roughly doubles it. The gain is
  one build, one command and one report, not wall clock: as long as Polecat.Tests is the critical
  path, concurrency only hides the two small suites under it.
- **Under local load, Polecat.Tests at 4 workers has a few load-sensitive tests** (SQL Server
  `Execution Timeout Expired`, and `bluegreen_side_effect_gate_tests`), a different handful each run
  and none of them reproducible alone. That predates the gate: `CIPolecat` on a clean main worktree
  failed one of them. Read a red gate's failures before treating them as yours, and rerun the suite
  alone (`--test-filter`) to tell the two apart.

## Engineering Principles

- Mirror Marten's public API surface where possible for user familiarity
- **ALL DDL — every kind of schema creation, migration, delta and drop — goes through Weasel.
  Always. No exceptions.** Not "prefer Weasel"; not "Weasel for tables and raw DDL for the awkward
  bits". If a schema object cannot currently be expressed as a Weasel schema object, the work is to
  make it expressible (in `Weasel.SqlServer` if the gap is the dialect's), **not** to hand-write the
  statement and run it yourself.

  This is a load-bearing rule rather than a style preference, and #684 is what it costs to break it.
  Document indexes, vector indexes, JSON indexes, full-text indexes and foreign keys were
  "raw-DDL managed" — emitted as strings by `DocumentTableEnsurer` at first use, and deliberately
  *stripped* out of the actual table by `DocumentTable.CreateDeltaAsync` so a migration would never
  drop them. Each decision was locally reasonable. Together they put those objects outside the
  schema-object model, and **everything that reads the model then silently disagreed with the
  database**:

  - `Advanced.ToDatabaseScript()` and `db-dump` omitted every one of them, so the generated creation
    script did not reproduce the configured schema.
  - `AssertDatabaseMatchesConfigurationAsync()` reported a match over a database missing all of them,
    which is what made it invisible — the natural "did this work?" assertion passes.
  - `AutoCreate.None` could not refuse what it could not see.

  A raw-DDL string is not a shortcut past the model; it is a promise to keep two descriptions of the
  schema in sync by hand, and that promise is never kept.

  **Two consequences of holding the line, both discovered by doing it in #684:**

  - **SQL Server does not store `CAST`.** It rewrites `CAST(x AS t)` into `CONVERT([t], x)` when it
    persists a computed column's definition, so a column *declared* with `CAST` never canonicalizes
    against the catalog — the delta reports it different on every pass and then tries to DROP and
    re-add it, which fails outright once an index or foreign key depends on it. Declare `CONVERT`.
    `DocumentIndex.ComputedColumnExpression` is the one place that decides this. Filed upstream as
    weasel#637, with weasel#638 for the dependent-object half; **both landed in Weasel 9.36.0**
    (weasel#654/#655). Keep declaring `CONVERT` anyway — it is what SQL Server stores, so it is the
    right declaration independently of the reconciliation fix, which now makes the local choice
    belt-and-braces rather than load-bearing. The #638 half was never worked around here at all, so
    that bump closes a hole rather than tidying one.
  - **Weasel's identifier policy applies once an object is modeled**, and it *refuses* rather than
    escapes: `;` `'` `"` `[` `]` are rejected at startup (weasel#416). Index names used to be exempt
    because they were raw DDL, which is exactly the inconsistency worth removing — every other
    identifier in Polecat was already held to it. Moving an object into the model can therefore be a
    **breaking change** for a name that used to be escaped; that is the right trade, but say so.

  **#685 closed the last of it, and the full-text half is the one worth reading.** `CREATE JSON
  INDEX` went Weasel-side as `JsonIndexDefinition` (weasel#661, Weasel 9.38.0). The full-text index
  became **two** Polecat objects rather than one composite: a `FullTextTokenTable : Table` that owns
  its own index, and a `FullTextTrigger : Weasel.SqlServer.Triggers.Trigger`. Weasel already had a
  home for each, a composite would have had to re-implement fetch and delta for a set whose members
  compare in completely different ways (`sys.columns` versus `sys.sql_modules`), and Weasel's own
  reasoning for a trigger being an independent object that merely names a target (weasel#452) applies
  unchanged. `FullTextSchemaObjects.For(mapping)` is the single answer to "which objects, in what
  order", so the whole-database feature schema and the lazy first-use ensurer cannot disagree — and
  the order is load-bearing on the **script** path specifically, which renders CREATEs in yield order
  with none of `SchemaMigration`'s deferral.

  Three things that generalize past this issue:

  - **A trigger cannot be guarded with an `IF`**, because `CREATE TRIGGER` has to begin its batch.
    Weasel answers that with `DROP TRIGGER IF EXISTS` + `EXEC sp_executesql`, which is also what makes
    it expressible as a delta — `Trigger.CreateDeltaAsync` compares the body `sys.sql_modules` hands
    back against the declared one. That comparison is the trigger's canonicalization trap: a body SQL
    Server stores differently from the way Polecat declares it reports drift on every single pass.
    `generated_schema_script_executes` runs the script **twice** and is where that is actually caught.
  - **A backfill is a data migration and stays raw SQL.** It describes rows rather than structure,
    there is nothing in the catalog for a delta to compare it against, and it belongs *after* the
    schema converges rather than as part of converging. That is not a loophole in the Weasel rule —
    the rule is about DDL.
  - The token table has **no primary key**, deliberately: no tuple of its columns is unique, and
    adding one would be a migration against every table the old renderer created. Matching the old
    renderer's shape exactly is what makes the first delta after upgrading come out `None`
    — or did, until #877 widened `term`: that delta is now a size-of-data change, so first use deliberately
    leaves an existing token table alone, and the migration guide tells a large store to run `db-patch`.

  **#882/#883 brought the flat table and `pc_tenants` into the model, and the trap there is the first
  delta.** A table that was only ever created has never been compared to anything, and Weasel's
  `TableDelta` drops whatever a table does not declare, so a plain `Table` would have removed a
  reporting index or a column from an old mapping on the first start after upgrading. Both derive from
  `AdditiveTable`, the rule `DocumentTable` already lived by (#267). Bring an object in by checking what
  its delta says about a table the old path made, with something added by hand.

  Two things in `DocumentTableEnsurer` are deliberately *not* in scope, because they are
  pre-migration fixups of legacy tables rather than declarations of a desired schema, and Weasel's
  delta cannot express either: the Decision D2 `version` int→bigint widening (drop default, alter,
  restore) and #296's in-place strong-typed-id column conversion. Both run *before* the diff
  precisely so the diff comes out clean.
- Implement JasperFx.Events interfaces — don't reinvent the event/projection abstractions
- Opt into the Critter Stack stateful resource model via Weasel's DatabaseResource
- Keep it simple: QuickAppend only, no dirty tracking, STJ only
- Lean on SQL Server 2025 features (JSON type, modern T-SQL) rather than workarounds
- **All database command execution must be covered by `StoreOptions.ResiliencePipeline` (Polly).** Prefer executing through a session (`QuerySession` / `IDocumentSession`), whose `Execute*` methods wrap every command in the pipeline automatically. A component that legitimately owns its own connection/transaction (e.g. the async daemon's high-water detector, projection batch, event loader, bulk insert, HiLo sequence) must wrap its work in `Options.ResiliencePipeline.ExecuteAsync(...)` directly. Do **not** open ad-hoc `SqlConnection`s that run commands outside the pipeline.
  - Documented exceptions: one-time schema/DDL via `DocumentTableEnsurer` and Weasel migration (runs at startup), and test-support helpers.
- **Begin, commit and roll back through `Internal/Sessions/SqlTransactionRequests`, never
  `conn.BeginTransactionAsync` / `tx.CommitAsync` / `tx.RollbackAsync` directly.** SqlClient implements
  none of those asynchronously, so each is a synchronous round trip on a thread-pool thread — and on a
  MARS connection off Windows that wait is completed by a callback queued to the same pool. A burst of
  saves on a small pool starves itself until a request times out at the *connect* timeout as
  `SqlException` -2. That surfaced as a racing loser reporting -2 instead of `ConcurrencyException` on a
  4-vCPU CI runner; `DOTNET_PROCESSOR_COUNT=2` reproduces it locally.
