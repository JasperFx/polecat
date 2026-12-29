# Migration Guide

[Polecat 6 and Fisher 2: SQL Server and SQLite as First-Class Stores](https://jasperfx.net/news/polecat-6-and-fisher-2) summarizes what is new in Polecat 6. If you would like help with an upgrade, see the [JasperFx support plans](https://jasperfx.net/support-plans/).

## Upgrading to 6.6: `ProjectLatest` folds in place <Badge type="tip" text="6.6" /> {#upgrading-to-6-6-projectlatest-folds-in-place}

Polecat 6.6 takes Marten's behaviour for reads in the session that appended (marten#6507). As a performance
optimization, `ProjectLatest` folds the pending events onto the instance the session already holds instead of reading
a fresh copy: the aggregate of the write handle `FetchForWriting()` returned, or for an `Inline` aggregate in an
identity session the document the session tracks. The session then lets go of that instance.

- **A mutable aggregate changes.** With `void Apply` methods, `stream.Aggregate`, or a document you loaded in an
  identity session, shows the pending events after `ProjectLatest`. Before 6.6 it kept the committed state (#916,
  #1135). If your code reads `stream.Aggregate` after `ProjectLatest` and expects the committed state, read it again
  with `FetchLatest` or copy it first. Immutable aggregates are unaffected.
- **A tracked document is ejected.** The document `ProjectLatest` folded onto leaves the identity map and the session's
  tracking, and the next `LoadAsync` reads the database. A `Store()` of it still pending in the session stays queued,
  but the inline projection's write at `SaveChangesAsync()` lands after it, so the `Store()`'s changes are not committed.
- **The write handle is kept whatever `UseIdentityMapForAggregates` says**, for the session's next read only, and every
  commit lets go of it.
- **`FetchLatest` before the commit**, on a `Live` or `Async` aggregate in the session that fetched it for writing and
  appended, now shows the pending events the first time and then the committed state. Before 6.6 it always answered
  the committed state. `Inline` aggregates still answer the stored document, and every read after
  `SaveChangesAsync()` is unchanged.

The pending events are still applied once: calling `ProjectLatest` twice, or again after a failed `SaveChangesAsync()`,
and the commit's inline projection all start from the database again. See
[ProjectLatest](/events/projections/project-latest#folds-in-place).

## What's new in Polecat 6.0

Polecat 6.0 is Polecat's part of the Critter Stack's .NET 11 release, beside JasperFx 3, Weasel 10, Marten 10,
Fisher 2 and Wolverine 7.

- **Targets `net10.0` and `net11.0`.** `net9.0` is dropped. The `net11.0` build uses the .NET 11 GA packages. Polecat
  6.0's own assemblies are not compiled with runtime-async, so that ReadyToRun publishing works; 6.1 turns it back on
  (see [below](#runtime-async-on-net11-0)).
  <!-- Jeremy to review -->
- **Dependencies:** JasperFx 3.23.0, Weasel 10.0.1, `Microsoft.Data.SqlClient` 7.1.2, and EF Core 10 or 11 by framework
  for `Polecat.EntityFrameworkCore`.
- **Defaults follow Marten 10**: extended progression tracking, inline projection side effects (with a startup
  warning for each inline projection that has them), parking, late-event recovery, the event append counter,
  projection start floors and DCB tag types from projection identities are on. `RestoreV5Defaults()` puts Polecat
  5's defaults back. Event metadata, document metadata and tenant-leading indexes on conjoined documents stay opt-in,
  as in Polecat 5; turn the metadata on for CritterWatch's event and document filters. See
  [the defaults that changed](#upgrading-to-6-0-defaults-that-changed-with-marten-10).
- **Archived-stream partitioning stays opt-in**, and turning it on for an existing store now migrates `pc_events` in
  place. Turn it on if your system archives whole streams. See
  [archived-stream partitioning](#archived-stream-partitioning-is-opt-in).
- **A failing async projection identity is parked** instead of skipping its event, and the daemon builds a batch again
  after a transient failure. `projections parked` and `AddPolecatParkedIdentitiesHealthCheck()` show what is parked.
  See [parking](/events/projections/async-daemon#parking-a-failing-identity).
- **Late events are recovered.** The daemon records the ranges its high water mark skips and picks up events that
  commit late inside them. See [events that commit late](/events/projections/async-daemon#events-that-commit-late).
- **Reading your own writes**: `session.LastAppendedPosition` and `store.WaitForProjectionsAsync(...)`. See
  [reading your own writes](/events/projections/async-daemon#reading-your-own-writes).
- **`ProjectLatestForCommit()`** returns an aggregate as `SaveChangesAsync()` will write it, versions, timestamps
  and metadata included, before the commit. `ProjectLatest()` now also sets the identity of a new stream's
  aggregate. See [ProjectLatestForCommit](/events/projections/project-latest#projectlatestforcommit).
- **Rebuilding less than a whole projection**: `RebuildSingleStreamAsync` for one stream, and per-identity rebuilds
  of multi-stream projections. See [rebuilding a single stream](/events/projections/async-daemon#rebuilding-a-single-stream).
- **Rewriting stored events in bulk**, run directly or as a Wolverine job. See [rewriting](/events/rewriting).
- **Composite projections can keep the members that didn't change** across a version bump, so a change to one
  member no longer rebuilds the others. See
  [keeping members that didn't change](/events/projections/composite#keeping-members-that-didn-t-change).
- **DCB:** a check no longer bumps the tags it read, and a conflict honours the event types the query selects. A
  `DcbConcurrencyException` names where the boundary moved (`ConflictingSequence`, `ConflictingEventType`,
  `ConflictingTags`), events read back can carry all their tags (`EventQuery.IncludeTags`,
  `QueryByTagsAsync(query, includeTags: true)`), and `IEventDatabase.FetchTagValuesAsync` lists a tag's values,
  paged. See [DCB](/events/dcb#where-the-boundary-moved).
- **`IEventStore.RebuildSingleStreamAsync`** by document type or projection name, so store-agnostic code can rebuild
  one stream's document. See [rebuilding a single stream](/events/projections/async-daemon#rebuilding-a-single-stream).
- **Index usage:** `IDocumentStoreDiagnostics.DescribeIndexUsageAsync` reports each index's reads, writes, size
  and last use from SQL Server's own counters. See [index usage](/diagnostics#index-usage).
- **Natural keys at parity with Marten 10:** mapped keys (`[MappedNaturalKey<T>]`) that make an `Async` read model
  fetchable by key, nullable keys, one round trip per fetch, fetches by key in a batched query, `FetchForWriting` by
  key with an expected version, and `FetchManyForWriting` by key. A few behaviours change on the way: see
  [natural keys](#upgrading-to-6-0-natural-keys-work-as-they-do-in-marten-10).
- **Multi-tenancy:** `Advanced.QueryAcrossAllDatabasesAsync` runs one query against every tenant database
  ([details](/configuration/multitenancy#querying-across-all-databases)), and `opts.Storage.PartitionPerTenant(table)`
  partitions a table of your own per tenant ([details](/documents/multi-tenancy#partitioning-your-own-tables-by-tenant)).
  `ExposeDynamicTenantSource()` registers a master-table tenancy as `IDynamicTenantSource<string>` for the forms that
  configure the store late: the `IServiceProvider` overload of `AddPolecat()`, `ConfigurePolecat()` and
  `AddPolecatStore<T>()` ([details](/configuration/multitenancy#when-the-tenancy-isn-t-known-at-registration)).
- **`opts.Advanced.UseUnicodeKeys`** stores keys as `nvarchar`, so they can hold any character
  ([details](/configuration/storeoptions#unicode-keys)).
- **Aspire:** `UseSqlConnectionFromServices()` takes the connection string from the `SqlConnection` that
  `AddSqlServerClient()` registers.
- **LINQ:** computed ordering keys, indexes into arrays and lists, `Join`, `LeftJoin` and `RightJoin`, `SelectMany`
  over a document's own collections, `ToAsyncEnumerable()` streaming, a `ToLower()` comparison that seeks a
  lower-cased index, and C# union-typed members on `net11.0`. A wave of fixes makes paging, ordering and joins answer
  what LINQ to Objects answers.
- **Full-text search at parity with Marten:** one index over several members or the whole document, ranked as one
  BM25 score, with per-member weights and `HybridSearchOptions.ColumnWeights` honoured. See
  [one call is one index](#upgrading-to-6-0-one-fulltextindex-call-is-one-index).
- **Serialization:** `ISerializer` has UTF-8 byte overloads, and `Polecat.AspNetCore` streams responses straight to
  the response body.
  <!-- Jeremy to review -->
- **Removed: `MapPolecatMcp()`.** `Polecat.AspNetCore`'s built-in MCP endpoint, `[Obsolete]` since 5.x, is gone. Use
  `MapPolecatMcpServer()` from `Polecat.Mcp`. See [`MapPolecatMcp` is removed](#mappolecatmcp-is-removed).

Some of this changes behaviour in an existing application. The sections below say what, what it does to an
existing database, and how to opt out.

## Upgrading to 6.0: target frameworks and dependency floor

Polecat 6.0 is part of the Critter Stack .NET 11 release train and targets **`net10.0;net11.0`**.
`net9.0` is no longer built or supported ([polecat#811](https://github.com/JasperFx/polecat/issues/811)).
An application still on .NET 9 stays on Polecat 5.x until it moves.

The foundation pins move in lockstep, so a consuming project has to move with them:

<!-- Jeremy to review -->
| Package | 5.50.1 | 6.0 |
|---|---|---|
| `JasperFx`, `JasperFx.Events` | 2.102 | 3.23.0 |
| `Weasel.SqlServer`, `Weasel.Storage`, `Weasel.EntityFrameworkCore` | 9.50.0 | 10.0.1 |
| `Microsoft.Data.SqlClient` | 7.0.0 | 7.1.2 |
| `Microsoft.Extensions.*` (net11.0) | n/a | 11.0.0 |
| `Microsoft.EntityFrameworkCore.SqlServer` (`Polecat.EntityFrameworkCore`, net10.0) | 10.0.0 (9.0.14 on net9.0) | 10.0.0 |
| `Microsoft.EntityFrameworkCore.SqlServer` (`Polecat.EntityFrameworkCore`, net11.0) | n/a | 11.0.0 |

Every .NET 11 package Polecat depends on is the 11.0.0 release, not a preview or release candidate.

The JasperFx move from 2.x to 3.x has its own guide, with every 3.x release's changes in one place: see the
[JasperFx Migration Guide](https://shared-libs.jasperfx.net/migration-guide).

<!-- Jeremy to review -->
Weasel's move from 9.x to 10.0 has one too, [Migrating from 9.x to 10.0](https://weasel.jasperfx.net/migration-guide-10).
Read its SQL Server schema migration notes if you add tables or other schema objects of your own to a Polecat
store: a migration that 9.x refused, such as moving a table with rows onto RANGE partitioning or changing a key
column that other tables' foreign keys reference, may now run, and one that ran may run differently.

Four consequences worth checking in your own projects:

- **Don't pin `Microsoft.Data.SqlClient` below 7.1.2.** Polecat 6.0 is built and tested against it; a lower
  direct reference in your project is a NuGet package downgrade (NU1605) rather than a quiet override.
- **`Polecat.EntityFrameworkCore` needs EF Core 10 on net10.0 and EF Core 11 on net11.0.** An application on
  EF Core 9 can't take 6.0.
- **Polecat no longer references `System.Security.Cryptography.Pkcs` itself.** 5.x lifted SqlClient's vulnerable
  Pkcs (GHSA-846f-f764-76mx) with a direct reference. SqlClient 7.1.2 depends on a patched Pkcs, so the
  override is gone.
- **Recompile anything built against Polecat 5.x**, such as an in-house extension package. Several public
  members now come from JasperFx and Weasel base classes (see below), which keeps source compiling but not an
  old binary's references to them.

The test-project side of the train (xunit.v3 4.x, Microsoft.Testing.Platform 2.x extension packages) only
concerns you if you reuse `JasperFx.Events.ComplianceTests`; see the testing notes in the repository's
`CLAUDE.md`.

## Upgrading to 6.0: JasperFx 3.9.0 names tag tables the same in every culture

JasperFx 3.9.0 lowercases the default DCB tag table suffix, taken from the tag type's name, with the invariant
culture. If you ran Polecat on a Turkish or Azerbaijani machine with an `I` in a tag type's name, register that
tag type with its old table suffix before upgrading ([details](https://shared-libs.jasperfx.net/migration-guide#key-changes-in-3-9-0)).
Polecat's event type names never depended on the culture. Separately, `Evolve()` methods may now use bare
`case Foo:` labels, and the source generator bundled in the Polecat package picks them up.

## Upgrading to 6.0: JasperFx 3.12 and 3.13 check natural keys at startup, and a failed composite rebuild throws

These JasperFx 3.12 and 3.13 changes reach Polecat applications
([3.12.0](https://shared-libs.jasperfx.net/migration-guide#key-changes-in-3-12-0),
[3.13.0](https://shared-libs.jasperfx.net/migration-guide#key-changes-in-3-13-0)):

- **A natural key has to be an `int`, `long` or `string`**, or a strong-typed id wrapping one of those
  ([jasperfx#1272](https://github.com/JasperFx/jasperfx/issues/1272)). Any other type, a `Guid` for example, now
  throws `InvalidProjectionException` when the projection is registered, naming the aggregate, the member and its
  type. Check your `[NaturalKey]` members before upgrading, because the store won't start with one of those.
- **Natural key setups that used to fail silently are refused when the projection is registered**, with
  `InvalidProjectionException`: two owned keys on one aggregate, two keys of one type, an owned key that no event sets,
  a non-public `[NaturalKeySource]` method, two sources for one event that derive the key differently, an owned key on
  an aggregate inside a composite projection, and a mapped key whose source isn't registered, owns no key or owns a key
  of another type. An explicit `NaturalKeyFor()` mapping clears the source method refusals.
- **The source generator bundled in the Polecat package reports more at build time.** `JFXEVT010` to `JFXEVT017` are
  errors and cover the natural key rules above. `JFXEVT008` (an aggregate type a generated evolver can't name) and
  `JFXEVT009` (a conventional handler such as `Apply` or `Create` that isn't public, so it is never called) are
  warnings, which fail a build that treats warnings as errors. `JFXEVT018` (a natural key no event sets in this
  project) is a warning that is off unless you enable it.
- **A composite projection rebuild that fails throws** ([jasperfx#1277](https://github.com/JasperFx/jasperfx/issues/1277)).
  It used to return normally with the shard paused or stopped, so the rebuild looked finished when it wasn't. It now
  throws the shard's failure, as a single-stream rebuild always has. A full rebuild never parks, so `Projections.RebuildErrors`
  set to `Park` behaves like `Pause` there and throws too.

## Upgrading to 6.0: an explicit natural key source can remove a key with null

In Polecat 5 a `null` natural key value was always ignored: the stream kept its key, and there was no way to remove
it. With JasperFx 3.14.0 ([jasperfx#1287](https://github.com/JasperFx/jasperfx/issues/1287)) what a `null` means
depends on the source:

- **An explicit source that returns `null` removes the stream's key.** A `[NaturalKeySource]` static method that
  returns the key type, or a `NaturalKeyFor()` registration, can now retire a key: the lookup row is deleted, the
  stream can no longer be found by its old key, and another stream can claim it. A projection rebuild does the same.
- **A `null` from a source Polecat infers is still ignored.** A key read off the event, or an `Apply` method, keeps
  the stream's key, so an `Apply` that only sets the key on some events behaves as it did in Polecat 5.

Check any explicit source that can return `null` before upgrading, since its `null` used to be harmless. See
[natural keys](/events/natural-keys#null-and-default-keys).

The refusal of a null key by `FetchForWriting` and `FetchForExclusiveWriting` is now an `ArgumentOutOfRangeException`
whose message names the key and aggregate types and says to check for a missing key before fetching. See
[natural keys](#upgrading-to-6-0-natural-keys-work-as-they-do-in-marten-10).

## Upgrading to 6.0: natural keys work as they do in Marten 10

Polecat 6.0 brings across Marten 10's natural key work ([#1131](https://github.com/JasperFx/polecat/issues/1131),
[#1050](https://github.com/JasperFx/polecat/issues/1050)), so the same code, and the same Wolverine handlers, behave the
same way on both stores. See [natural keys](/events/natural-keys) for the new features. These are the changes an
existing application can notice:

- **`FetchForWriting` by a key no stream has starts a new stream.** It used to throw an `InvalidOperationException`
  ("No active stream found for natural key"). Now it returns a handle on a new stream at version 0 with a `null`
  aggregate, as a fetch by an unknown stream id does, and the stream claims the key when you append an event that sets
  it. The same goes for `FetchForExclusiveWriting`, `FetchManyForWriting` and the batched forms. If you relied on the
  exception, check `stream.Aggregate == null` instead.
- **A `null` key is refused with an `ArgumentOutOfRangeException`**, not an `ArgumentNullException`, the way an empty
  `Guid` or a `null` stream key is. `FetchLatest` by a `null` key still returns `null`, now without a query.
- **A fetch by `TKey?` is refused** with an `ArgumentException`. A key declared `TKey?` on the aggregate is fetched by
  `TKey`; handle a `null` value before fetching.
- **Breaking: a natural key of the stream identity's own type is refused when the store is built.** A bare `string`
  key on a `StreamIdentity.AsString` store (or a `Guid` key on a `Guid` store) now throws `InvalidProjectionException`
  when the store is built. Polecat 5 accepted it and looked the key up, but in 6.0 a fetch by `string` on a string store
  is a fetch by stream key, as it is in Marten 10, so a key of that type could never be reached. The fix is to wrap the
  key in a strong-typed identifier:

  ```csharp
  // Polecat 5, on a StreamIdentity.AsString store
  [NaturalKey]
  public string Code { get; set; }

  // Polecat 6
  public record TicketCode(string Value);

  [NaturalKey]
  public TicketCode Code { get; set; }

  var ticket = await session.Events.FetchLatest<Ticket, TicketCode>(new TicketCode("T-100"));
  ```

  The lookup table still stores the wrapped `string`, so the existing rows need no migration. A bare `string` key on a
  `Guid` store keeps working.
- **`FetchForWriting` by key no longer locks the stream.** It used to open a transaction and read the stream row with
  `UPDLOCK, HOLDLOCK`, which made every write by key an exclusive one. Now it's optimistic, like `FetchForWriting` by
  stream id, and the version check at `SaveChangesAsync()` is what catches a concurrent writer. Use
  `FetchForExclusiveWriting` by key when you want the lock.
- **`FetchLatest` by key can return the session's own instance.** With `UseIdentityMapForAggregates` on, it answers
  from the aggregates the session already holds, as `FetchLatest` by stream id does.
- **`FetchLatest<T, Guid>` and `FetchForWriting<T, Guid>` fetch by stream id** on a `Guid` store, and `string` does
  the same on a string store. They used to look for a natural key of that type and fail.
- **Only an owned key registers a projection on the first fetch.** An aggregate with only `[MappedNaturalKey<T>]` keys
  used to be registered as an `Inline` projection that owned no key. Register it yourself, at whatever lifecycle suits
  it.
- **A strong-typed id is a stream id only when it wraps the store's stream identity type.** On a `Guid` store, a fetch
  by a type that wraps a `string` and isn't one of the aggregate's natural keys now says so, rather than being read as
  a stream key.
- **`IBatchEvents` gains `FetchLatest`, `FetchForWriting` and `FetchForExclusiveWriting`.** They are default interface
  members, so an implementation of your own still compiles and loads.

## Upgrading to 6.0: live aggregation past the end of a stream finds nothing

`AggregateStreamAsync()` and `AggregateStreamToLastKnownAsync()` with a `version` past the end of the stream now
return `null`, as they do in Marten ([#1143](https://github.com/JasperFx/polecat/issues/1143),
[marten#6194](https://github.com/JasperFx/marten/issues/6194)). Polecat 5 returned the aggregate at the stream's last
event, so asking for version 10 of a 3-event stream looked like an answer about version 10. If you relied on that, ask
for version `0`, which still means "the latest".

`AggregateStreamToLastKnownAsync()` also no longer rebuilds the aggregate from the start of the stream once for every
event it walks back over. It folds forward once to find the last event that leaves an aggregate, then builds that
prefix once, so it returns the same aggregate as before without the quadratic cost of a long trailing run of deletes.

## Runtime-async on `net11.0` {#runtime-async-on-net11-0}

**From 6.1**, the `net11.0` packages of Polecat are compiled with the C# compiler's **runtime-async** feature, so
Polecat's async methods run as runtime-async methods on .NET 11 instead of compiler-built state machines. Nothing
changes on `net10.0`, and nothing in Polecat's API depends on it either way.

**Polecat 6.0** shipped without it. The 6.0 prereleases from 6.0.0-alpha.2 through 6.0.0-rc.5 had it
([#970](https://github.com/JasperFx/polecat/issues/970)), but crossgen2 (ReadyToRun) crashed on some runtime-async code
([dotnet/runtime#137734](https://github.com/dotnet/runtime/issues/137734)), so JasperFx
([jasperfx#1338](https://github.com/JasperFx/jasperfx/issues/1338)), Marten
([marten#6222](https://github.com/JasperFx/marten/issues/6222)) and Polecat turned it off for the .NET 11 release. For
6.1 each store decides on its own ReadyToRun result ([#1189](https://github.com/JasperFx/polecat/issues/1189)):
a `net11.0` application referencing Polecat, Polecat.AspNetCore and Polecat.EntityFrameworkCore publishes with
`PublishReadyToRun=true`, crossgen2 compiles every one of them, and the application runs against SQL Server. Polecat's
CI publishes that application on every change (the `ready-to-run-smoke` workflow), so a crossgen2 that rejects a
Polecat assembly fails Polecat's build rather than yours.

If a future SDK's crossgen2 does reject one, your publish fails with an error that names a method in it. Leave that
one assembly out of ReadyToRun compilation; it is still JIT compiled at runtime and works as before:

```xml
<ItemGroup>
  <!-- Leave one assembly out of ReadyToRun if crossgen2 fails on it -->
  <PublishReadyToRunExclude Include="Polecat.dll" />
</ItemGroup>
```

Polecat has no runtime code generation, so there is no generated-code switch to set. The JasperFx.Events source
generator's output, such as aggregate evolvers, compiles as part of **your** project, so your project's compiler
settings decide whether that code uses runtime-async.

To build Polecat from source without runtime-async, opt out with a build property:

```bash
dotnet build -p:PolecatRuntimeAsync=false
```

Changing the switch does not trigger a recompile; clean `bin/` and `obj/` first. It only affects the `net11.0` build:
the .NET 10 runtime cannot load runtime-async code.

## Upgrading to 6.0: `ISerializer` gains UTF-8 byte-path overloads

`Polecat.Serialization.ISerializer` has three new members
([#801](https://github.com/JasperFx/polecat/issues/801)), so serialization can skip the intermediate
`string`:

```cs
T FromJson<T>(ReadOnlySpan<byte> utf8Json);
object FromJson(Type type, ReadOnlySpan<byte> utf8Json);
void ToJson(object document, IBufferWriter<byte> writer);
```

All three are **default interface members**, so an existing custom `ISerializer` still compiles and keeps
working: the defaults decode or encode through the `string` members you already implement. Override them
only to avoid the string allocation. The built-in `Serializer` overrides all three and hands the bytes to
System.Text.Json directly.

`StreamMany` and `StreamAggregate` in `Polecat.AspNetCore` write to `Response.BodyWriter` through the
`IBufferWriter<byte>` overload of the store's serializer; `StreamOne` sends the stored JSON. A custom
serializer that formats differently on its two paths would show the difference there, so keep the string
and byte forms equivalent. Until [#1236](https://github.com/JasperFx/polecat/issues/1236), `StreamMany`,
`StreamAggregate`, `StreamEventState` and `StreamEvents` serialized with `System.Text.Json`'s defaults
and wrote PascalCase. They now follow the store's casing, camelCase by default (see
[JSON casing](./documents/aspnetcore.md#json-casing)).

`StreamMany` no longer materializes a list first. It reads through the new
[`ToAsyncEnumerable()`](./documents/querying/linq/#streaming-results), which hands a query's rows out as
they are read, and writes each one to the response as it arrives. The body is the same JSON, sent
chunked. A query that fails still fails before anything is written; a failure part-way through the rows
now cuts the response short instead of failing it whole.

Two things stay on `string`, because SqlClient can't do better against a native `json` column
([#801](https://github.com/JasperFx/polecat/issues/801)). Reading one as a `Stream` or as bytes is
refused or mangles non-ASCII text, and a UTF-8 byte parameter is refused as an operand type clash.
Polecat reads and writes `json` as text until SqlClient offers a byte path.

## Upgrading to 6.0: dirty tracking semantics

**Nothing changes.** Polecat has never had dirty tracking, and 6.0 does not add it. Sessions are
lightweight (no tracking) or identity-map only. A document loaded through either one and then mutated is
**not** persisted by `SaveChangesAsync()`; call `Store`, `Update` or `Insert`. If you are porting code
from Marten, which tracks changes in its dirty-tracked session type, that is the difference to look for.

## Upgrading to 6.0: union types (.NET 11 only)

On `net11.0`, with C# 15 unions, Polecat supports union-typed document members and events
([#808](https://github.com/JasperFx/polecat/issues/808)):

- Events: a union-typed event is unwrapped to its active case when appended, and each case is registered
  as an event type.
- LINQ over a union-typed document member goes through the union's `Value`: a type test
  (`x.Payment.Value is Card`), case access (`((Card)x.Payment.Value).Last4`, `(x.Payment.Value as Cash).Amount`,
  `(int)x.Code.Value`) and null tests are translated. The compiler refuses a union pattern in an expression
  tree, which is why the query reaches through `Value`.
- Polecat refuses with `BadLinqExpressionException`, rather than guessing, a type no case is, cases the
  stored JSON can't tell apart (identical shapes, one JSON kind twice, or cases told apart only by
  nullable properties), a nested union case, a union compared to a value or ordered or grouped by, and a
  type test on anything but a union's `Value`.

On `net10.0` no type is a union, so none of this applies and nothing changes for existing code.

## Upgrading to 6.0: defaults that changed with Marten 10

Polecat 6 takes the default changes Marten 10 made ([polecat#1032](https://github.com/JasperFx/polecat/issues/1032),
[marten#5812](https://github.com/JasperFx/marten/issues/5812)), as Marten 10 finally decided them before its release
([polecat#1134](https://github.com/JasperFx/polecat/issues/1134),
[marten#6144](https://github.com/JasperFx/marten/issues/6144)): three of them went back to being opt-in, and are
described [below](#event-and-document-metadata-and-tenant-leading-indexes-stay-opt-in). Each default in the table can
be turned back off on its own, or all of them at once, to upgrade with no change in behavior and take the new defaults
later:

<!-- snippet: sample_polecat_restore_v5_defaults -->
<a id='snippet-sample_polecat_restore_v5_defaults'></a>
```cs
// Upgrade with the Polecat 5 defaults, then take the new ones one at a time
options.RestoreV5Defaults();
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/Configuration/polecat_6_default_tests.cs#L120-L123' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_restore_v5_defaults' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

**Inline projections now run their side effects.** `EnableSideEffectsOnInlineProjections` is on by default, so
an application with `RaiseSideEffects()` on an inline projection starts running it inside every `SaveChangesAsync()`
that touches the projection, in the same transaction: messages it publishes go to the configured `MessageOutbox`, and
a `slice.AppendEvent(...)` from an inline projection, which is not supported, now throws where it was ignored. The store
logs a warning when it is built, naming each `Inline` projection that overrides `RaiseSideEffects()`. Check every one
before upgrading, or set `opts.Events.EnableSideEffectsOnInlineProjections = false`. See
[side effects in inline projections](/events/projections/side-effects#side-effects-in-inline-projections) for what it
costs and what it buys.

| Setting | 5.x | 6.0 | Schema effect | To keep 5.x's behavior |
| :--- | :--- | :--- | :--- | :--- |
| `Events.EnableExtendedProgressionTracking`: the daemon writes `heartbeat`, `agent_status`, `pause_reason`, `running_on_node`, the `failure_*` columns and `parked_count` on `pc_event_progression` | off | on | Adds those nullable columns to `pc_event_progression`, whatever the flag says. See below | `opts.Events.EnableExtendedProgressionTracking = false` |
| `OpenTelemetry.EventCountersEnabled` (the `polecat.event.append` counter) | off | on | None. Without a listener on the meter it costs nothing | `opts.OpenTelemetry.EventCountersEnabled = false` |
| `AllowOutOfOrderMetadataProperties` on the default serializer | off | on | None | `opts.RestoreV5Defaults()`, or your own options through `ConfigureSerialization(JsonSerializerOptions, ...)` |
| `Events.EnableSideEffectsOnInlineProjections` | off | on, with a startup warning per `Inline` projection that overrides `RaiseSideEffects()` | None. **See the callout above** | `opts.Events.EnableSideEffectsOnInlineProjections = false` |
| `Projections.Errors.ApplyErrors` and `SerializationErrors`: what an async projection does when it fails on an event | skip | park the failing identity, or pause where a projection can't park. See below | Adds `pc_parked_identities` (`Events.EnableParkedIdentities`), and a `pc_slice_index_*` table for each projection that calls `UseSliceIndex()` | `opts.Projections.Errors.SkipApplyErrors = true` and `SkipSerializationErrors = true`; `opts.Events.EnableParkedIdentities = false` leaves the table out |
| Transient failures while the async daemon builds a projection batch: a connection pool timeout, a deadlock, a dropped connection | the shard paused, except several slices failing together under skip, which were built again without limit | the batch is built again up to 3 times with a short backoff, under every error setting, then the shard pauses with `ShardFailure.IsTransient = true`. See JasperFx's [Key Changes in 3.11.0](https://shared-libs.jasperfx.net/migration-guide#key-changes-in-3-11-0) and [the async daemon's pipeline](/configuration/retries#the-async-daemon-s-pipeline) | None | `opts.ConfigureDaemonPolly(_ => { })` pauses on the first transient failure. To add to the default rather than replace it, end the builder with the public `AddPolecatDaemonDefaults()` ([#1111](https://github.com/JasperFx/polecat/issues/1111)) |
| `Events.EnableHighWaterSkipTracking` (6.0 and 6.1: `Events.EnableLateEventDetection`): the daemon records the ranges its high water mark skips. Recovering events that commit late in them is opt-in since 6.2. See [below](#upgrading-to-6-0-skipped-high-water-ranges-are-recorded-and-late-events-are-recovered) | off (not available) | on | Adds `pc_high_water_skips` and `pc_high_water_late_events` | `opts.Events.EnableHighWaterSkipTracking = false` |
| `Events.EnableEventRangeMarks`. See [below](#upgrading-to-6-0-a-table-for-the-event-range-marks) | off (not available) | on | Adds `pc_event_range_marks` | `opts.Events.EnableEventRangeMarks = false` |
| `Events.EnableProjectionFloors`. See [below](#upgrading-to-6-0-projection-start-floors-are-on-by-default) | off | on | Adds `pc_event_projection_floors` | `opts.Events.EnableProjectionFloors = false` |
| `GateSideEffectsBehindPriorVersion` on every projection (from JasperFx 3.0). See [below](#upgrading-to-6-0-gatesideeffectsbehindpriorversion-is-on-by-default) | off | on | None | `Options.GateSideEffectsBehindPriorVersion = false` in the projection, or `opts.RestoreV5Defaults()` for every projection |
| `Events.AutoDiscoverTagTypes`: the strong-typed identity of each aggregate projection is registered as a DCB tag type. See [Tag Types from Projection Identities](/events/dcb#tag-type-discovery) | off (not available) | on | Adds a `pc_event_tag_*` table for each aggregate projection keyed by a strong-typed identifier, and with the first one `pc_dcb_tag_version` and its sequence | `opts.Events.AutoDiscoverTagTypes = false` |
| `Events.DcbConflictScope`. See [below](#upgrading-to-6-0-dcb-conflicts-honour-event-types-and-a-check-no-longer-bumps-what-it-read) | `TagValue` | `TagValueAndEventType` | None. The per-event-type versions are rows in `pc_dcb_tag_version` | `opts.Events.DcbConflictScope = DcbConflictScope.TagValue` |

The extended progression columns and the event metadata columns are part of the schema whatever their flags say
([#1116](https://github.com/JasperFx/polecat/issues/1116), as in [marten#5765](https://github.com/JasperFx/marten/issues/5765)).
The flags only decide what Polecat writes and reads. Two applications, or two stores, sharing one schema with
different settings used to drop each other's columns when either one migrated. So every store, whatever its flags and
with or without `RestoreV5Defaults()`, gets the nullable `correlation_id`, `causation_id`, `headers` and `user_name`
columns on `pc_events` and the extended columns on `pc_event_progression` on its next migration, and leaves `NULL` in
the ones its flags turn off. Polecat 5 created the extended columns only with `EnableExtendedProgressionTracking` on,
and the metadata columns only with their flags on. The new columns are added in place by the next schema migration;
apply it (`db-apply`, `db-patch` or `ApplyAllDatabaseChangesOnStartup()`) before 6.0 nodes take traffic.

One more thing about `EnableExtendedProgressionTracking`: in Polecat 5, `AddPolecat()` set it back to `false` on every
store it registered, unless a tool turned it on through `IEventStoreInstrumentation`, so turning it on inside the
`AddPolecat()` lambda did nothing ([#1108](https://github.com/JasperFx/polecat/issues/1108)). 6.0 only applies a value
someone set. If you thought you had it on in 5.x, you probably didn't, and you will now.

The tables Polecat 6 adds (`pc_event_projection_floors`, `pc_event_range_marks`, `pc_parked_identities`,
`pc_high_water_skips` and `pc_high_water_late_events`) still follow their flags. A migration never drops a table it
doesn't know about, so they don't have the problem. Archived-stream partitioning stays conditional too, because it
changes the shape of `pc_events`.

Marten 10 changes that Polecat has nothing to change for:

- **Event skipping in projections and subscriptions.** Polecat has no event skipping.
- **FetchForWriting metrics.** Polecat has no FetchForWriting metrics, only the append counter above.
- **Strict stream identity enforcement.** Archived-stream partitioning never partitions Polecat's `pc_streams`, so its
  key stays `id` (or `tenant_id, id`) and an archived stream's id can't be reused.
- **A sticky connection lifetime option.** Polecat never had one.

### Event and document metadata and tenant-leading indexes stay opt-in {#event-and-document-metadata-and-tenant-leading-indexes-stay-opt-in}

Three defaults that the 6.0 alphas and 6.0.0-rc.1 turned on are opt-in again, as they were in Polecat 5, because
Marten 10 put them back after its release-candidate performance round
([#1134](https://github.com/JasperFx/polecat/issues/1134), [marten#6144](https://github.com/JasperFx/marten/issues/6144)).
Coming from 5.x, nothing changes for any of them. `RestoreV5Defaults()` doesn't touch them, since there is nothing to
restore, so one you turn on before calling it stays on.

| Setting | Default | What turning it on buys | What it costs | To turn it on |
| :--- | :--- | :--- | :--- | :--- |
| Event metadata: correlation id, causation id, headers, user name | off | [CritterWatch](https://critterwatch.jasperfx.net)'s event query filters on correlation id, causation id and user name, and the correlation and causation ids are how a Wolverine conversation links to the events it appended. See [event metadata](/events/metadata#turning-on-optional-metadata) | A bound value per appended event for each one. Marten measured all four as most of its remaining append cost | `opts.Events.EnableAllEventMetadata()`, or `opts.Events.EnableCorrelationId`, `EnableCausationId`, `EnableHeaders` and `EnableUserName` one at a time |
| Document metadata: correlation id, causation id, last modified by, headers | off | CritterWatch's document explorer filters and saved filter watches on `last_modified_by`, `correlation_id` and `causation_id`. See [document metadata](/documents/metadata#metadata-columns) | Four nullable columns on each document table, four more values on every write. Marten measured them as about half its remaining projection rebuild cost | `opts.Policies.EnableDocumentMetadataByDefault = true`, or per type with `Schema.For<T>().Metadata(m => m.CorrelationId.Enabled = true)` |
| `Policies.StartIndexesByTenantId`: non-unique computed indexes on conjoined documents start with `tenant_id` | off | A query in one tenant's session seeks the index on `tenant_id` too. Recommended for a large conjoined table queried tenant by tenant. See [computed indexes](/documents/indexing/computed-indexes#leading-every-index-on-a-conjoined-document-with-tenant-id) | Turning it on drops and recreates each of those indexes; a query across tenants can no longer seek them | `opts.Policies.StartIndexesByTenantId = true` |

The event metadata columns exist whatever the settings say (see above), so turning event metadata on needs no schema
migration. Turning document metadata on adds the columns in place on the next migration, with `NULL` in existing rows.
Apply that migration before nodes with the setting take traffic: a document type that an inline `EventProjection`
stores without declaring it is only migrated on demand after the first save that writes it, and that first save fails
with "Invalid column name 'correlation_id'". A global unique index never gets `tenant_id`, whatever
`StartIndexesByTenantId` says, so it stays unique across tenants.

::: warning If you ran a 6.0 alpha or 6.0.0-rc.1 with the defaults
A database those versions created or migrated has their defaults' schema. On 6.0 from rc.2 on:

- **Event metadata** stops being written. The `pc_events` columns stay, and the values already written stay. To keep
  writing them, call `opts.Events.EnableAllEventMetadata()`.
- **Document metadata** stops being written, and `MetadataForAsync()` stops reading it. The four columns stay on every
  document table: a document table's migration never drops a column it doesn't declare, so nothing is lost, and the
  next migration reports no difference. New rows leave them `NULL`. To keep writing them, set
  `opts.Policies.EnableDocumentMetadataByDefault = true`. To get rid of them, drop them yourself.
- **Tenant-leading indexes** are rebuilt without `tenant_id` by the next schema migration, which takes as long as
  building each index did. To keep them as they are, set `opts.Policies.StartIndexesByTenantId = true`. Otherwise run
  that migration through `db-patch` in a maintenance window on a large table.
:::

### Archived-stream partitioning stays opt-in {#archived-stream-partitioning-is-opt-in}

`opts.EventGraph.UseArchivedStreamPartitioning` is off by default, as it was in Polecat 5, and as in Marten 10
([Hot/Cold Storage Partitioning](/events/archiving#hot-cold-storage-partitioning)). The 6.0 alphas turned it on by
default. That was reversed before 6.0.0-rc.1 because partitioning costs something on every write, which only pays off
for a system that archives streams. Polecat's cost has not been measured on its own yet; Marten measured a cost of
the same kind on PostgreSQL ([Marten's numbers](https://martendb.io/events/archiving#what-it-costs)). Measure your own
workload.

**If your system archives whole streams that are rarely read afterward (closed accounts, completed orders, finished
workflows), we strongly recommend turning it on.** `pc_events` is then partitioned on `is_archived`, so archived
events sit in their own partition and the active one stays the size of your live data:

```cs
opts.EventGraph.UseArchivedStreamPartitioning = true;
```

What changed in 6.0 is turning it on for a store that already has events
([#1041](https://github.com/JasperFx/polecat/issues/1041)). The first schema migration after you turn it on moves
`pc_events` onto the partition scheme in place: it rebuilds the table's clustered primary key as
`(seq_id, is_archived)` on the scheme, which moves every row, and archived streams' events land in the archived
partition. Nothing is dropped or copied into another table, under `AutoCreate.CreateOrUpdate` or `AutoCreate.All`,
and `db-patch` writes the same script. Each tag table gets an `is_archived` column in its primary key and loses its
foreign key to `pc_events`. Before #1041, turning it on for a store with events threw under `CreateOrUpdate` and dropped
`pc_events` under `AutoCreate.All`.

**That migration rewrites the whole of `pc_events`, twice over** (dropping the old clustered key makes it a heap, and
the new key rebuilds it), so it takes time and transaction log space in proportion to the table. On a large store:

- run it through `db-patch` in a maintenance window rather than on the first node to start, and size the log for it;
- or raise `Command Timeout` in the connection string first, because a rebuild that outlasts it fails the startup
  migration. A migration cut off part way through finishes on the next run.

Turning it off on a store that is already partitioned moves the table back off the scheme, which is the same
rewrite. `UseTenantPartitionedEvents` takes the table's one partition scheme for itself, so setting both is refused.

::: warning If you ran a 6.0 alpha with the default
A database created or migrated by a Polecat 6.0 alpha with the default settings already has `pc_events` on the
partition scheme. Set `opts.EventGraph.UseArchivedStreamPartitioning = true` to keep it there. Otherwise the next
schema migration moves `pc_events` back off the scheme, rewriting the table as described above.
:::

### Partition functions and schemes carry the schema in their names {#partition-objects-carry-the-schema}

A SQL Server partition function and partition scheme belong to the database, not to a schema. Before 6.0, Weasel named
them after the table and column alone, for example `pf_pc_events_tenant_ordinal`. So two Polecat stores in different
schemas of one database put their tables on the **same** function. With per-tenant partitioning, each store keeps its
own tenant registry and ordinals, so one store's `RemovePolecatManagedTenantsAsync` could merge away a boundary the other
store's tables still used. RANGE-partitioned documents with different boundaries collided the same way.

Weasel 10.0 ([weasel#920](https://github.com/JasperFx/weasel/issues/920),
[#1140](https://github.com/JasperFx/polecat/issues/1140)) puts the schema in the name:
`pf_{schema}_{table}_{column}` and `ps_{schema}_{table}_{column}`.

- **A table partitioned for the first time on 6.0** gets objects of its own.
- **A table already partitioned before 6.0** keeps the objects it is on. Nothing is renamed, dropped or rebuilt
  on upgrade, and every `SPLIT`, `MERGE` and `NEXT USED` targets the function the table is actually bound to.
- **If two schemas' tables still share a function**, Weasel's managed partition strategies log a warning once per
  function. To find such functions, call `SqlServerPartitionObjects.FindSharedAcrossSchemasAsync`. To move a table onto
  objects of its own, see Weasel's
  [Partition Function and Scheme Names](https://weasel.jasperfx.net/sqlserver/partitioning#partition-function-and-scheme-names).

A raw query that names a partition function, for example `$PARTITION.pf_pc_events_tenant_ordinal(...)`, has to use the
new name for a table partitioned on 6.0.

Polecat also serializes partition DDL across every store in a database
([#1136](https://github.com/JasperFx/polecat/issues/1136)). A store that declares a partitioned table takes a
database-wide app lock, `polecat:migrate:partition-objects`, after its own schema's migration lock. Two stores
provisioning at once therefore can't drop or half-create each other's objects, which still matters for a table that
is on a shared, pre-6.0 function.

## Upgrading to 6.0: skipped high water ranges are recorded, and late events are recovered

The async daemon now records every sequence range its high water mark skips in a new table, `pc_high_water_skips`
(keyed by the ending sequence and the tenant, with the reason, the sequence numbers that were missing, and when it
stopped checking them), and checks those numbers for events that commit late. One that turns up is recorded in
another new table, `pc_high_water_late_events`, logged, counted in the `polecat.daemon.late_events` metric, and its
stream is rebuilt in async single-stream projections ([details](/events/projections/async-daemon#events-that-commit-late),
[#1054](https://github.com/JasperFx/polecat/issues/1054), ported from
[marten#6007](https://github.com/JasperFx/marten/issues/6007)).

- **Schema effect.** The two tables are added by the next schema migration. Nothing existing changes.
- **Opting out.** `opts.Events.EnableHighWaterSkipTracking = false`, or `RestoreV5Defaults()`, turns it off and leaves
  the tables out.
- An operator's `AdvanceHighWaterMarkToLatestAsync()` records its skip too, with the reason `Manual`.

**Changed in 6.2** ([#1226](https://github.com/JasperFx/polecat/issues/1226), parity with
[marten#6309](https://github.com/JasperFx/marten/issues/6309) and [marten#6312](https://github.com/JasperFx/marten/issues/6312)):

- **Late event detection is off by default.** Skips are still recorded. Turn detection back on with
  `opts.Projections.EnableLateEventDetection = true`. While it is off, stream compaction no longer waits on open skips,
  because nothing would ever close them. When it is on, only the node running the database's lead shard probes, the
  probe reads `pc_events` only while an open skip has gaps and seeks it once per gap, and databases probe at different
  places in the interval.
- `opts.Events.EnableLateEventDetection` is obsolete. Setting it sets both `Events.EnableHighWaterSkipTracking` and
  `Projections.EnableLateEventDetection`.
- **Retention.** Rows of `pc_high_water_skips` and `pc_high_water_late_events` are deleted after
  `opts.Projections.HighWaterSkipRetention` (7 days by default) by the node running the lead shard. Set it to null to
  keep every row.
- **Schema effect.** `pc_high_water_skips` gets a filtered index on its open skips, `ix_pc_high_water_skips_open`. An
  additive change.

## Upgrading to 6.0: a table for the event-range marks

Polecat 6 adds `pc_event_range_marks`, where a stored-event rewrite run as a Wolverine job keeps its ceiling and its
cursor ([jasperfx#1215](https://github.com/JasperFx/jasperfx/issues/1215),
[details](/events/rewriting#running-a-rewrite-as-a-wolverine-job)). Projection backfills will keep theirs there too.
No cleaning or rebuild touches it.

- **Schema effect.** The table is added by the next schema migration. Nothing existing changes.
- **Opting out.** `opts.Events.EnableEventRangeMarks = false`, or `RestoreV5Defaults()`, leaves the table out. The
  store then refuses rewrite jobs; `Advanced.RewriteStoredEventsAsync()` works either way.

## Upgrading to 6.0: projection start floors are on by default

The `pc_event_projection_floors` table that `SubscribeFromFirstRun()` and `SetProjectionFloorAsync()` need is now
part of every store, as it is in Marten 10, so `opts.Events.EnableProjectionFloors` defaults to `true`
([details](/events/projections/async-daemon#start-floors), [#1032](https://github.com/JasperFx/polecat/issues/1032)).

- **Schema effect.** The table is added by the next schema migration. Nothing existing changes.
- **Opting out.** `opts.Events.EnableProjectionFloors = false`, or `RestoreV5Defaults()`, leaves the table out. The
  floor writes then throw `NotSupportedException`, and every projection starts with no floor.

## Upgrading to 6.0: a failing projection identity parks, or the shard pauses

Polecat 5 skipped an event that an async projection failed on, and the event was lost to that projection. Polecat 6
parks the identity that failed instead: its events are held back, everything else carries on, and you replay or
discard it later ([#1053](https://github.com/JasperFx/polecat/issues/1053), ported from
[marten#6003](https://github.com/JasperFx/marten/issues/6003)). How it works is in the JasperFx docs on
[parked identities](https://shared-libs.jasperfx.net/events/parked-identities), and the Polecat side in
[Parking a Failing Identity](/events/projections/async-daemon#parking-a-failing-identity).

- **Behavior change.** A projection that can't park **pauses** its shard on a failing event instead of skipping it:
  event projections, flat table projections, composite projections, and multi-stream projections grouped by
  `Identity`/`Identities` delegates or custom grouping. To make a multi-stream projection park, group it with
  `IdentityFromStream<TEvent>()` or `IdentityFromTag<TTag>()`, or turn on its slice index with
  `Options.UseSliceIndex()`. The daemon logs how each projection finds one identity's events when it starts.
- **Schema effect.** `pc_parked_identities` is added by the next schema migration, plus one `pc_slice_index_*` table
  for each projection that opts into the slice index. Nothing existing changes.
- **Opting out.** `opts.Projections.Errors.SkipApplyErrors = true` and `SkipSerializationErrors = true` skip as 5.x did.
  `opts.Events.EnableParkedIdentities = false` leaves the table out, and then `Park` means pause. `RestoreV5Defaults()`
  does all of it.
- **Seeing what's parked.** `projections parked` on the command line lists, replays and discards parked identities
  ([#1105](https://github.com/JasperFx/polecat/issues/1105)), with the stream's natural key in a "Natural Key" column
  when the aggregate has one ([#1117](https://github.com/JasperFx/polecat/issues/1117)). The new
  `AddPolecatParkedIdentitiesHealthCheck()` in `Polecat.AspNetCore` is Degraded while anything is parked, lists up
  to 10 parked identities per projection, and is Unhealthy while a shard is paused at the parking cap
  ([details](/events/projections/async-daemon#parked-identities-health-check)).
- **Logging under Wolverine.** A daemon built without a logger, which is how Wolverine's managed projection
  distribution builds them, now logs through the host's `ILoggerFactory`
  ([#1109](https://github.com/JasperFx/polecat/issues/1109)). Before, it logged nothing, so a park, the parking cap
  and the identity access line at startup went unseen. Expect those lines in your logs now.

## Upgrading to 6.0: a projection's `IncludeArchivedEvents` reaches the async daemon

A projection or subscription that sets `IncludeArchivedEvents = true` now reads archived events in its running shard
and in a full rebuild, as it does in Marten ([#1065](https://github.com/JasperFx/polecat/issues/1065)). Before 6.0 the
daemon left archived events out of every shard whatever the flag said, and only `RebuildSingleStreamAsync()` honoured
it, so the two could fold one stream differently. If you set the flag, expect archived streams' events to show up in
that projection's documents after its next rebuild, and whenever its running shard reaches events that were already
archived. Without the flag nothing changes. There is no schema effect.

## Upgrading to 6.0: `GateSideEffectsBehindPriorVersion` is on by default

As of JasperFx 3.0 ([jasperfx#1075](https://github.com/JasperFx/jasperfx/issues/1075)),
`Options.GateSideEffectsBehindPriorVersion` defaults to **`true`** for every projection, where it was
`false` before. See [blue/green projection deploys](/events/projections/async-daemon) for the mechanism.

- **What changes.** When a projection with `Version > 1` starts behind a prior version's persisted
  progression, the daemon first replays up to the prior version's mark with side effects suppressed, and
  only emits them past that mark. Previously the new version replayed the whole history and re-fired every
  side effect. A version-1 projection behaves exactly as before.
- **Schema effect.** None. The gate reads progression rows Polecat already writes to `pc_event_progression`;
  nothing is added or migrated.
- **Cost.** A new projection version's warm-up is a rebuild-mode replay to the prior mark, so a large
  history takes the time it always took, minus the side effects.
- **Opting out.** Set it back in the projection's constructor:

```cs
public TripProjection()
{
    Version = 3;
    Options.GateSideEffectsBehindPriorVersion = false; // re-fire side effects on replay, as before 6.0
}
```

The docs at [side effects](/events/projections/side-effects) and [the async daemon](/events/projections/async-daemon)
still describe the gate as opt-in; read them as "on unless you set it to `false`".

## Upgrading to 6.0: a projection above version 1 gets its own document table

A new version of a projection used to write into the same `pc_doc_{type}` table as the version before it, so a
blue/green bump applied every event a second time on top of the old version's documents. 6.0 names the tables the
way Marten does ([#1089](https://github.com/JasperFx/polecat/issues/1089)):

| | 5.x | 6.0 |
| :--- | :--- | :--- |
| Document table of a single stream or multi stream projection at `Version = 3` | `pc_doc_trip` | `pc_doc_trip_3` |
| Document table at `Version = 1` (the default) | `pc_doc_trip` | `pc_doc_trip` (unchanged) |
| `Version` of a composite projection's member | its own | the composite's, unless the composite [keeps its unchanged members](/events/projections/composite#keeping-members-that-didn-t-change) |

- **What to do.** If a projection is above version 1 today, 6.0 creates its new table empty while its progression row
  says it is caught up. Rebuild that projection once after upgrading. The same goes for a composite whose members set
  a `Version` of their own: they now run under the composite's version, so rebuild the composite.
- **Schema effect.** The versioned tables are added by the next schema migration. The old `pc_doc_{type}` table is
  left where it is; drop it yourself once nothing reads it.
- **Version 1 projections** see no change.
- **`Options.SubscribeFromPriorVersionMark()` is refused above version 1.** It starts a new version where the prior one
  left off and leaves the earlier events to a backfill, which Polecat doesn't run yet
  ([#1055](https://github.com/JasperFx/polecat/issues/1055)), so the new, empty table would never get them. On an async
  single stream or multi stream projection whose `Version` is above 1, or a composite at such a version whose aggregate
  members are above version 1, the store throws `InvalidProjectionException` when it is built
  ([#1153](https://github.com/JasperFx/polecat/issues/1153), as Marten 10 does). Leave the option off and let the new
  version catch up over the whole event history.

## Upgrading to 6.0: DCB conflicts honour event types, and a check no longer bumps what it read

Two changes to `FetchForWritingByTags` ([polecat#972](https://github.com/JasperFx/polecat/issues/972),
[polecat#973](https://github.com/JasperFx/polecat/issues/973), ported from Marten's
[marten#5887](https://github.com/JasperFx/marten/issues/5887)). Both make fewer saves fail, and neither makes
a save that should fail succeed.

- **Reading a tag no longer writes it.** A boundary's save used to move the version of every tag it read, so
  two boundaries over one tag value always conflicted, even when neither appended anything the other's query
  matches. Now only the tags on appended events move a version. This needs no configuration and is safe in a
  rolling upgrade.
- **An event of a type the query does not select is no longer a conflict.** The new
  `opts.Events.DcbConflictScope` defaults to `DcbConflictScope.TagValueAndEventType`, which keeps a version
  per (tag value, event type) as well as per tag value. Under it a condition naming event types (for example
  `AndEventsOfType<...>()`) conflicts only with appended events of those types. `DcbConflictScope.TagValue`
  is what 5.x did.

`AssignTagWhere` now moves the version of the tag it assigns, creating its row if there isn't one, as archiving and
un-archiving already did ([#1070](https://github.com/JasperFx/polecat/issues/1070), the port of
[marten#6078](https://github.com/JasperFx/marten/issues/6078)). A boundary that read that tag before the assignment now
fails its save with `DcbConcurrencyException`. An assignment that matches no event writes nothing.

**The second change needs care in a rolling upgrade.** A 6.0 node checking per-event-type versions can't see
tagged appends from a 5.x node, which doesn't maintain them, so a conflict between the two can be missed.
Choose one:

1. Stop every node that appends tagged events, then start 6.0.
2. Deploy 6.0 with `opts.Events.DcbConflictScope = DcbConflictScope.TagValueRecordingEventTypes`. It checks
   exactly as 5.x did and maintains the new versions. Once no 5.x node is left, remove the setting.

To keep 5.x's behaviour altogether, set `DcbConflictScope.TagValue`.

There is no schema change. The per-event-type versions are rows in the existing `pc_dcb_tag_version`, keyed
`{tag suffix}:{event type name}`. That key has to fit the 250-character `tag_table` column, and an append
whose key wouldn't is refused with a message saying so. The table grows by about one row per (tag value,
event type) pair ever appended; see the [DCB docs](/events/dcb#conflict-scope-event-types-count).

## Upgrading to 6.0: storage for rebuilding a projection by identity

Polecat 6.0 adds two tables and two columns to the event store's schema
([#1167](https://github.com/JasperFx/polecat/issues/1167)). They are the storage for a rebuild that works one
stream at a time and can resume after a crash (jasperfx#1321). They ship with the major so that the schema
change doesn't arrive in a minor. **Nothing writes them yet**; the rebuild that uses them comes in a later
release.

- `pc_rebuild_plan`: one row per shard (and tenant) being rebuilt, keyed by `(shard_name, tenant_id)`.
- `pc_rebuild_queue`: the streams still to rebuild, keyed by `(shard_name, tenant_id, ordinal)`.
- `pc_event_progression` gains `mode` (`varchar(20)`, nullable, default `'none'`) and `rebuild_threshold`
  (`bigint`, nullable, default `0`), the same shape as Marten's `mt_event_progression` and Fisher's.

They're created whatever the configuration, `RestoreV5Defaults()` included, and are empty on a store that
never rebuilds by identity. The usual schema migration adds them to an existing database, and adds the two
columns `WITH VALUES`, so the progression rows you already have read `'none'` and `0` rather than NULL. Under
`AutoCreate.None`, apply the schema change (`ApplyAllConfiguredChangesToDatabaseAsync()` or the script from
`db-patch`) before starting 6.0. The shape matches Marten 10's `mt_rebuild_plan` / `mt_rebuild_queue` and
Fisher 2's.

## Upgrading to 6.0: a lost DCB boundary is one exception that says where it moved

When a save loses a DCB boundary, the `DcbConcurrencyException` now carries `ConflictingSequence`,
`ConflictingEventType` and `ConflictingTags` (JasperFx 3.20, [#1165](https://github.com/JasperFx/polecat/issues/1165)),
and its message names them:

```text
DCB consistency violation: an event matching CourseId { Value = 7f3c... } (student_enrolled, sequence 1042) was appended after sequence 1038
```

Two things change for code that catches it:

- **A boundary that lost on several of its tags throws one exception.** Polecat used to throw one
  `DcbConcurrencyException` per tag row that moved, so a boundary over a student OR a course whose student
  and course had both moved threw an `AggregateException` of two exceptions for one boundary. It now throws
  a single `DcbConcurrencyException` naming both tags in `ConflictingTags`. An `AggregateException` still
  means several *boundaries* lost in one save.
- **The message text changed** from "new events matching the tag query were appended after sequence N" to
  the form above. Code that matched on the old text should use the properties instead.

The details are read only on the failure path, inside the transaction that lost, so a successful save costs
nothing more. See [where the boundary moved](/events/dcb#where-the-boundary-moved).

## Upgrading to 6.0: a tag of an unregistered type is refused, and the shared DCB tag sources

Polecat now applies an event's DCB tags through JasperFx's shared `EventRegistry.ApplyEventTags` (JasperFx 3.21,
[#1179](https://github.com/JasperFx/polecat/issues/1179)), the same code Marten 10 and Fisher 2 use. That brings
[tag rules](/events/dcb#tag-rules) (`opts.Events.TagWith<TEvent>()` and `TagEventsBy()`) and
[`[DcbTag]` members](/events/dcb#dcb-tag-attribute) to Polecat, and changes one thing for existing code:

- **`WithTag()` with a tag type you never registered throws** when the event is appended. Polecat 5 saved the event and
  dropped the tag, because it had no table to put it in, so a tag query or an `IdentityFromTag()` projection quietly
  missed the event. Register the tag type with `RegisterTagType()`.

A multi-stream projection that groups with `IdentityFromTag<TTag>()` over an unregistered `TTag` is refused at startup
with an `InvalidProjectionException`.

Also new in 6.0: the read-only tag queries (`QueryByTagsAsync()`, `EventsExistAsync()` and `AggregateByTagsAsync()`)
work through a plain `IQuerySession`, and Polecat's own exceptions end with a link to their page in the
[error reference](/errors/) ([#1181](https://github.com/JasperFx/polecat/issues/1181)). Tests that compare a whole
exception message should expect the last line, `See https://...`, or use `ShouldContain`.

## Upgrading to 6.0: Aspire and the `SqlConnection` in DI

New in 6.0, and nothing breaks: a connection string set on `StoreOptions` works exactly as before
([#810](https://github.com/JasperFx/polecat/issues/810)).

Aspire's `AddSqlServerClient("db")` registers a `SqlConnection` in DI. Polecat can now take its
connection string from that registration, so you no longer have to read it out of configuration and
pass it in yourself:

```cs
builder.AddSqlServerClient("db");

builder.Services.AddPolecat(opts => { /* no connection string */ })
    .UseSqlConnectionFromServices();   // UseSqlConnectionFromServices("key") for AddKeyedSqlServerClient
```

- `UseSqlConnectionFromServices()` resolves the connection in a scope when the store is built. It only
  reads the connection: it never opens or disposes it. The string it reads replaces any
  `ConnectionString` set in the `AddPolecat` lambda.
- `opts.Connection(SqlConnection)` does the same from inside the configuration lambda, for a connection you
  already hold.
- **There is no `DbDataSource` overload.** Microsoft.Data.SqlClient has no public `DbDataSource`, so the
  connection string is what is shared. Polecat opens its own pooled connections from it.
- **The string has to be able to log in by itself, and Polecat refuses a connection whose string can't.**
  `Connection(SqlConnection)` and `UseSqlConnectionFromServices()` throw an `ArgumentException` when the store
  is configured, rather than letting it come up and fail its first query with `Login failed`:
  - **A connection that has already been opened.** SqlClient removes the password from
    `SqlConnection.ConnectionString` on the first open unless the string says `Persist Security Info=True`.
    Aspire's registration is a fresh, unopened connection, so it is not affected; a connection you opened
    yourself, or a singleton something else opened first, is.
  - **A connection authenticated by a `SqlCredential`, `AccessToken` or `AccessTokenCallback`.** Those live on
    the connection object, never in the string, and every connection Polecat opens (and every one Weasel
    opens for migrations) is built from the string alone. Polecat does not carry them across.

  What works: SQL logins whose password is still in the string (an unopened connection, or
  `Persist Security Info=True`), `Integrated Security=True`, and the `Authentication=Active Directory …` modes
  that acquire their own token from the string (`Default`, `Managed Identity`, `Workload Identity`,
  `Interactive`, …), which is how Aspire's Azure SQL integration connects. For anything else, pass the
  connection string itself with `opts.Connection(string)`. This is the same failure Marten hit with an
  `NpgsqlDataSource` ([marten#5898](https://github.com/JasperFx/marten/issues/5898)), from a different cause.

See [the `StoreOptions` page](./configuration/storeoptions.md#connection-from-the-container-aspire-addsqlserverclient)
for the setup, and the OpenTelemetry and health check wiring that goes with it under Aspire.

## Upgrading to 6.0: there is no pre-generated code path, and nothing to opt into

Polecat 6.0 has no runtime code generation and no pre-generated code to load. The decision recorded in
[#805](https://github.com/JasperFx/polecat/issues/805) is that there is nothing to build:

- The `Polecat.CodeGeneration` package was [removed in 4.8.0](#removed-the-polecat-codegeneration-package-and-document-4-8-0);
  its generator was never wired into the runtime. Do not reference it.
- Document and event storage run on the shared closed-shape runtime (`Weasel.Storage`), constructed
  directly, not compiled. Polecat does not reference `JasperFx.RuntimeCompiler`, and there is no
  `TypeLoadMode` to set or `codegen write` step to run.
- Aggregate evolution uses JasperFx's compile-time source generator, which needs `partial` types and
  public `Apply`/`Create` methods (see the 4.0.0 notes below).
- Applications that publish with Native AOT follow [the AOT consumer contract](./configuration/native-aot.md).

## Upgrading to 6.0: event store and LINQ exceptions are the JasperFx types

Polecat 6.0 throws the shared JasperFx exception types directly ([#944](https://github.com/JasperFx/polecat/issues/944)).
The Polecat subclasses that only existed to keep the old names are deleted, so a `catch` naming one of
them no longer compiles. Catch the JasperFx type instead; it is the type 5.x was already throwing
underneath, and it carries the same members, so nothing else changes:

| Removed in 6.0 | Catch instead |
|---|---|
| `Polecat.Exceptions.StreamLockedException` | `JasperFx.Events.StreamLockedException` |
| `Polecat.Exceptions.ExistingStreamIdCollisionException` | `JasperFx.Events.ExistingStreamIdCollisionException` |
| `Polecat.Exceptions.NonExistentStreamException` | `JasperFx.Events.NonExistentStreamException` |
| `Polecat.Exceptions.UnknownEventTypeException` | `JasperFx.Events.UnknownEventTypeException` |
| `Polecat.Exceptions.EventDeserializationFailureException` | `JasperFx.Events.EventDeserializationFailureException` |
| `Polecat.Exceptions.DefaultTenantUsageDisabledException` | `JasperFx.Events.DefaultTenantUsageDisabledException` |
| `Polecat.Exceptions.ArchivedStreamException` | `JasperFx.Events.ArchivedStreamException` |
| `Polecat.Linq.BadLinqExpressionException` | `JasperFx.BadLinqExpressionException` |
| `Polecat.Exceptions.InvalidStreamException` (obsolete since 5.x, never thrown) | `JasperFx.Events.ArchivedStreamException` |

A Wolverine policy such as `OnException<JasperFx.Events.StreamLockedException>()` already matched
and is unaffected.

## Upgrading to 6.0: `IPagedList<T>` and `PagedList<T>` moved to `JasperFx.Pagination`

`Polecat.Pagination.IPagedList<T>` and `Polecat.Pagination.PagedList<T>` are deleted. Polecat 6.0 uses
the shared JasperFx types, which Fisher uses too ([#807](https://github.com/JasperFx/polecat/issues/807),
jasperfx#1054). The interface has the same members, so in most code only the `using` changes:

| Removed in 6.0 | Use instead |
|---|---|
| `Polecat.Pagination.IPagedList<T>` | `JasperFx.Pagination.IPagedList<T>` |
| `Polecat.Pagination.PagedList<T>` | `JasperFx.Pagination.PagedList<T>` |

`ToPagedListAsync` stays where it was, in `Polecat.Pagination.PagedListExtensions`, and now returns the
JasperFx interface. A file that calls it and also names the type needs both directives:

```csharp
using JasperFx.Pagination;   // IPagedList<T>
using Polecat.Pagination;    // ToPagedListAsync
```

Two values change, and both are only for edge cases:

- **An empty page reports `FirstItemOnPage` and `LastItemOnPage` as `0`.** These are now counted from
  the items actually on the page. In 5.x they were computed from the page number. So asking for page 3
  of 15 items at 10 per page reported `FirstItemOnPage = 21` and `LastItemOnPage = 15`, which are
  positions that do not exist. A pager that hides its "showing X to Y" line when the page is empty is
  unaffected. One that printed those numbers will now print `0`.
- **A page size of zero gives `PageCount = 0`.** 5.x divided by it.

Paging by cursor is unaffected: continuation cursors are encoded through JasperFx's `CursorCodec` now,
but the bytes are the same, so a cursor a client already holds stays valid across the upgrade.

## Upgrading to 6.0: stream lifecycle members come from `IEventStoreOperations`

`Polecat.Events.IEventOperations` no longer declares its own copies of these members. They come only
from the shared `JasperFx.Events.IEventStoreOperations` that it inherits:

| Member | On the shared interface since |
|---|---|
| `UnArchiveStream(Guid)` / `UnArchiveStream(string)` | JasperFx/marten#5476 (jasperfx#1186) |
| `TombstoneStream(Guid)` / `TombstoneStream(string)` | jasperfx#1014 |
| `CompactStreamAsync<T>(Guid, …)` / `CompactStreamAsync<T>(string, …)` | jasperfx#635 |

The signatures, defaults and behaviour are unchanged, so **source** compiles as before:
`session.Events.UnArchiveStream(id)` binds to the inherited member. 5.x re-declared them with `new`
only for **binary** compatibility ([#774](https://github.com/JasperFx/polecat/pull/774),
[#776](https://github.com/JasperFx/polecat/pull/776)). An assembly compiled against Polecat 5.x refers
to these members through `Polecat.Events.IEventOperations`, and the runtime does not search base
interfaces to resolve that reference. **Recompile any assembly built against Polecat 5.x** that calls
them, such as an in-house extension package, or it throws `MissingMethodException` at the call. Code
that names `JasperFx.Events.IEventStoreOperations` is unaffected.

`FetchLatest<T>(Guid|string)` keeps its declaration on `IEventOperations`. It is declared on both of
that interface's parents, so the redeclaration is what keeps `session.Events.FetchLatest<T>(...)` from
being ambiguous.

## Upgrading to 6.0: the event store runs on JasperFx's shared bases

Polecat 6.0 adopts the event-store pieces JasperFx 3.0 lifted out of the stores
([#806](https://github.com/JasperFx/polecat/issues/806), [#958](https://github.com/JasperFx/polecat/pull/958)),
and deletes its own copies:

| Piece | Now |
|---|---|
| Projection step-through (`RunProjectionAsync`, `RunProjectionByNameAsync`, `RunMultiStreamProjectionAsync`) | JasperFx's `StepThrough`. This fixes the live-reference bug: the old replay handed later steps the same object it had already reported. |
| Event registry (aliases, masking rules, binary serializers, tag types, `dotnet_type` cache) | `EventRegistry`, with `EventGraph` overriding only what is SQL Server's. |
| DCB tags (`FetchForWritingByTags`, single and batched) | The shared `EventBoundary<T>`. |
| Masking and compaction | `EventDataMaskingBase<IDocumentSession>` and `StreamCompactingExecution<EventOperations>`. |
| The async daemon's projection batch | `ProjectionBatchBase<IDocumentSession>`. `IMessageOutbox` and `IMessageBatch` derive from the `JasperFx.Events.Documents` interfaces. |
| `StartStream`, `Append`, `AppendOptimistic`, `AppendExclusive`, `FetchForWriting`, `FetchForExclusiveWriting`, `WriteToAggregate`, `WriteExclusivelyToAggregate` | `EventOperationsBase`. Polecat supplies only the tenant-stamping seams. |

The shared bases bring behaviour that Marten and Fisher already had:

- **Side effects wait for continuous mode.** A daemon batch holds back raised events and published
  messages in `ShardExecutionMode.Rebuild` and `CatchUp`, so replaying history doesn't send them again.
- **A projection that publishes without writing a document** opens a default-tenant session instead of
  throwing, and the message batch's before-commit hook runs even when the batch has nothing to commit.
- **Calling the wrong identity overload throws.** A `Guid` overload on a string-identity store, or a
  string overload on a `Guid` store, throws `InvalidOperationException`.
- **`StartStream` with no events throws `EmptyEventStreamException`.** An id-less `StartStream` gets a
  sequential Guid in SQL Server order on a `Guid` store (see below) and a new string key on a string store.
- **Masking** refuses an empty `ForTenant` and unsequenced events, and masks an event once when two
  sources both select it.
- **A cached miss in the `dotnet_type` cache** now expires when a new event type is registered.

One piece of the lift is deliberately **not** adopted:

- **The client-side append planner** (`ClientSideAppendPlanner`) is for stores that read the stream row
  before deciding. Polecat decides collision, version and archived status on the server, in the one
  `UPDATE … OUTPUT` round trip it has always made (QuickAppend only). Adopting the planner would add a
  stream-row read to every save and move the version check to the client, so Polecat keeps its own
  path, as Marten does.

The async daemon's event loader moved too, onto Weasel's shared `EventLoaderBase`
([#989](https://github.com/JasperFx/polecat/issues/989)). It lives in `Weasel.Storage` rather than
JasperFx because it pages a `DbConnection`, and Fisher's loader already derives from it. Polecat keeps
only the SQL Server SQL and the row hydration. Two things a shard does differently:

- **A subscription or projection that names an interface or abstract event type reads every event.**
  Before, the interface's own `dotnet_type` went into the SQL filter, and no stored row carries it, so
  the shard silently read nothing and reported itself caught up (weasel#845). The subscription or
  projection does its own type dispatch after hydration, as in Marten.
- **An allow list past SQL Server's 2,100-parameter limit stays in the SQL**, bound as one JSON array
  and expanded with `OPENJSON` (weasel#846). Polecat used to drop the type filter above 2,000 names and
  filter after reading. Lists of up to 100 names keep one parameter per name, as before.

An upcast source is now admitted only when its transformation targets one of the shard's declared types,
rather than every registered source.

## Upgrading to 6.0: new Guid ids are in SQL Server order

Document tables and `pc_streams` are keyed by a clustered `uniqueidentifier`. The Guid ids Polecat makes up
now come from JasperFx's `SequentialGuid.SqlServerOrder`, so each new id sorts after the last one the way SQL
Server compares them, and new rows go in at the end of the clustered index instead of all over it:

- **Documents** with a `Guid` id, or a strong-typed id wrapping a `Guid`, that you store without setting the id.
  These were version 7 Guids (`Guid.CreateVersion7()`), which SQL Server does not sort in time order.
  <!-- Jeremy to review -->
- **Streams** you start without an id, including the new streams a DCB `EventBoundary` starts. These were
  random `Guid.NewGuid()` values in 5.x. `opts.EventGraph.StreamIdGenerator` is the generator, and you can set
  your own `IGuidGenerator` there.
  <!-- Jeremy to review -->
- **Events** appended without an id, which is nearly all of them: `IEvent.Id` and `pc_events.id`. These were
  random `Guid.NewGuid()` values in 5.x too. `pc_events` is keyed by `seq_id`, not `id`, so this changes the
  ids, not where the rows go.

Nothing to migrate. Existing ids stay as they are, and ids you assign yourself are never replaced. Don't read
a timestamp out of these ids: they are not version 7 Guids.

## Upgrading to 6.0: an event's stored timestamp comes from the application's clock

`pc_events.timestamp` is now the timestamp the session put on the event when it was appended, the one inline
projections and your own `IEvent` see, rather than SQL Server's `SYSDATETIMEOFFSET()`
([#802](https://github.com/JasperFx/polecat/issues/802)). In 5.x the two differed, so a document projected inline and
the same document rebuilt from `FetchStream` could disagree on a timestamp. The trade is that event times now come from
each node's clock, so clock skew between nodes shows up in them. `pc_streams.timestamp` is unchanged. Nothing to
migrate.

## Upgrading to 6.0: a non-public aggregate constructor runs

When the source-generated evolver creates an aggregate whose only parameterless constructor is `private`, `protected`
or `internal`, it now calls that constructor through a generated `[UnsafeAccessor]`
([jasperfx#1188](https://github.com/JasperFx/jasperfx/issues/1188), JasperFx 3.3.0), which is trim and AOT safe. The
generator bundled with Polecat 5 created such an aggregate with `RuntimeHelpers.GetUninitializedObject`, so neither the
constructor body nor any field or property initializer ran. Check two things:

- **A non-public parameterless constructor with side effects now runs**, for every aggregate the evolver creates,
  including on every live aggregation and every projection rebuild.
- **Initializers set state before the first `Apply`.** A property initializer such as `Status = Status.Draft` is now
  in place when the first event is applied. An `Apply` that initializes a list with `??=` keeps working.

A type with no parameterless constructor at all, such as a record with a primary constructor, is still created
without running one.

## Upgrading to 6.0: a daemon batch only moves the progression it started from

An async daemon batch now updates its shard's row in `pc_event_progression` only while the row still holds the
sequence the batch started from, as Marten's does. If something moved the row in the meantime (a second daemon
running the same shard, or a rewind), the batch fails with `ProgressionProgressOutOfOrderException` and commits
nothing, where it used to write its own sequence over the row ([#1060](https://github.com/JasperFx/polecat/issues/1060)).
Nothing to change in your code. The per-identity rebuild depends on it.

A shard's first commit is checked the same way ([#1118](https://github.com/JasperFx/polecat/issues/1118)). It takes over
the row only while the row is still at 0, so a second daemon that committed first makes it fail rather than apply the
same events again. For that to work, rebuilding a composite projection, whether for the whole store or for one tenant,
now deletes its members' progression rows too, as Marten does.

A failure before a shard's first commit is recorded ([#1112](https://github.com/JasperFx/polecat/issues/1112)). With
extended progression tracking on, which is the 6.0 default, a shard that fails before it has ever committed now gets a
`pc_event_progression` row at its start position carrying the failure, so another node, the health check and
CritterWatch can see it. Polecat 5 wrote nothing until the first commit. A failure never moves a committed position,
and the first commit clears the failure columns. If you count rows in `pc_event_progression`, expect a row for a
shard that failed before it got going.

## Upgrading to 6.0: stream compaction waits for async projections and subscriptions

`CompactStreamAsync()` now throws an `InvalidOperationException` while an asynchronous projection or subscription has
not processed the events it would delete, including one that has never run. Nothing is compacted; compact again once
they caught up. A single stream projection of the compacted type is not checked, since it reads the `Compacted<T>`
snapshot. In 5.x those events were deleted anyway, and a multi-stream projection or a subscription that was behind
never saw them ([#1086](https://github.com/JasperFx/polecat/issues/1086), marten#6050,
[compacting](/events/archiving#compacting-a-stream)). With late-event detection on, which is the 6.0 default, it also
throws while a high water skip that late-event recovery hasn't closed yet has a gap holding one of the events it would
delete, and the message says when recovery closes it ([#1099](https://github.com/JasperFx/polecat/issues/1099)).

## Upgrading to 6.0: a snapshot without its stream throws `SnapshotWithoutStreamException`

For an aggregate projected with `ProjectionLifecycle.Async`, `FetchForWriting()`, `FetchForExclusiveWriting()`,
`FetchManyForWriting()` and `FetchLatest()` now throw `SnapshotWithoutStreamException` when the aggregate's
snapshot document exists but its stream does not. That happens after `DeleteAllEventDataAsync()` or
`CleanAllEventDataAsync()`, which leave documents in place. In 5.x `FetchForWriting()` answered as if the stream
were new, and the async daemon then folded the new stream's events onto the old snapshot. Delete the snapshot
documents along with the events, for example with `CleanAsync<T>()` ([cleaning](/schema/cleaning),
[#1049](https://github.com/JasperFx/polecat/issues/1049), marten#5799).

The check costs one more round trip, and only for a fetch of an `Async` aggregate whose stream does not exist.

A fetch for writing reads the stream version and then the events, as two statements. An event appended between
the two is now part of the answer: the aggregate and `CurrentVersion` both reflect it, the handle appends at
that version, and the write cache stores the aggregate at it. In 5.x the version was the one read first, so
the aggregate and its version could disagree. `FetchForWriting(id, expectedVersion)` throws
`EventStreamUnexpectedMaxEventIdException` straight away when the events read reaches past the expected
version.

## Upgrading to 6.0: fetching a new stream for writing twice in one session

A session that calls `FetchForWriting()` twice for a stream that doesn't exist yet, or calls `StartStream()` and then
`FetchForWriting()` for the same id, now holds one start of that stream, and `SaveChangesAsync()` writes one stream
with every event appended through either handle ([#1115](https://github.com/JasperFx/polecat/issues/1115), the port of
[marten#6094](https://github.com/JasperFx/marten/issues/6094)). In 5.x each fetch started the stream again, and the
save failed with `ExistingStreamIdCollisionException`. The same holds for `FetchManyForWriting()` followed by
`FetchForWriting()`, and per tenant under `ForTenant()`.

## Upgrading to 6.0: a completed schema apply counts as the event store's first-use check

Once `ApplyAllDatabaseChangesOnStartup()`, `resources setup` or another full apply has run, the first save no longer
checks the event store's schema again under the migration lock ([#1095](https://github.com/JasperFx/polecat/issues/1095)),
as in Marten. That check raced other processes' DDL on a shared database. The one thing you might notice: a table you
drop by hand after the apply is not put back by the first save any more. Apply the schema again instead.

<!-- Jeremy to review -->
## Upgrading to 6.0: a failed startup migration follows the JasperFx profile

`ApplyAllDatabaseChangesOnStartup()` now runs through JasperFx's shared `StoreActivator`, as Marten's and Fisher's do,
and a migration that fails at startup, a lost migration lock included, is ruled on by the new
`StoreOptions.ResourceMigrationFailureMode` ([#1180](https://github.com/JasperFx/polecat/issues/1180), the port of
marten#6196). Left unset, it comes from the active JasperFx profile (`AddJasperFx()`), and the default is still
`FailFast`. In Polecat 5 the profile's setting never reached Polecat, so a failed startup migration aborted startup
whatever the profile said.

- **If a profile you run sets `ResourceMigrationFailureMode.ContinueOnFailures`**, typically the production one, a
  replica whose startup migration fails now logs it and keeps starting instead of aborting.
- **Under `ContinueOnFailures` the `IInitialData` seeders are skipped** after a failed migration, because the schema
  they write to may still be changing on the replica that won the lock.
- To keep aborting whatever the profile says, set `opts.ResourceMigrationFailureMode = ResourceMigrationFailureMode.FailFast`.

See [concurrent migrations](/schema/migrations#concurrent-migrations).

## Upgrading to 6.0: synchronous `pc_hilo` and `pc_tenants` work opens connections without MARS

The connections Polecat opens for its own synchronous work on `pc_hilo` (a synchronous HiLo id), for creating
`pc_tenants` on a synchronous first use, and for the synchronous `pc_tenants` lookup of an uncached tenant are opened
with `MultipleActiveResultSets=false` ([#1090](https://github.com/JasperFx/polecat/issues/1090),
[#1100](https://github.com/JasperFx/polecat/issues/1100)). Under MARS those blocking calls starved the thread pool.
If your connection string turns MARS on, those connections come from a second pool with the same settings otherwise;
if it doesn't, nothing changes. See [HiLo and MARS](/documents/identity#hilo-and-mars).

## Upgrading to 6.0: `MasterTableTenancy` runs on Weasel's shared base

`MasterTableTenancy` now derives from Weasel's `MasterTableTenancyBase<PolecatDatabase, DbDataSource>`,
the control-table runtime Marten and Fisher use too ([#807](https://github.com/JasperFx/polecat/issues/807),
weasel#809). The `pc_tenants` table, its SQL, case-insensitive tenant ids, the startup migration lock, the
resilience pipeline and the refusals (`UnknownTenantIdException`, `DisabledTenantException`) are all
unchanged. Three things a caller can see do change:

| 5.x | 6.0 |
|---|---|
| `MasterTableTenancy.TableName`, a `const` | `tenancy.TableName`, an instance property inherited from the base. Its value is still `pc_tenants`. |
| `IDynamicTenantSource<string>.AllActive()` returned database identifiers (`Polecat_tenant-a`) | It returns the tenant ids (`tenant-a`), as Marten's does. `AllActiveByTenant()` is unchanged. |
| — | New members from the base: `ClearAllDatabaseRecordsAsync`, `LookupTenantAsync` (unknown, disabled or enabled, with no exception), `ResolveTenantAsync`, `FindCachedDatabase` and `AllTenantIds`. It also implements `IMasterTableMultiTenancy`, `IDisposable` and `IAsyncDisposable`. |

## Upgrading to 6.0: opt-in `nvarchar` keys

[polecat#935](https://github.com/JasperFx/polecat/issues/935). `opts.Advanced.UseUnicodeKeys = true` stores
tenant ids, string ids, stream keys, tag values and the metadata columns as `nvarchar`, so they hold any
character. It's off by default and nothing changes unless you turn it on. The columns and the 450 character
limit on a key are in [Configuring Document Storage](/configuration/storeoptions#unicode-keys).

Turning it on for an existing store is a normal schema migration: each column is altered from `varchar` to
`nvarchar`, with its primary key, indexes and foreign keys dropped and put back around it, including the
foreign keys between `pc_events`, the natural key tables and `pc_streams`, and between documents. Both sides
of a foreign key change in the same migration ([weasel#870](https://github.com/JasperFx/weasel/issues/870)).
A store with managed tenant partitioning also widens the `pc_tenant_partitions` registry, and its tenants keep
their partitions ([polecat#1042](https://github.com/JasperFx/polecat/issues/1042)).

**It rewrites every row of every table it touches**, and rebuilds the clustered key of each. On a small store
`ApplyAllDatabaseChangesOnStartup()` or first use will do. On a large one, export the migration and run it in
a maintenance window:

```bash
dotnet run -- db-patch unicode-keys.sql
```

Two things to know:

- **Turning it off again is refused.** Narrowing `nvarchar` back to `varchar` would turn every character the
  code page doesn't have into `?`, with no error, so a migration that would do that throws instead, from
  first use, `ApplyAllDatabaseChangesOnStartup()` and `db-patch` alike.
- **Full-text token tables are left as they are.** Polecat never alters an existing token table (#877), so
  its `doc_id` and `tenant_id` stay `varchar`. If you use `FullTextIndex` with string ids or tenant ids outside
  the code page, drop the `pc_ft_*` token table after migrating, and Polecat creates and fills it again the
  next time the document type is used.

## Upgrading to 6.0: an identity-map session refuses a second instance of a mapped document

Polecat's document storage now runs on Weasel's shared closed-shape storage, the same storage Marten
uses ([#959](https://github.com/JasperFx/polecat/issues/959), weasel#811). In an identity-map session,
storing a **different instance** of a document whose id the session already maps now throws
`InvalidOperationException`. Polecat 5.x replaced the mapped instance silently.

```csharp
await using var session = store.IdentitySession();

var loaded = await session.LoadAsync<Order>(id);   // mapped
session.Store(new Order { Id = id, Total = 10 });   // 6.0: InvalidOperationException
```

Two instances of one document, both stored in one session, end as last-write-wins, which can't be told
apart from a lost update. That is why Marten refuses it (weasel#740). Any of these keeps working:

- Store the instance the session handed you. Storing the *same* instance again is fine.
- Call `session.Eject(loaded)` first, then store the new instance.
- Implement `IEquatable<T>` on the type. A C# `record` already does. The type has then said what "the
  same document" means, and a second instance is accepted.

Lightweight sessions (`LightweightSession()`) keep no identity map and are unaffected.

## Upgrading to 6.0: two indexes with one name throw at configuration time

Two indexes on one document type that end up with the same index name, whether that's the same member
declared twice, an `[Index]` attribute plus `Index()` over the same member, or two `IndexName`s that are the
same, now throw an `InvalidOperationException` when the document is first used. The message names the
document type, the member and the index ([#1056](https://github.com/JasperFx/polecat/issues/1056), the port
of marten#6019).

In 5.x Polecat created only the first index by that name and said nothing. The table, the migration and
`AssertDatabaseMatchesConfigurationAsync()` all looked fine. For the same member twice that cost nothing,
but when two different indexes shared a name, the second one was never created.

Declare each index once. If you really want a second index over the same member, give it its own name:

```csharp
opts.Schema.For<Order>().Index(x => x.CustomerEmail);
opts.Schema.For<Order>().Index(x => x.CustomerEmail, x =>
{
    x.SortOrder = SortOrder.Descending;
    x.IndexName = "ix_order_customer_email_desc";
});
```

A `Casing = IndexCasing.Lower` (or `Upper`) index already gets a name of its own (`..._lower`), so it can
sit beside the plain index over the same member.

## Upgrading to 6.0: one `FullTextIndex(...)` call is one index {#upgrading-to-6-0-one-fulltextindex-call-is-one-index}

`FullTextIndex(x => x.Title, x => x.Body)` now declares **one** index over both members, as it does in
Marten, where 5.x declared two members that were searched separately
([#1163](https://github.com/JasperFx/polecat/issues/1163)). Nothing about an existing database changes: the
token rows, the token table and the trigger stay exactly as they were, and each member is still searchable
on its own through `x.Title.PlainTextSearch(...)` and `FullTextSearchAsync(x => x.Title, ...)`.

What changes is what a search that names **no** member does:

- **`HybridSearchAsync(x => x.Embedding, text, vector)`**, the portable overload, used to refuse a type whose
  index had more than one member. It now ranks the text leg over all of them as one BM25 score. Two separate
  calls, `FullTextIndex(x => x.Title).FullTextIndex(x => x.Body)`, are two indexes, and the portable overload
  refuses those, naming both, as it did before.
- **`HybridSearchOptions.ColumnWeights` is honoured**, one weight per member in declaration order, where 5.x
  threw `NotSupportedException`. A weight count that doesn't match the index is refused, and so are weights
  with `TextStyle: HybridTextStyle.WebStyle`, whose leg isn't ranked.

New, and additive:

- `x.PlainTextSearch(...)`, `PhraseSearch`, `PrefixSearch` and `WebStyleSearch` applied to the document
  itself, and `FullTextSearchAsync<T>(text)` / `FullTextSearchWithScoresAsync<T>(text)`, search and rank the
  type's one index.
- `WeightedFullTextIndex(idx => idx.Weighted(x => x.Title, 3).Weighted(x => x.Body))` declares per-member
  weights. They are read at query time, so changing them needs no migration.
- `FullTextIndex()` with no member indexes every string value in the document, where 5.x refused it.
- A collection or object member, such as `string[] Tags`, indexes every string beneath it. 5.x refused any
  member that wasn't a `string`.

The last two read the JSON through a new schema function, `pc_json_text`, which is created on first use and
appears in `db-patch` and `ToDatabaseScript()`. Under `AutoCreate.None`, apply the schema before declaring
one. See [Full Text Search](/documents/querying/full-text-search#one-index-over-several-members-or-the-whole-document).

## Upgrading to 6.0: a vector index refuses more than 1998 dimensions

`VectorIndex(x => x.Embedding, dimensions)` now throws `ArgumentOutOfRangeException` when `dimensions` is
above 1998 ([#1164](https://github.com/JasperFx/polecat/issues/1164)). That is the maximum SQL Server's
`VECTOR(n)` type accepts for 32-bit floats (`VectorIndex.MaxDimensions`); `VECTOR(1999)` fails with
Msg 2717. 5.x accepted the declaration and failed later, when the computed column was created, so no
working store is affected: a store with a larger dimension never had a vector column.

If your embedding model produces more, such as a 3072-dimension model, ask it for fewer (many embedding APIs
take a `dimensions` argument) or store the embedding without a vector index. See
[the dimension limit](/documents/querying/vector-search#the-dimension-limit).

## Upgrading to 6.0: LINQ answers that change

A set of LINQ fixes ported from Marten make paging, ordering and joins answer what LINQ to Objects answers
([#995](https://github.com/JasperFx/polecat/issues/995) to [#1001](https://github.com/JasperFx/polecat/issues/1001),
[#1011](https://github.com/JasperFx/polecat/issues/1011)). Nothing needs changing unless something had come to depend
on one of the old answers.

| Query | 5.x | 6.0 |
| --- | --- | --- |
| `Take(3).CountAsync()`, and `Sum`, `Min`, `Max`, `Average`, `LongCount` after `Take`/`Skip` | the whole query | the page |
| `Skip(k).CountAsync()` | threw | the count after skipping |
| `Take(0).AnyAsync()` | `true` | `false` |
| `Take(5).Where(...)`, `Take(3).Last()`, a `Distinct()` after a page | applied to the whole query | applied to the page |
| `Skip(2).Take(5).Skip(1).Take(2)` | the last `Skip`/`Take` replaced the first | the pages compose |
| `OrderBy(x => x.Number).Take(4).OrderByDescending(x => x.Number)` | a different page | the first 4, then reversed |
| `OrderBy(a).OrderBy(b)` | ordered by `b` only | by `b`, then `a` to break ties |
| `OrderBy(x => (byte)x.Number)` | the cast was dropped | ordered by the cast value |
| An ordering by an outer member after `GroupJoin(...).SelectMany(...)` | no order (it read `NULL`) | ordered |
| `Where`, `First`, `OrderBy`, `Distinct`, `Take(n).Count()`, `Any()` or `Select()` after `GroupJoin(...).SelectMany(...)` | wrong rows, or threw | read the joined rows |

These are refused with `BadLinqExpressionException` now, and were a quiet wrong answer before:

- `OrderBy`, `ThenBy` and their descending forms with an `IComparer`. The comparer was dropped and SQL Server's
  collation decided the order. Drop the comparer, or sort in memory after the query.
- An ordering key with no exact SQL Server translation, such as a `Math` call, a narrowing cast or a conditional.
  Over a join these were skipped.
- Anything but `Where()` before a `GroupJoin`, an inner source that isn't a `session.Query<T>()` (an in-memory list
  joined the database table of that type), and the `GroupJoin` overload with an `IEqualityComparer`.

## Upgrading to 6.0: `MapPolecatMcp` is removed {#mappolecatmcp-is-removed}

<!-- Jeremy to review -->
`Polecat.AspNetCore`'s built-in MCP endpoint, `MapPolecatMcp()`, is removed in 6.0. It was marked `[Obsolete]` in 5.x
for removal in the next major version ([polecat#821](https://github.com/JasperFx/polecat/issues/821)), and code that
still calls it no longer compiles. It duplicated the `Polecat.Mcp` package, which ships with CritterWatch and is built
on the official ModelContextProtocol SDK. Marten never had a built-in endpoint: its MCP server is `Marten.Mcp`, from
the same place.

<!-- Jeremy to review -->
To keep an MCP server over your Polecat store, add the `Polecat.Mcp` package, register its tools and map its
endpoint:

```csharp
using Polecat.Mcp;

builder.Services.AddPolecatMcp();

var app = builder.Build();

// Was app.MapPolecatMcp()
app.MapPolecatMcpServer()
    .RequireAuthorization("AdminPolicy");
```

<!-- Jeremy to review -->
The route is still `/polecat/mcp` by default, so MCP clients keep their URL, and `RequireAuthorization(...)` chains as
it did. A few things differ. `Polecat.Mcp`'s tools need a CritterWatch license (`JasperFx:LicenseKey` in
configuration), and without one every tool answers with a message asking for the license instead. Its tools are not
the three the built-in endpoint had: they describe the event store's configuration, schema and tenancy, and read
events by stream or by event type and time range. `Polecat.Mcp` 1.x had an `[Obsolete]` `MapPolecatMcp(this
WebApplication)` alias, so with `using Polecat.Mcp;` an old `app.MapPolecatMcp()` call compiled there, with a warning.
`Polecat.Mcp` 2.0, which ships with CritterWatch 2.0, removed that alias, so on 2.x the old call doesn't compile.
Rename it to `MapPolecatMcpServer()`.

## Upgrading past 5.47.0: DCB tag versions come from a sequence

If you have registered a tag type, the schema gains `pc_dcb_tag_version_sequence`, and every tag version comes
from it ([polecat#890](https://github.com/JasperFx/polecat/issues/890)). It is an additive change, so any
`AutoCreate` setting but `None` applies it on first use, and existing rows keep working. Under `AutoCreate.None`,
apply the migration first, because tagged appends, archives and tombstones fail without the sequence. A login
granted individual tables rather than `db_datawriter` also needs `UPDATE` on the sequence.

`TombstoneStream` now deletes a tag's `pc_dcb_tag_version` row once no other stream carries it, and no longer
creates one. See [what a tombstone erases](/events/dcb#what-a-tombstone-erases). A session's two boundaries over
one tag now conflict whenever they captured different versions. Anything reading `pc_dcb_tag_version.version`
directly can't treat it as a count of commits any more.

Finish a rolling upgrade before you rely on any of this: a node still on 5.47.0 counts up from the current value
and doesn't delete rows.

## Upgrading past 5.47.0: documents a patch may have damaged

Through 5.47.0, on the native `json` type, two patches could leave a document with a member overwritten, a write
lost, or a member corrupted ([polecat#907](https://github.com/JasperFx/polecat/issues/907)). Patches no longer do
this, but it can't undo what's stored, so if you store documents as `json` and have used the patching API, run
[`Advanced.FindDocumentsWithMismatchedIdsAsync()`](/documents/partial-updates-patching#finding-documents-an-earlier-version-damaged)
once. It only finds damage to a document's id. `nvarchar(max)` storage was never affected.

The defect is SQL Server's, and Microsoft fixed it in SQL Server 2025 **CU7** (17.0.4065.4). Earlier builds,
RTM through CU6-GDR1, still have it for anything else that writes to a `json` column with `JSON_MODIFY`, so run
CU7 or later. Polecat's patches go through text on every build regardless; see
[Patching and the Native `json` Type](/documents/partial-updates-patching#patching-and-the-native-json-type).

## Upgrading past 5.47.0: the full-text term column

[polecat#877](https://github.com/JasperFx/polecat/issues/877) widened the full-text token table's `term`
column from `varchar(255)` to `nvarchar(255)`. As `varchar` it lost every character outside the database's
code page, so under the default collation nothing written in Chinese, Japanese, Korean, Cyrillic, Greek,
Arabic or Hebrew could be found, and every search scanned the token table, because the term is bound as
`nvarchar`. A new token table has the new column. **An existing one needs a step from you, and until then
it keeps working exactly as it did.**

1. Run `ApplyAllConfiguredChangesToDatabaseAsync()`, or the script from `db-patch`. This drops the token
   index, alters the column and builds the index again, now with `member` in its key. It also adds the
   `doc_id` index described below.
2. Run `RebuildFullTextIndexAsync<T>()` for each type with a full-text index, to recover what the old column
   lost. A rebuild refuses until step 1 has been done.

::: warning Step 1 is a size-of-data operation
Nothing does it at first use, because it would run inside whichever request touched the type first. 8
million tokens, which is what 8,000 documents of 5,000 characters amount to, took 72 seconds to alter and
36 to index on the development container, far past the 30 second command timeout a migration runs under.
A store of that size should apply the `db-patch` script through a tool with no timeout, in a maintenance
window, rather than through `ApplyAllConfiguredChangesToDatabaseAsync()` or
`ApplyAllDatabaseChangesOnStartup`, which would stop the application from starting. The table is locked
while the column changes, so searches and writes to that document type wait for it, and it takes about 13%
to 25% more space afterwards.
:::

### The `doc_id` index

[polecat#916](https://github.com/JasperFx/polecat/issues/916) added a second index to the token table, on
`doc_id` and `tenant_id`, which the trigger finds a document's old tokens through. Without it, every write to
a type with a full-text index scans the token table: 3,819 logical reads for a document of 25 tokens among
half a million, and more as the table grows, against 253 with the index. Those scanning writes also hold up
each other.

A new token table has the index. An existing one gets it from step 1 above and works as it did until then,
so if you have already widened the column, apply the schema once more. It is the same kind of step: the
index took 0.6 seconds over half a million tokens on the development container, and `db-patch` is the way to
add it to a large table. The index is not there for what `AssertDatabaseMatchesConfigurationAsync()` compares
until it has been applied, so that check reports the difference in the meantime.

## Upgrading past 5.47.0: LINQ answers that change

[polecat#916](https://github.com/JasperFx/polecat/issues/916) fixed a set of queries that threw or that
answered wrongly. Nothing needs changing unless something had come to depend on one of these.

| Query | Before | Now |
| --- | --- | --- |
| `Select(...).First()` and `Single`, `Last` | threw | the projected value |
| `Select(x => new { x.A, x.B }).Distinct()` | threw, or duplicates on `nvarchar(max)` storage | distinct rows |
| `...Distinct().OrderBy(y => y.A)` | Msg 145 | ordered |
| `Select(...).Distinct().Count()` | the rows of the table | the distinct rows |
| `Query<T>().Distinct()` | threw on `json` storage | the documents |
| `x.Id == "abc "`, `x.Id.IsOneOf("abc ")` | matched `abc` | no match |
| `GroupBy(x => x.Name)` over `abc` and `abc  ` | one group | two groups |
| `x.Name == "??"` over a `varchar` index | matched `東京` | no match |
| `x.Name == "a"` over a `varchar` index | matched `ā` | no match |
| `Select(x => x.Name)`, a `GroupBy` key, `Distinct`, `DistinctBy`, `Min` or `Max` of an indexed member | `??` for `東京`, and two such keys merged | the stored value |
| anything over a key like `[JsonPropertyName("a-b")]` or on a kebab-case store | SQL error | works |
| a `[JsonPropertyName]` on an event body in `QueryRawEventDataOnly<T>()` | the CLR name, which matched nothing | the key it was written under |

These are refused with `BadLinqExpressionException` now, and were either a raw SQL error or a quiet wrong
answer before:

- `OrderBy`, `ThenBy`, `GroupBy` or `DistinctBy` on a member stored as a JSON object or array. They read `NULL`
  for every row. A class with a converter that stores it as a scalar still works.
- `Distinct()` over a projection SQL cannot compare: an object, a computed value or a constructor call.
- An ordering by something a `Select` did not project, on a `Distinct()`.
- `Sum`, `Min`, `Max` or `Average` after `Distinct()`, which aggregated the rows of the table.
- `ToJsonPageByCursorAsync` over a `Distinct()`, which dropped it.
- A `Select` of anything but one scalar with `First`, `Single` or `Last` on an event query.

::: warning One of these costs an index
Reading a value back through a default `varchar` index is what answered `??`, so that now reads the document.
An unfiltered `GroupBy` on an indexed string member over 100,000 documents takes 5,160 reads and 155ms rather
than 588 and 16. A `Select` or a `Distinct` of the member loses a covering index the same way. A filter on the
member still seeks. If you need the index for these, [declare the column
`nvarchar`](/documents/indexing/computed-indexes#indexing-string-members).
:::

## Upgrading past 5.47.0: event predicates naming `IsArchived`

Archived events are still filtered out by default, and now you can [opt in](/events/archiving#reading-archived-events).
`MaybeArchived()` in `Polecat.Events.Archiving` is new, and a predicate naming `IEvent.IsArchived` now replaces
the implicit `is_archived = 0` instead of sitting beside it. A query that never names `IsArchived` is
unchanged, and so is `!x.IsArchived` alone. These do change, and all of them start reading rows they never
read before:

| Predicate over `IEvent` | Before | Now |
| --- | --- | --- |
| `x.IsArchived`, `x.IsArchived == true` | matched nothing | archived events |
| `x.IsArchived \|\| y` | live events matching `y` | archived events, and any event matching `y` |
| `!x.IsArchived \|\| y` | live events | live events, and archived events matching `y` |
| `ApplyEventDataMasking`'s `IncludeEvents(x => x.IsArchived)` | masked nothing | masks archived events |

Predicates over an event body are unaffected, including `QueryEventData<T>` and `QueryRawEventDataOnly<T>`
over a body with an `IsArchived` of its own. So is `QueryStreamStates()`, which has no implicit filter.

## Upgrading past 5.47.0: string predicates and full-text tokens

[polecat#835](https://github.com/JasperFx/polecat/issues/835) and
[polecat#839](https://github.com/JasperFx/polecat/issues/839) fixed how string members over 4000
characters and whitespace are read. Nothing needs changing in your code, but if you use full-text search
there is one step to take.

### Rebuild your full-text indexes

The tokenizer now splits on every whitespace character rather than only a space, and clips a token to 255
characters rather than failing the save. It lives in the maintenance trigger, so this is a schema change:

- The trigger is replaced by your next migration, or on first use under `AutoCreate.CreateOrUpdate` or
  above. The token table does not change. Under `AutoCreate.None`, apply it with `db-patch`.
- A document with **some tokens** keeps them until it is next written, however stale. `"quick\nbrown fox"`
  still holds the single term `quick\nbrown`, and a search for `brown` does not find it.
- A document with **no tokens** for a member, which is what a member over 4000 characters used to produce,
  stays that way too, so it is not found until it is next written.

So once the schema change is applied, run this once for each type with a full-text index:

```csharp
await store.Advanced.RebuildFullTextIndexAsync<Article>();
```

It is explicit because it can be a lot of work, and that work should not land on the first request after
a deployment. See [Rebuilding the index](/documents/querying/full-text-search#rebuilding-the-index). The same
rebuild is what makes a phrase search find `quick brown` in an older document holding `quick, brown`.

### Queries that now answer differently

These were wrong and are now what .NET says, so anything that had come to depend on them will see a change:

| Predicate | Value | Before | Now |
| --- | --- | --- | --- |
| `string.IsNullOrEmpty(x.Text)` | spaces only | matched | no match |
| `string.IsNullOrEmpty(x.Text)` | over 4000 characters | matched | no match |
| `string.IsNullOrWhiteSpace(x.Text)` | tabs or line breaks only | no match | matches |
| `x.Text == null` | over 4000 characters | matched | no match |
| `x.Text != "a"`, `!(x.Text == "a")` | over 4000 characters | no match | matches |
| `x.Text.Contains("a")` and friends | over 4000 characters | no match | matches |
| `x.Code.Trim() == "ABC"` | `"\tABC\n"` | no match | matches |

Later in the same line, for [polecat#875](https://github.com/JasperFx/polecat/issues/875) and
[polecat#877](https://github.com/JasperFx/polecat/issues/877):

| Query | Before | Now |
| --- | --- | --- |
| `x.Text == "abc"`, `x.Text.Equals("abc")`, `x.Text.ToLower() == "abc"`, `IsOneOf("abc")`, `list.Contains(x.Text)`, `x.Tags.Contains("abc")` against `"abc  "` | matched | no match |
| `x.Text == ""` against spaces only | matched | no match |
| `x.Text != "abc"` against `"abc  "` | no match | matches |
| An indexed `x.Code == prefix` on `nvarchar(max)` storage, against a stored value longer than the index and starting with `prefix` | matched | no match |
| `x.Address == null`, for any object or array member, including a nullable struct stored as an object | matched every row | matches a null |
| `x.Address != null`, likewise | matched nothing | matches a value |
| `Select(x => x.Address)`, for any object or array member | a null for every row | the value |
| `Select(x => x.Address).Where(a => a.City == "x")` and any other operator reading a member of a `Select` | matched nothing, or did nothing | what it says |
| `Select(x => new { A = x.Age }).Select(y => y.A)` | a default for every row | the value |
| `Select(x => new Dto { A = x.A }).Where(y => y.B == 0)`, or a member of `new Dto(x.A)` | matched nothing | refused |
| `QueryAllRawEvents().OrderBy(e => ((Body)e.Data).Id)`, `Max(e => ((Body)e.Data).Version)` | read the event's own column | refused |
| `x.Text.Trim().ToLower() == "abc"` and any other chain of string methods | `InvalidCastException` | translated |
| `x.Name.Substring(1).ToLower() == "a"` | `InvalidCastException` | refused |
| `x.Text == x.Other`, comparing two members | `InvalidOperationException` | refused |
| `x.Address == someAddress` | `ArgumentException` from SqlClient | refused |
| `x.Name == input.ToLower()` | refused | translated |
| `Select(x => new { x.Created.DayOfWeek })` as JSON under `EnumStorage.AsString` | a number | a name, as a stored enum is |

## Upgrading past 5.47.0: string ids outside the code page

[polecat#919](https://github.com/JasperFx/polecat/issues/919). A string document id or stream key is stored
in a `varchar(250)` column, which holds what the database's code page holds. Anything else was changed with
no error: under the default collation `東京` and `大阪` are both `??`, so they were one row, the second write
overwrote the first, and `LoadAsync("東京")` returned Osaka's document. `ā` was stored as `a`, which can be
another document's id.

**This is a behaviour change.** A write that used to succeed and lose data now throws
`StringIdOutsideCodePageException`:

| What you call | Before | Now |
| --- | --- | --- |
| `Store`, `Insert`, `Update`, `StoreObjects` | saved under `??`, over whatever was there | refused by `SaveChangesAsync` |
| `BulkInsertAsync`, `BulkInsertWithVersionAsync` | the same | refused before the first chunk is written |
| `StartStream`, `Append`, `FetchForWriting` and appending | a false `ExistingStreamIdCollisionException`, or the events joined the `??` stream | refused by `SaveChangesAsync` |
| A projection that takes a document's id from an event | the same as `Store` | refused, inline at the save, and a daemon shard fails on it |
| `LoadAsync`, `LoadManyAsync`, `CheckExistsAsync`, `FetchStreamAsync`, `FetchLatest`, `AggregateStreamAsync` | found the row it collapsed onto | finds nothing, with no error |
| `FetchForWriting` | handed back the stream it collapsed onto | a new stream |
| `AppendOptimistic`, `AppendExclusive` | appended to it | `NonExistentStreamException` |
| `Delete`, `HardDelete`, `ArchiveStream`, `TombstoneStream` | acted on that row or stream | does nothing, as for any id that isn't there |

The exception comes from `SaveChangesAsync` and not from `Store`, because finding out the code page takes a
round trip and `Store` is synchronous. Nothing is written, including anything else in that save.

What's refused is what the column can't hold, not whatever isn't ASCII. `café`, `ñ` and `€100` are in code
page 1252 and work as they always did. Under `Japanese_CI_AS`, `東京` is fine and `café` is refused. Under a
`_UTF8` collation nothing is refused, because `varchar` holds everything there. Each tenant database answers
for itself. An ASCII id costs nothing, and the first id outside ASCII that a table sees costs one round trip
to read its code page, after which the store remembers it.

### Rows that are already stored

Nothing changes them, and nothing can repair them. **A document that was overwritten this way can't be
recovered:** only the last writer's survives, and nothing records what it replaced. A stream under such a key
can hold events appended under several different keys.

The row stays where it is, under the key its column actually holds, so it can only be reached by that:

```cs
var document = await session.LoadAsync<City>("??");   // what the key holds
document.Id;                                          // "大阪", from the JSON body

await session.LoadAsync<City>("大阪");                 // null: the column can't hold that id
session.Store(document);                              // refused, for the same reason
session.Delete(document);                             // does nothing, for the same reason
session.Delete<City>("??");                           // removes the row
```

To find them, compare the key with the id in the document's body. The member's name in the JSON follows your
serializer's casing, and this assumes `id`:

```sql
SELECT id, JSON_VALUE(data, '$.id') AS id_in_the_document
FROM dbo.pc_doc_city
WHERE CONVERT(varbinary(1000), CONVERT(nvarchar(250), id))
   <> CONVERT(varbinary(1000), JSON_VALUE(data, '$.id'));
```

### What to do instead

- Use a `Guid` id, or for a stream, `StreamIdentity.AsGuid`.
- Keep string ids within the database's code page. An id made from a name can be kept apart from the name,
  with the name as an ordinary member you can index.
- Create the database with a `_UTF8` collation, such as `Latin1_General_100_CI_AS_SC_UTF8`. It has to be a new
  database, or at least new tables: `ALTER DATABASE ... COLLATE` changes the default and leaves every existing
  column as it was, so those go on being refused. The limit of 250 is in bytes, so `東京` takes 6 of them.

Widening the keys to `nvarchar` is the lasting fix, and Polecat 6.0 does it when you ask: see
[opt-in `nvarchar` keys](#upgrading-to-6-0-opt-in-nvarchar-keys).

## Key Changes in 5.30.0

Polecat 5.30 adopts the shared vector and hybrid search surface from `JasperFx.Events.Vectors`
(JasperFx 2.70.0, [polecat#633](https://github.com/JasperFx/polecat/issues/633)). Most of it is a
type moving house and is source-compatible. Two things are not.

### `HybridTextStyle.Phrase` removed

`HybridSearchOptions`, `HybridMatch<T>` and `HybridTextStyle` are now the shared types in
`JasperFx.Events.Vectors` rather than Polecat's own. The shared `HybridTextStyle` has exactly two
members — `PlainText` and `WebStyle` — and Polecat's third, `Phrase`, is **removed** rather than
renamed.

```csharp
// before (Polecat 5.29)
options: new HybridSearchOptions(TextStyle: HybridTextStyle.Phrase)

// after (Polecat 5.30) — phrase search moves to Query<T>()
var matches = await session.Query<Passage>()
    .Where(x => x.Body.PhraseSearch("fox in the snow"))
    .ToListAsync();
```

This is a removal on purpose, not an oversight. Both shared members are safe to hand a search box's
raw contents, and that is the property the short list exists to keep: a malformed query in one leg of
a **fused** search fails the whole call, where the same query through `Query<T>()` fails only the
thing the caller asked for. `PhraseSearch` itself is untouched.

There is also nothing lost in ranking. The phrase leg never carried a relevance order of its own — a
document contains the phrase or it does not — so fusing it leaned the fused order onto the vector leg,
and when more documents contained the phrase than `CandidateDepth`, which of them were read was not
decided by relevance either.

`PlainText` and `WebStyle` keep their names, their meanings and their behaviour. `Distance` still
defaults to `null`, meaning "the metric the index declared" — Polecat's default was already the one
the shared type took.

### `filter` is a new parameter BEFORE `token`

`VectorSearchAsync`, `VectorSearchWithScoresAsync`, `HybridSearchAsync`,
`HybridSearchWithScoresAsync`, `FullTextSearchAsync` and `FullTextSearchWithScoresAsync` all gained an
optional `filter` immediately before the cancellation token, matching the shared
`IDocumentSearchOperations` signatures. A call that passed the token **positionally** no longer
compiles:

```csharp
// before
await session.VectorSearchWithScoresAsync<Passage>(x => x.Embedding, q, 4, DistanceFunction.L2, token);

// after — name it
await session.VectorSearchWithScoresAsync<Passage>(x => x.Embedding, q, 4, DistanceFunction.L2, token: token);
```

The break is a compile error at every affected call site, never a silent behaviour change. Calls that
already named `token:` are unaffected.

See [Vector Search](/documents/querying/vector-search#filtering) for what the filter does and why it
is applied before the limit.

### BM25 `k1` and `b` are configurable — additively, with nothing to change

`FullTextSearchAsync` and `FullTextSearchWithScoresAsync` can now take a `FullTextSearchOptions`
carrying the BM25 `k1` and `b` ([polecat#630](https://github.com/JasperFx/polecat/issues/630)).
**Nothing existing changes**: the options arrive through a new overload and the signatures 5.29 shipped
are untouched, so every existing call still compiles *and* still binds — no rebuild required.

```csharp
// unchanged, still binds to the original signature
await session.FullTextSearchAsync<Article>(x => x.Body, "fox", 10, x => x.Team == "red", token);

// new — b = 0 turns length normalization off, so a long document no longer pays for its length
await session.FullTextSearchAsync<Article>(x => x.Body, "fox", new FullTextSearchOptions(B: 0.0));
```

::: tip
**An overload rather than an optional parameter, deliberately.** Adding an optional parameter to an
existing public method is a *binary* break as well as a source one: optional arguments are resolved at
the call site, so a caller's IL hard-codes the full signature and any assembly compiled against 5.29
that is not recompiled throws `MissingMethodException` — while its source still compiles, which is
what makes it quiet. It bites hardest through a prebuilt integration sitting between an application
and Polecat.

`options` is *required* on the new overload for a second reason: were it optional, the two would be
ambiguous for every call that omits it.
:::

The defaults are the constants 5.29 hard-coded (`k1` 1.2, `b` 0.75), so omitting options changes no
ranking.

### `PrefixSearch` is new

A LINQ operator, so nothing existing changes. See
[Full Text Search](/documents/querying/full-text-search) for what it matches and what it does not.

### Vector projections take the shared map

`VectorProjection<TDoc, TId>.Configure` now receives the shared `VectorProjectionMap<TId>` instead of
Polecat's `VectorProjectionMap<TDoc, TId>`:

```csharp
// before
protected override void Configure(VectorProjectionMap<PageVector, string> map)

// after
protected override void Configure(VectorProjectionMap<string> map)
```

The mapping calls inside are unchanged, and so is the content hash — still lowercase hex SHA-256 of
the UTF-8 text, verified byte-for-byte against the previous spelling before the swap, so **no stored
document is re-embedded** by this upgrade. The new `MapFromAggregate` is documented in
[Vector Projections](/events/projections/vector-projections).

**Vector projections are new in 5.30.0** ([#628](https://github.com/JasperFx/polecat/issues/628)),
so the `before` shape above never shipped in a release — it existed only between that work landing
and this rename, both inside 5.30.0. Nobody upgrading from 5.29 or earlier has a
`VectorProjection` to migrate, so the signature above is simply the one to write against rather
than a change to make.

### Hand-written projections start being validated

`ProjectionGraph.AssertValidity` now unwraps the `ProjectionWrapper` that a bare `IProjection` is
registered through before looking for `IValidatedProjection<T>`. A hand-written `IProjection` in your
application that implements `IValidatedProjection<StoreOptions>` was never being asked; it is now. If
it reports a problem, the store refuses to build.

That is the fix working rather than a regression — but it can surface a configuration error that was
quietly passing before this upgrade, which is worth knowing before a deploy.

### New: store-neutral search

`JasperFx.Events.Documents.IDocumentReadOperations` gained a `Search` accessor carrying vector and
hybrid search, so a library written against the store-agnostic contract can reach them without naming
Polecat. The member has a throwing default, so this is purely additive. See
[Store-Neutral Search](/documents/querying/store-neutral-search).

## Key Changes in 5.0.0

::: tip The 5.0.0 release itself changes no public API
Measured, not recalled: the public surface of `Polecat.dll` is **identical** in 4.8.0 and 5.0.0. Every
break in the 4.x → 5.0 upgrade shipped in **4.8.0**, a minor release, which is why this section
covers 4.6.0 through 5.0.0 rather than 5.0.0 alone.
:::

Those releases were published to NuGet without git tags, so the version boundaries are easy to lose.
This section was produced by building `Polecat.dll` at each published release and diffing its public
and protected surface by reflection:

| Release | Commit | Public API vs. previous | What it means for an upgrade |
|---|---|---|---|
| 4.6.0 | `bd610ce` (tag `v4.6.0`) | — | starting point |
| 4.7.0 | `b939bd7` | **88 added, 0 removed** | additive; behaviour changes below |
| 4.7.1 | `b2ca2a3` | unchanged | one behaviour change below |
| 4.8.0 | `4e3b011` | **26 removed or changed**, 35 added | every source and binary break below |
| 5.0.0 | `d7e0fa5` | unchanged | internal: the event append path, pin bumps |

**Where to start reading:**

- **From 4.6.x or 4.7.x:** all of it. The breaks are in 4.8.0.
- **From 4.8.0:** only [What 5.0.0 itself changed](#what-5-0-0-itself-changed) and the
  [pin bumps](#foundation-pin-bumps-4-6-to-5-0). Your code already compiles against the 5.0 API.

### Foundation pin bumps, 4.6 to 5.0

| Package | 4.6.0 | 4.7.x | 4.8.0 | 5.0.0 |
|---|---|---|---|---|
| `JasperFx` | `2.16.0` | `2.18.0` | `2.24.0` | `2.24.1` |
| `JasperFx.Events` | `2.16.0` | `2.18.0` | `2.24.0` | `2.24.1` |
| `Weasel.SqlServer` | `9.3.0` | `9.3.0` | `9.16.0` | `9.16.2` |
| `Weasel.Storage` | *(not referenced)* | *(not referenced)* | `9.16.0` | `9.16.2` |

`Weasel.Storage` is a **new dependency in 4.8.0**: it is the shared document and event storage runtime
Polecat moved onto ([#273](https://github.com/JasperFx/polecat/issues/273)). It arrives transitively; pin
it alongside `Weasel.SqlServer` if you pin the Weasel family centrally. Target frameworks are unchanged
(`net9.0;net10.0`).

### Removed: the `Polecat.CodeGeneration` package and `[Document]` (4.8.0)

[#274](https://github.com/JasperFx/polecat/pull/274). The last published `Polecat.CodeGeneration` is
**4.7.1**; no 4.8.0 exists. `Polecat.Attributes.DocumentAttribute` — its discovery marker, with an
optional `IdType` — went with it.

The generator was never wired into Polecat's runtime, and nothing in Polecat read `[Document]` or its
`IdType`, so removing both changes no behaviour. Delete the package reference and the attributes:

```csharp
// before (4.7.x)
[Document(IdType = typeof(Guid))]
public class Invoice { public Guid Id { get; set; } }

// after (4.8.0+) — identity is found exactly as it always was: by convention, or [Identity]
public class Invoice { public Guid Id { get; set; } }
```

### Changed: session listeners receive the change set (4.8.0)

[#269](https://github.com/JasperFx/polecat/issues/269) / [#272](https://github.com/JasperFx/polecat/pull/272).
`IDocumentSessionListener.AfterCommitAsync` gains an `IChangeSet` parameter carrying what the commit
wrote — inserted, updated and deleted documents, streams and events:

```csharp
// before (4.7.x)
public Task AfterCommitAsync(IDocumentSession session, CancellationToken token)

// after (4.8.0+)
public Task AfterCommitAsync(IDocumentSession session, IChangeSet commit, CancellationToken token)
```

`IChangeSet` and `IDeletion` live in `Polecat.Services`.

### Changed: subscription change listeners move and widen (4.8.0)

Same issue, the daemon side. `Polecat.Subscriptions.IChangeListener` — one `AfterCommitAsync(token)` —
is replaced by **`Polecat.IChangeListener`**, which mirrors Marten's and has two hooks:

| Hook | Runs | Delivery |
|---|---|---|
| `BeforeCommitAsync(session, commit, token)` | before the projection batch commits | at least once |
| `AfterCommitAsync(session, commit, token)` | after the batch commits | at most once — the right place for cache invalidation |

What that means for your code:

- An implementation of the old interface implements the new one, and takes both hooks.
- `NullChangeListener` moved from `Polecat.Subscriptions` to `Polecat`. A subscription that returns
  `NullChangeListener.Instance` needs only the `using`.
- `ISubscription.ProcessEventsAsync` and `SubscriptionBase.ProcessEventsAsync` now return
  `Task<Polecat.IChangeListener>`.
- **New:** a listener can be registered for every async projection batch with
  `opts.Projections.AsyncListeners.Add(...)`, not only returned from a subscription.

```csharp
// before (4.7.x)
using Polecat.Subscriptions;

public override async Task<IChangeListener> ProcessEventsAsync(EventRange page,
    ISubscriptionController controller, IDocumentOperations operations, CancellationToken token)
{
    // ...
    return NullChangeListener.Instance;
}

// after (4.8.0+) — same body; IChangeListener and NullChangeListener now resolve from Polecat
using Polecat;
```

### Changed: `IWorkTracker.Operations` holds the shared operation type (4.8.0)

[#281](https://github.com/JasperFx/polecat/pull/281) / [#298](https://github.com/JasperFx/polecat/pull/298).
`session.PendingChanges.Operations` is now `IReadOnlyList<Weasel.Storage.IStorageOperation>` rather than
`IReadOnlyList<Polecat.Internal.IStorageOperation>`, because every document and event write now runs on
the shared storage runtime. `IWorkTracker` also now extends `IChangeSet`.

`Polecat.Internal.IStorageOperation` still exists and now extends `Weasel.Storage.IStorageOperation`, so
code that only *reads* the list through the base interface keeps working. Code that typed a variable or
pattern-matched as `Polecat.Internal.IStorageOperation` changes to `Weasel.Storage.IStorageOperation`.

### Changed: `ISerializer`'s members are declared on Weasel's base interface (4.8.0)

[#277](https://github.com/JasperFx/polecat/pull/277). `Polecat.Serialization.ISerializer` now extends
`Weasel.Core.ISerializer`, and `ToJson`, the `FromJson` / `FromJsonAsync` overloads, `Casing` and
`EnumStorage` are declared there instead. The **set of members is unchanged**, so:

- **Calling** a serializer is source-compatible.
- **Implementing** one (`opts.Serializer = new MySerializer()`) is source-compatible with ordinary,
  implicit implementations. Explicit implementations must change their qualifier:
  `Polecat.Serialization.ISerializer.ToJson(...)` becomes `Weasel.Core.ISerializer.ToJson(...)`.
- It is a **binary** break either way: recompile anything built against 4.7.x.

A custom serializer does **not** need to implement `Weasel.Storage.IStorageSerializer`. The built-in
`Serializer` does, and Polecat adapts any other `ISerializer` to it.

### Behaviour changes

Code that still compiles and acts differently, by the release it changed in.

**4.7.0**

- **Auto-assigned `Guid` ids are sequential** ([#245](https://github.com/JasperFx/polecat/pull/245)).
  Polecat used `Guid.NewGuid()`, whose random values fragment SQL Server's clustered
  `uniqueidentifier` index; it now generates ids that sort in insertion order. They remain unique, but
  they are **predictable** — do not hand an auto-assigned id out as an unguessable token.
- **`CorrelationId` / `CausationId` are seeded from `Activity.Current`** when a session opens
  ([#250](https://github.com/JasperFx/polecat/pull/250)), as Marten does. With
  `opts.Events.EnableCorrelationId` / `EnableCausationId` on, events now carry trace ids where they
  were previously null. A value you set explicitly still wins.
- **`Patch().Set()` honours `EnumStorage`** ([#264](https://github.com/JasperFx/polecat/pull/264)).
  Under `EnumStorage.AsString` a patched enum is now written as its name; it was written as an integer
  while the rest of the document held names. Documents patched before upgrading keep the integer.
- **`Patch().Set()` accepts `DateTime`, `DateTimeOffset`, `DateOnly` and `TimeOnly`**
  ([#265](https://github.com/JasperFx/polecat/pull/265)).

**4.7.1**

- **`AutoCreate.None` is honoured at runtime** ([#268](https://github.com/JasperFx/polecat/pull/268)).
  The async daemon's storage ensure, Hi-Lo's `pc_hilo` and the master-table tenancy's `pc_tenants` were
  each still being provisioned on first use under `None`. They no longer are — so a store that was
  silently relying on that now has to provision those objects itself, as `None` always said.

**4.8.0**

- **Single-tenant document tables have no `tenant_id` column**
  ([#234](https://github.com/JasperFx/polecat/issues/234) / [#303](https://github.com/JasperFx/polecat/pull/303)),
  matching Marten. Existing tables keep theirs — defaulted and no longer modeled — so there is **no
  migration**. But the implicit tenant filter is now conjoined-only, so on a single-tenant store
  `ForTenant(...)`, `AnyTenant()` and `TenantIsOneOf(...)` **no longer filter documents**. If you were
  using `ForTenant` on a store without conjoined tenancy to keep documents apart, configure conjoined
  tenancy.
- **`[JsonPropertyName]` and `[JsonStringEnumMemberName]` are honoured by LINQ and patching**
  ([#270](https://github.com/JasperFx/polecat/issues/270) / [#271](https://github.com/JasperFx/polecat/pull/271)).
  A renamed member was stored under its JSON name but queried and patched under its CLR name, so
  predicates matched nothing and patches wrote a second, stray key. Both now use the stored name.
  ⚠️ Stray keys an earlier patch wrote are still in those documents.

### What 5.0.0 itself changed

Nothing in the public API (see the top of this section). Internally, the event append path moved onto
the shared storage runtime ([#306](https://github.com/JasperFx/polecat/pull/306)–[#312](https://github.com/JasperFx/polecat/pull/312)),
and Polecat's own inline `SqlCommand` append was deleted once the whole suite passed on the new one.
It went in only once it was at parity — the whole suite passed with it as the only path — so appends
behave as they did. An `Events.UseClosedShapeEventStorage` opt-in
existed briefly during that work; it was added and removed between 4.8.0 and 5.0.0, so no published
release ever had it.

The rest of 5.0.0 moved the remaining document paths onto the same runtime — batched loads, bulk
insert with and without version checks, set-based delete and undelete
([#313](https://github.com/JasperFx/polecat/pull/313)–[#317](https://github.com/JasperFx/polecat/pull/317)) —
and bumped JasperFx to 2.24.1 and Weasel to 9.16.2.

### Schema changes in 4.7 and 4.8

- **Strong-typed id columns use the inner type** (4.8.0,
  [#296](https://github.com/JasperFx/polecat/issues/296) / [#302](https://github.com/JasperFx/polecat/pull/302)).
  A document with a `Guid`-, `int`- or `long`-backed id wrapper got a `varchar(250)` id column, and
  Lightweight and IdentityMap reads of it threw `InvalidCastException`. The column is now
  `uniqueidentifier`, `int` or `bigint`. An existing table is **converted in place, data preserved** —
  drop the primary key, alter the column, re-add it — by the lazy schema ensure on first access to that
  document type. Because it is part of that ensure, a store running `AutoCreate.None` has to apply the
  column change itself. String-backed wrappers keep `varchar(250)`.
- **Index and foreign-key computed columns changed expression** (4.7.0,
  [#236](https://github.com/JasperFx/polecat/issues/236) / [#246](https://github.com/JasperFx/polecat/pull/246))
  to `JSON_VALUE(data, '$.path' RETURNING type)` on native `json` storage, so the persisted column and
  the LINQ predicate stay textually identical and the index stays seekable. That is still the form
  today. Before 5.32.0 these columns were created outside Weasel's schema model, so an existing
  column was not reconciled to a changed expression; from 5.32.0 they are modeled and a migration
  does reconcile them.

## Key Changes in 4.0.0

Polecat 4.0 ships in lockstep with [Marten 9.0](https://martendb.io) and [JasperFx 2.0](https://github.com/JasperFx/jasperfx/issues/215) as part of the [Critter Stack 2026](https://github.com/JasperFx/jasperfx/issues/217) release wave. The 4.0 line builds on the same JasperFx 2.0 / JasperFx.Events 2.0 / Weasel 9.0 release-candidate matrix that Marten 9 consumes — this is the consolidation cycle, not a rewrite. Most upgrades are pin bumps; the breaking surface is small and localized, and the bulk of the rc-line dedup work is source-compatible for typical applications (see [rc dedup-wave relocations](#rc-dedup-wave-relocations)).

### Foundation pin bumps

Polecat 4 consumes the 2026-wave release-candidate line for the shared substrate. Update your `Directory.Packages.props` (or the equivalent in your csproj):

| Package | 3.x | 4.0 (current rc) |
|---|---|---|
| `JasperFx` | `1.31.0` | `2.0.0-rc.3` |
| `JasperFx.Events` | `1.36.0` | `2.0.0-rc.3` |
| `JasperFx.Events.SourceGenerator` | `1.4.0` | `2.0.0-rc.3` |
| `JasperFx.SourceGeneration` *(transitive, but pin centrally)* | *(no equivalent)* | `2.0.0-rc.3` |
| `Weasel.SqlServer` | `8.15.2` | `9.0.0-alpha.8` |
| `Weasel.EntityFrameworkCore` | `8.15.2` | `9.0.0-alpha.8` |

Polecat 4 itself is at `4.0.0-rc.2` (the consolidation wave converged through an alpha series into the rc line). The four `JasperFx.*` packages move as a matrix and must be pinned to the **same** rc together; the two `Weasel.*` packages share their own version and currently trail one wave behind on `alpha.8` (the rc.3 line resolves cleanly against them). Keep all six in one renovate/dependabot group. Expect a final tick to the matched `9.0`/`2.0` GA set as the 2026 wave closes out.

Polecat does not need `JasperFx.RuntimeCompiler`, directly or transitively: projection dispatch is source-generated. Don't add it to your pins on Polecat's account.

Target frameworks (`net9.0;net10.0`) are unchanged from late Polecat 3.x; .NET 8 was already dropped before Polecat 3.2.

### Dedup audit relocations

The Marten ↔ Polecat dedup audit ([JasperFx/jasperfx#218](https://github.com/JasperFx/jasperfx/issues/218)) consolidated several enums that had parallel definitions in Polecat and Marten into the canonical Weasel / JasperFx homes. The relocations are mechanical — same values, different namespace.

#### `Polecat.BulkInsertMode` → `Weasel.Core.BulkInsertMode`

[#50](https://github.com/JasperFx/polecat/pull/50), audit row [weasel#264](https://github.com/JasperFx/weasel/issues/264).

Third-party consumers that referenced `Polecat.BulkInsertMode` by full name need to update their `using` directive:

```csharp
// before (Polecat 3.x)
using Polecat;
await store.Advanced.BulkInsertAsync(docs, BulkInsertMode.OverwriteExisting);

// after (Polecat 4.0)
using Weasel.Core;
await store.Advanced.BulkInsertAsync(docs, BulkInsertMode.OverwriteExisting);
```

The enum gained a fourth value — `OverwriteIfVersionMatches` — that did not exist on the Polecat 3.x enum. See the new-behavior section below.

#### `Polecat.Storage.CascadeAction` → `Weasel.Core.CascadeAction`

[#47](https://github.com/JasperFx/polecat/issues/47) / [#61](https://github.com/JasperFx/polecat/pull/61), audit row 2 in [JasperFx/jasperfx#218](https://github.com/JasperFx/jasperfx/issues/218).

`DocumentForeignKey.OnDelete` is now typed as `Weasel.Core.CascadeAction`. The same four values (`NoAction`, `Cascade`, `SetNull`, `SetDefault`) remain available; Weasel.Core's version additionally exposes `Restrict`. Existing call sites only need a `using Weasel.Core;` addition:

```csharp
// before (Polecat 3.x)
mapping.ForeignKey<User>(x => x.AssigneeId, fk => fk.OnDelete = CascadeAction.Cascade);
//                                          ^ resolved Polecat.Storage.CascadeAction

// after (Polecat 4.0) — add `using Weasel.Core;` to the file
mapping.ForeignKey<User>(x => x.AssigneeId, fk => fk.OnDelete = CascadeAction.Cascade);
//                                          ^ resolves Weasel.Core.CascadeAction
```

#### `Polecat.Metadata.ITenanted` now extends `JasperFx.MultiTenancy.IHasTenantId`

Multi-tenancy dedup audit slice ([jasperfx#224](https://github.com/JasperFx/jasperfx/issues/224), row 1). `Polecat.Metadata.ITenanted` no longer declares its own `TenantId` property — it inherits it from `IHasTenantId`. Polecat-side framework code that accepts `IHasTenantId` now accepts any `ITenanted` document type.

Source-compatible for the typical case (your document class implementing `ITenanted` keeps a single `string TenantId { get; set; }` property and compiles unchanged). Only affects code that referenced the explicit `ITenanted.TenantId` property symbol via reflection or interface forwarding.

#### `Polecat.Exceptions.UnknownTenantException` → `JasperFx.MultiTenancy.UnknownTenantIdException`

Multi-tenancy dedup audit slice ([jasperfx#224](https://github.com/JasperFx/jasperfx/issues/224), row 2). The local `Polecat.Exceptions.UnknownTenantException` was removed; throw sites and consumers use the canonical `JasperFx.MultiTenancy.UnknownTenantIdException`. In Polecat 2.0.0-alpha.7 the JasperFx exception gained a `TenantId` property so consumers can `catch (UnknownTenantIdException ex) { ex.TenantId }` without parsing the message string.

```csharp
// before (Polecat 3.x)
catch (Polecat.Exceptions.UnknownTenantException ex)
{
    var id = ex.TenantId;
}

// after (Polecat 4.0)
catch (JasperFx.MultiTenancy.UnknownTenantIdException ex)
{
    var id = ex.TenantId;
}
```

### rc dedup-wave relocations

The rc.1 → rc.3 cycle finished the [Critter Stack 2026 dedup pillar](https://github.com/JasperFx/jasperfx/issues/214): a batch of types that Polecat and Marten each declared in parallel were consolidated into the canonical JasperFx / Weasel homes ([Polecat #125–#141](https://github.com/JasperFx/polecat/issues/46)). The values, members, and ordinals are unchanged — only the namespace moved.

Inside Polecat the old unqualified names keep resolving (the assembly carries `global using` aliases / empty inheriting interfaces), so the framework's own API surface is unaffected. **The break, if any, is in your code**: if you referenced one of these types by its old `Polecat.*` name — most often by implementing a marker interface on a document class, or by a fully-qualified `catch` / config reference — update the `using` directive (or the fully-qualified name) to the new home.

| Old name (Polecat 3.x / early 4.0) | New canonical home | PR |
|---|---|---|
| `TenancyStyle` *(inline in `StoreOptions`)* | `JasperFx.MultiTenancy.TenancyStyle` | [#127](https://github.com/JasperFx/polecat/issues/127) |
| `Polecat.Metadata.DeleteStyle` | `JasperFx.DeleteStyle` | [#127](https://github.com/JasperFx/polecat/issues/127) |
| `Polecat.Events.Dcb.DcbConcurrencyException` | `JasperFx.Events.DcbConcurrencyException` | [#128](https://github.com/JasperFx/polecat/issues/128) |
| `Polecat.Exceptions.ProgressionProgressOutOfOrderException` | `JasperFx.Events.Daemon.ProgressionProgressOutOfOrderException` | [#128](https://github.com/JasperFx/polecat/issues/128) |
| `Polecat.Metadata.ISoftDeleted` | `JasperFx.Metadata.ISoftDeleted` | [#130](https://github.com/JasperFx/polecat/issues/130) |
| `Polecat.Metadata.IVersioned` | `JasperFx.Metadata.IVersioned` | [#130](https://github.com/JasperFx/polecat/issues/130) |
| `Polecat.Metadata.ITracked` ⚠️ | `JasperFx.Metadata.ITracked` *(non-nullable members — see below)* | [#130](https://github.com/JasperFx/polecat/issues/130) |
| `Polecat.Patching.RemoveAction` | `JasperFx.Events.RemoveAction` | [#131](https://github.com/JasperFx/polecat/issues/131) |
| `Polecat.Patching.IPatchExpression<T>` ⚠️ | `JasperFx.Events.IPatchExpression<T>` *(predicate overloads — see below)* | [#131](https://github.com/JasperFx/polecat/issues/131) |
| `Polecat.Internal.OpenTelemetry.TrackLevel` | `JasperFx.OpenTelemetry.TrackLevel` | [#132](https://github.com/JasperFx/polecat/issues/132) |
| `Polecat.Attributes.IdentityAttribute` *(document `[Identity]` — marks a non-`Id` identity member on a plain document)* | `JasperFx.IdentityAttribute` | [#135](https://github.com/JasperFx/polecat/issues/135) |
| `Polecat.Schema.Identity.Sequences.{ISequence, HiloSettings, IReadOnlyHiloSettings}` | `Weasel.Core.Sequences.*` | [#137](https://github.com/JasperFx/polecat/issues/137) |
| `Polecat.Serialization.{Casing, CollectionStorage, NonPublicMembersStorage, EnumStorage}` | `Weasel.Core.*` | [#137](https://github.com/JasperFx/polecat/issues/137) |
| `Polecat.Exceptions.DocumentAlreadyExistsException` ⚠️ | `JasperFx.DocumentAlreadyExistsException` *(message text — see below)* | [#140](https://github.com/JasperFx/polecat/issues/140) |

The two you are most likely to touch directly are the **document marker interfaces** (`ISoftDeleted` / `IVersioned` / `ITracked` — you implement these on your own document classes) and the **serialization-config enums** (`Casing` / `CollectionStorage` / `NonPublicMembersStorage` / `EnumStorage`, set via `StoreOptions`). Both just need their `using` swapped:

```csharp
// before (Polecat 3.x)
using Polecat.Metadata;
public class Invoice : ISoftDeleted { /* ... */ }

// after (Polecat 4.0)
using JasperFx.Metadata;
public class Invoice : ISoftDeleted { /* ... */ }
```

Three of the relocations carry a behavior change beyond the namespace move:

#### `ITracked` members are now non-nullable

[#130](https://github.com/JasperFx/polecat/issues/130). The lifted `JasperFx.Metadata.ITracked` declares `CorrelationId` / `CausationId` / `LastModifiedBy` as non-nullable `string` (Marten's canonical shape); Polecat's old interface declared them `string?`. If your document class declared those members nullable to match the old interface, the compiler now warns (`CS8766`) that the nullability doesn't line up with the interface. Drop the `?` (and add a default) on the implementing class — the session always copies non-null values onto them:

```csharp
// before
public string? CorrelationId { get; set; }
// after
public string CorrelationId { get; set; } = string.Empty;
```

#### `IPatchExpression<T>` predicate overloads throw on SQL Server

[#131](https://github.com/JasperFx/polecat/issues/131). Polecat adopted Marten's superset `IPatchExpression<T>`, which adds predicate-based overloads — `AppendIfNotExists(expr, element, predicate)`, `InsertIfNotExists(expr, element, predicate, index)`, `Remove(expr, predicate, action)` — and the object-shaped `Rename(string, Expression<Func<T, object>>)` (replacing Polecat's generic `Rename<TElement>`). The predicate variants require translating the predicate into a JSON-array search, which Polecat's `JSON_MODIFY` patch translation does not implement yet, so **they throw `NotSupportedException`** with a message pointing at the supported non-predicate overload. The element/key/index overloads you were already using are unchanged; only the new predicate forms are unimplemented.

Since 6.6 the predicate overloads are translated and no longer throw ([#1270](https://github.com/JasperFx/polecat/issues/1270)); see [Matching Elements by a Predicate](/documents/partial-updates-patching#matching-elements-by-a-predicate).

#### `DocumentAlreadyExistsException` message text changed

[#140](https://github.com/JasperFx/polecat/issues/140). The lifted `JasperFx.DocumentAlreadyExistsException` keeps Polecat's `DocumentType` (Type) and `Id` properties and the `(Type, object)` ctor, so the duplicate-key `catch` path is a near-no-op rebind. But the thrown **`Message`** now uses Marten's FullName-based format — `"Document already exists {FullName}: {id}"` (was `"A document of type '{Name}' with id '{id}' already exists."`). If you assert on or parse `.Message`, update the expectation; assertions on `.DocumentType` / `.Id` are unaffected.

#### Numeric revisions are now strictly-greater, and honoured on insert

[#559](https://github.com/JasperFx/polecat/issues/559), settled by the maintainer ruling on
[jasperfx#785](https://github.com/JasperFx/jasperfx/issues/785). Polecat previously read an explicit
numeric revision as an **equality expectation** — the supplied value had to *match* the stored
revision, and the row then auto-incremented past it — and discarded an explicit revision entirely on
insert. Both are now Marten's and Fisher's rule: an explicit revision is the **target version**,
accepted only when it is **strictly greater** than what is stored, and stored verbatim. A revision of
`0` still means "auto". This affects every document implementing `IRevisioned` or `ILongVersioned`,
and it breaks in two different ways.

**The update path breaks loudly.** The natural read-modify-write spelling now throws:

```csharp
// before (Polecat 3.x / early 4.x): the loaded revision was an equality expectation
session.UpdateRevision(doc, doc.Version);        // now throws ConcurrencyException

// after: name the revision the document is moving TO
session.UpdateRevision(doc, doc.Version + 1);
```

`Store(doc)` passes the document's own `Version` as the target revision, so `Store` on a document
still carrying the revision it was loaded at throws for the same reason. Set `doc.Version = 0` before
storing to take the auto path instead. In exchange, an explicit revision may now **jump** (3 → 10)
and lands at exactly the value named rather than one past it — which is what lets a caller adopt a
revision decided upstream.

**The insert path breaks silently, and this is the one to search your code for.** A document built
with a non-zero `Version` and inserted was previously normalised to revision 1. It is now stored at
that revision:

```csharp
session.Insert(new Order { Id = id, Version = 7 });
// before: the row landed at revision 1
// after:  the row lands at revision 7
```

Nothing throws at the call site. The failure surfaces later, when an `UpdateRevision` computed
against an assumed revision of 1 is refused. The escape hatch is to set `Version = 0` on any document
you are inserting and expecting the store to number for you — which is what a freshly constructed
document does by default, so only code that populates `Version` before a first write is affected.

::: warning
**Negative revisions changed as a side effect.** Polecat's hard-coded insert value used to swallow a
negative `Version` into 1; the new `CASE` stores it verbatim, after which the strictly-greater guard
refuses every write below it. No store range-checks a negative revision and the shared compliance
suite deliberately leaves the case unpinned — treat a negative `Version` as unsupported rather than
as a behavior to rely on.
:::

### Event-sourcing API changes

#### Projections and self-aggregating documents must be `partial`

[JasperFx/jasperfx#276](https://github.com/JasperFx/jasperfx/issues/276) (FEC elimination, Phase 1) removed the FastExpressionCompiler fallback in `JasperFx.Events`'s projection apply-method dispatch. Source-generated dispatchers emitted by [`JasperFx.Events.SourceGenerator`](https://www.nuget.org/packages/JasperFx.Events.SourceGenerator) are now the only path — runtime registration **fails fast** when no `[GeneratedEvolver]` is found for a projection that uses conventional `Apply` / `Create` / `ShouldDelete` methods:

```
JasperFx.Events.Projections.InvalidProjectionException:
  No source-generated dispatcher found for MyApp.MyProjection.
  When using conventional Apply/Create/ShouldDelete methods, the projection class must be
  declared `partial` in an assembly that references the JasperFx.Events.SourceGenerator analyzer,
  or alternatively override Evolve / EvolveAsync / DetermineAction / DetermineActionAsync directly.
```

To clear this exception, **every projection class that uses conventional apply-method discovery must be `partial`**, including:

- Subclasses of `SingleStreamProjection<TDoc, TId>`, `MultiStreamProjection<TDoc, TId>`, `EventProjection`, and `PolecatCompositeProjection`.
- **Self-aggregating document types** registered via `opts.Projections.Snapshot<T>(...)`, queried via `session.Events.AggregateStreamAsync<T>(...)`, or live-projected via `session.Events.FetchLatest<T>(...)` / `FetchForWriting<T>(...)`. The source generator emits a standalone `TEvolver` class for the closed `SingleStreamProjection<T, T.IdType>` runtime instance, and it can only do that when `T` is `partial`.

```csharp
// before (Polecat 3.x — works because of FEC fallback)
public class QuestParty
{
    public Guid Id { get; set; }
    public List<string> Members { get; } = [];

    public static QuestParty Create(QuestStarted e) => new();
    public void Apply(MembersJoined e) => Members.AddRange(e.Members);
}

// after (Polecat 4.0 — `partial` required)
public partial class QuestParty
{
    public Guid Id { get; set; }
    public List<string> Members { get; } = [];

    public static QuestParty Create(QuestStarted e) => new();
    public void Apply(MembersJoined e) => Members.AddRange(e.Members);
}
```

Every assembly that defines such a projection or aggregate also needs to reference the `JasperFx.Events.SourceGenerator` NuGet as an **analyzer-only** package — Polecat itself already pulls it in through `JasperFx.Events` for projection types declared in your store-host project, but any sibling assembly that declares its own projection / aggregate types needs its own reference:

```xml
<ItemGroup>
  <PackageReference Include="JasperFx.Events.SourceGenerator"
                    OutputItemType="Analyzer"
                    ReferenceOutputAssembly="false" />
</ItemGroup>
```

If you have a projection that **cannot** be made `partial` (e.g. a sealed class from a third-party library, or one you want to keep as a non-source-generator path), the escape hatch is to override the dispatch methods directly:

```csharp
public class MyProjection : SingleStreamProjection<MyAggregate, Guid>
{
    public override ValueTask<MyAggregate?> EvolveAsync(
        MyAggregate? snapshot, Guid id, IEvent e, CancellationToken ct)
    {
        // hand-written dispatch — no SG, no FEC
    }
}
```

This matches Marten 9's adoption story for the same JasperFx.Events Phase-1 change. The shared consumer-side contract is JasperFx's, and is documented at greater length in [Projection Apply Dispatch](https://shared-libs.jasperfx.net/codegen/projection-apply-dispatch). To fail the build when the source generator didn't run at all, rather than at the first projection registration, see [Making sure the generator ran at all](https://shared-libs.jasperfx.net/codegen/diagnostics#making-sure-the-generator-ran-at-all). The Polecat-side adoption tracking lives in [Polecat#46](https://github.com/JasperFx/polecat/issues/46), with the audit harness from [#110](https://github.com/JasperFx/polecat/pull/110) standing as the pre-release gate against future SG regressions.

##### Convention-method visibility, identity, and required members

The source generator inspects only **public** instance / static methods. `Apply` / `Create` / `ShouldDelete` methods that were `private` / `internal` / `protected` under Polecat 3.x (the reflective FEC path picked those up) are silently skipped by the SG and trip the fail-fast above. Make them `public`:

```csharp
// before (Polecat 3.x — FEC reflected over non-public members too)
public partial class Quest
{
    public Guid Id { get; set; }
    private void Apply(MembersJoined e) { /* ... */ }   // <-- skipped by SG
}

// after (Polecat 4.0)
public partial class Quest
{
    public Guid Id { get; set; }
    public void Apply(MembersJoined e) { /* ... */ }    // <-- discovered
}
```

The event argument of those conventional methods is identified **by type, not by parameter name**: a parameter typed `IEvent<T>` is the event, otherwise the single concrete parameter that isn't an interface (`IQuerySession` / `IDocumentOperations`), `IEvent`, `CancellationToken`, or the aggregate type. You do **not** need to name it `@event` — `Apply(MembersJoined e)` and `Apply(MembersJoined joined)` are equivalent. A conventional name (`@event`, `event`, `e`, or `ev`) is only consulted to disambiguate a signature with more than one candidate parameter. See [Identifying the Event Parameter](/events/projections/single-stream-projections#identifying-the-event-parameter).

Aggregate identity discovery follows the same convention rule as Marten — by default, the SG looks for a property literally named `Id` (or `<TypeName>Id`). If your aggregate's identity uses a different member name, annotate that member with `[Identity]` from **`JasperFx`** (the same `JasperFx.IdentityAttribute` Polecat uses for document identity — see the [rc dedup-wave relocations](#rc-dedup-wave-relocations) table; it moved out of `Polecat.Attributes` in [#135](https://github.com/JasperFx/polecat/issues/135)):

```csharp
using JasperFx;   // JasperFx.IdentityAttribute — NOT JasperFx.Events

public partial class Quest
{
    [Identity]
    public Guid QuestKey { get; set; }   // <-- explicit identity slot

    public static Quest Create(QuestStarted e) => new() { QuestKey = e.QuestId };
    public void Apply(MembersJoined e) { /* ... */ }
}
```

The source generator matches the identity attribute by simple name, so any attribute named `IdentityAttribute` works — but `JasperFx.IdentityAttribute` is the canonical one. As an alternative to a member-level `[Identity]`, you can declare the identity type explicitly at the class level with `[AggregateIdentity(typeof(TId))]` from `JasperFx.Events.Aggregation` — useful when the identity is a strong-typed id or isn't a simple property.

For aggregates with `required` members, the SG's null-snapshot "create-from-default + apply" branch can't `new T()` directly — `required` members would leave the compiler complaining. Either provide a static `Create(TEvent e)` factory (preferred — gives full control) or use the `default!` init-pattern Marten's guide documents:

```csharp
public partial class Account
{
    public Guid Id { get; set; }
    public required string Owner { get; init; }

    // Preferred: explicit factory — SG calls this, no default! required.
    public static Account Create(AccountOpened e) => new()
    {
        Id = e.AccountId,
        Owner = e.Owner,
    };

    public void Apply(Deposited e) { /* ... */ }
}
```

If no `Create` factory is supplied and the SG falls back to the create-from-default path, the emitted code is `var s = new Account { Owner = default! }; Apply(e, s);` — semantically valid, but the `default!` hands the aggregate over to your `Apply` methods in a partially-initialized state. The factory route is cleaner.

##### Surfaces unaffected by the partial requirement

- **`FlatTableProjection`** — has its own dictionary-keyed dispatch via `Project<TEvent>(...)` / `Delete<TEvent>(...)`, doesn't go through JasperFx.Events apply-method discovery. No `partial` required.
- **`EfCoreSingleStreamProjection<TDoc, TDbContext>` / `EfCoreEventProjection<TDbContext>`** (from `Polecat.EntityFrameworkCore`) — override `DetermineActionAsync` directly, also bypass the SG-required path.

#### Inline-lambda projection registration APIs removed

[JasperFx/jasperfx#276](https://github.com/JasperFx/jasperfx/issues/276) / [#286](https://github.com/JasperFx/jasperfx/issues/286) removed the inline-lambda registration overloads on `EventProjection`, `IAggregationSteps<T, TQuerySession>`, and `JasperFxAggregationProjectionBase` — the source generator cannot dispatch a runtime closure, so these were the last thing keeping FEC reachable. Migrate to conventional method declarations on the projection class:

```csharp
// before (Polecat 3.x)
public class MyEventProjection : EventProjection
{
    public MyEventProjection()
    {
        Project<OrderPlaced>((e, ops) =>
        {
            ops.Store(new OrderSummary { Id = e.OrderId, ... });
        });
    }
}

// after (Polecat 4.0)
public partial class MyEventProjection : EventProjection
{
    public void Project(OrderPlaced e, IDocumentSession ops)
    {
        ops.Store(new OrderSummary { Id = e.OrderId, ... });
    }
}
```

The same shape — `public void Project(TEvent, IDocumentSession)` for inline mutation, plus the conventional `Create` / `Apply` / `ShouldDelete` methods for aggregations — covers everything the lambda APIs used to do. `DeleteEvent<TEvent>()` (no-args, populates the internal delete-types list) and `TransformsEvent<TEvent>()` remain available; only the lambda-taking overloads were dropped.

The migration recipe is identical between Polecat and Marten — see [Marten's migration guide — "Inline-lambda projection registration APIs removed"](https://martendb.io/migration-guide#inline-lambda-removed) for the same content + a longer worked example.

#### `IInlineProjection.ApplyAsync` parameter widening

JasperFx.Events 2.0 widened `IInlineProjection<TOperations>.ApplyAsync(...)` so the `streams` parameter is `IEnumerable<StreamAction>` instead of `IReadOnlyList<StreamAction>` (jasperfx-events#4306). Polecat's built-in projection types (`NaturalKeyProjection`, `FlatTableProjection`) were updated to match; third-party `IInlineProjection<TOperations>` implementors must update their parameter type:

```csharp
// before
public Task ApplyAsync(TOperations operations,
                       IReadOnlyList<StreamAction> streams,
                       CancellationToken cancellation) { ... }

// after
public Task ApplyAsync(TOperations operations,
                       IEnumerable<StreamAction> streams,
                       CancellationToken cancellation) { ... }
```

If your implementation relied on `streams.Count` or indexed access, materialize the parameter once with `.ToList()` at the top of the method — the widening is intentional to give callers room to stream without forcing materialization.

#### `IJasperFxAggregateGrouper.Group` parameter tightening

JasperFx.Events 2.0 promoted the `events` parameter on `IJasperFxAggregateGrouper<TId, TQuerySession>.Group(...)` from `IEnumerable<IEvent>` to `IReadOnlyList<IEvent>` ([jasperfx#201](https://github.com/JasperFx/jasperfx/issues/201)). Polecat does not ship any `IAggregateGrouper` implementations of its own, so most Polecat users see no impact. If your application has custom groupers, update the parameter type — no logic change is required, and you can drop any defensive `events.ToList()` you'd been doing at the top of `Group`:

```csharp
// before
public Task Group(IQuerySession session,
                  IEnumerable<IEvent> events,
                  IEventGrouping<TId> grouping) { ... }

// after
public Task Group(IQuerySession session,
                  IReadOnlyList<IEvent> events,
                  IEventGrouping<TId> grouping) { ... }
```

### New behavior worth flagging

#### `BulkInsertWithVersionAsync` — optimistic concurrency on bulk inserts

[#48](https://github.com/JasperFx/polecat/issues/48) / [#62](https://github.com/JasperFx/polecat/pull/62). The new `BulkInsertMode.OverwriteIfVersionMatches` value (added by the Weasel.Core relocation) is exposed through a dedicated sibling method on `AdvancedOperations` rather than the existing `BulkInsertAsync` surface — the version-check needs per-row expected versions that the versionless overload has no way to thread:

```csharp
var batch = new[]
{
    (new User { Id = userId, FirstName = "Updated" }, expectedVersion: 1L),
    (new User { Id = newUserId, FirstName = "Fresh"  }, expectedVersion: 0L),
};

await store.Advanced.BulkInsertWithVersionAsync(batch);
```

Semantics:

- **Row exists + stored version == expected version** → UPDATE, version bumped to `target.version + 1`.
- **Row does not exist** → INSERT at version 1; the expected version is irrelevant on inserts.
- **Row exists + stored version != expected version** → MERGE is a no-op; after the batch's reader drains, `JasperFx.ConcurrencyException(typeof(T), id)` is thrown for the first mismatched id. Matches the per-row pattern used by `UpdateOperation` / `UpsertOperation`.

Calling the versionless `BulkInsertAsync(docs, BulkInsertMode.OverwriteIfVersionMatches)` overload now throws `InvalidOperationException` pointing callers at `BulkInsertWithVersionAsync` rather than the Polecat-3.x-era `NotSupportedException` stub.

::: warning
The concurrency throw is **best-effort, not transactional.** Matched-and-updated rows in the batch commit before the throw fires; the exception is the signal rather than a rollback. If you need transactional semantics, wrap the call in an outer transaction (`TransactionScope` or your own `BEGIN TRAN` / `ROLLBACK` flow).
:::

#### `FlatTableProjection` column casing on SQL Server

[#49](https://github.com/JasperFx/polecat/pull/49) (Weasel side: `99e40f0 fix(SqlServer): preserve user casing on TableColumn names`, shipped as Weasel 9.0.0-alpha.2). `TableColumn` names declared on a `FlatTableProjection` now preserve the casing you wrote in code; pre-fix the projection was silently lower-casing column names, breaking case-sensitive collations. No user action required — the projection schema is regenerated on next migration.

#### `ILongVersioned` — 64-bit document revisions

[#136](https://github.com/JasperFx/polecat/issues/136) / [#138](https://github.com/JasperFx/polecat/issues/138) (consumes [jasperfx#348](https://github.com/JasperFx/jasperfx/issues/348)). Polecat already supported `JasperFx.IRevisioned` (an `int Version` optimistic-concurrency counter). 4.0 adds the new `JasperFx.ILongVersioned` (`long Version`) for documents whose version is a global event sequence number that can exceed `Int32.MaxValue` — typically `MultiStreamProjection`-derived views. Implement `ILongVersioned` instead of `IRevisioned` on those document types; the store, concurrency check, and read-back all flow the 64-bit value end to end. `IRevisioned` (int) keeps working unchanged for ordinary per-document revision counters.

This required a one-time **schema change** — see below.

#### `StoreOptions.SchemaResolver` — table-name diagnostics surface

[#133](https://github.com/JasperFx/polecat/issues/133) (implements the lifted `JasperFx.Events.IDocumentSchemaResolver`). A new `StoreOptions.SchemaResolver` resolves the database table backing any document, projection, or event-store table — qualified (`[schema].[table]`) or bare. Useful for schema inspection, diagnostics, and projection-coordinator activity tags:

```csharp
var resolver = store.Options.SchemaResolver;
resolver.For<Customer>();          // "[dbo].[pc_doc_customer]"
resolver.ForEvents(qualified: false); // "pc_events"
```

(Named `SchemaResolver` rather than `Schema` because `StoreOptions.Schema` is already Polecat's `SchemaConfiguration`.)

#### Projection-emitted side-effect messages

[#84](https://github.com/JasperFx/polecat/issues/84) / [#98](https://github.com/JasperFx/polecat/pull/98) / [#100](https://github.com/JasperFx/polecat/pull/100). Aggregation projections can now publish side-effect messages through an `IMessageOutbox` / `IMessageBatch`, flushed in the same transaction as the projection's storage writes. This is the foundation for Wolverine integration where a projection raises follow-on messages. Inline projections gained the same side-effect support in [#99](https://github.com/JasperFx/polecat/issues/99) / [#101](https://github.com/JasperFx/polecat/pull/101).

#### Hot-cold async-daemon coordination

[#96](https://github.com/JasperFx/polecat/pull/96), refined through the rc wave ([#117](https://github.com/JasperFx/polecat/issues/117)–[#120](https://github.com/JasperFx/polecat/pull/120), [#126](https://github.com/JasperFx/polecat/issues/126), [#141](https://github.com/JasperFx/polecat/issues/141)). The async daemon now coordinates across nodes: a `ProjectionCoordinator` (built on the lifted `JasperFx.Events.Daemon.ProjectionCoordinatorBase`) negotiates per-shard / per-database leadership via SQL Server `sp_getapplock` (through `Weasel.SqlServer.AdvisoryLock`), so multiple instances of your app run each projection on exactly one node with automatic failover. No configuration change is required for single-node deployments; multi-node deployments get safe hot-cold handover for free. When the daemon is disabled (`DaemonMode.Disabled`, the default), no coordinator distributor is built at all.

### Schema changes

Unlike the 3.x → early-4.0 transition (which touched no table shapes), the `ILongVersioned` work introduced one DDL change:

- **Revision column widened `int` → `bigint`.** [#136](https://github.com/JasperFx/polecat/issues/136). The `version` column on document tables (`pc_doc_*`) is now `bigint` to hold 64-bit `ILongVersioned` values. `IRevisioned` (int) reads downcast transparently. The change ships as a **non-destructive widening migration** — existing `int` columns are `ALTER`ed in place (no drop/recreate, no data loss) on the next schema migration. Run your normal `ApplyAllConfiguredChangesToDatabaseAsync()` / migration step after upgrading; no manual SQL is required.

### AOT / codegen posture

Polecat 4 inherits the same AOT-friendly posture introduced in JasperFx 2.0 ([jasperfx#213](https://github.com/JasperFx/jasperfx/issues/213) AOT pillar, jasperfx#190 `ITypeLoader` abstraction). Polecat itself has been source-generator-first since 3.x — there is no Roslyn runtime-compile path to disable — so:

- `PublishAot=true` is the supported posture for Polecat 4 applications, modulo the usual System.Text.Json `JsonSerializerContext` setup for your document and event types.
- `IsAotCompatible=true` is now set on the Polecat assembly (PR [#67](https://github.com/JasperFx/polecat/pull/67)), and the reflective surfaces of Polecat have been progressively annotated for the trimmer / AOT analyzer — Serialization ([#74](https://github.com/JasperFx/polecat/pull/74)), ProjectionReplay ([#75](https://github.com/JasperFx/polecat/pull/75)), LINQ extension/provider surface ([#76](https://github.com/JasperFx/polecat/pull/76)), Storage / Registry / EventStoreExplorer ([#77](https://github.com/JasperFx/polecat/pull/77)), and the class-level → call-site refactor of the remaining reflective surface ([#107](https://github.com/JasperFx/polecat/pull/107)).
- **FastExpressionCompiler is no longer pulled in transitively** through `JasperFx.Events` ([jasperfx#276](https://github.com/JasperFx/jasperfx/issues/276)). Projection apply-method dispatch routes exclusively through `[GeneratedEvolver]` outputs from `JasperFx.Events.SourceGenerator` — see the **"Projections and self-aggregating documents must be `partial`"** section above for the consumer-side migration.
- An AOT smoke-test consumer ([Polecat.AotSmoke](https://github.com/JasperFx/polecat/tree/main/src/Polecat.AotSmoke), PR [#106](https://github.com/JasperFx/polecat/pull/106)) ships with the repo and runs in CI with `WarningsAsErrors` covering `IL2026 / IL2046 / IL2055 / IL2065 / IL2067 / IL2070 / IL2072 / IL2075 / IL2090 / IL2091 / IL2111 / IL3050 / IL3051`. Regressions in Polecat's AOT-clean surface fail the build.

### Publishing AOT

Polecat 4 applications target the same Critter Stack 2026 AOT pre-gen flow Marten 9 uses — Polecat is a thin consumer of `JasperFx.Events`, so the consumer-side recipe (csproj flags, `WarningsAsErrors=IL*` set, source-generator-backed `ISerializer` swap, projection-class partial requirement, smoke-test pattern) lives in JasperFx's docs rather than being forked here:

- **[Publishing AOT with JasperFx](https://shared-libs.jasperfx.net/codegen/aot)** — the end-to-end Critter Stack guide. Read this first.
- **[Marten's AOT publishing walkthrough](https://martendb.io/configuration/aot-publishing)** — longer worked example with full csproj + program snippets. Polecat-applicable apart from the Marten-specific service registrations.

Polecat-specific call-outs:

- **`Polecat.AotSmoke`** ([source](https://github.com/JasperFx/polecat/tree/main/src/Polecat.AotSmoke), originally [PR #106](https://github.com/JasperFx/polecat/pull/106)) ships in-tree as the canonical AOT consumer example. The csproj sets `IsAotCompatible=true` + `TrimMode=full` and promotes IL2026 / IL2046 / IL2055 / IL2065 / IL2067 / IL2070 / IL2072 / IL2075 / IL2090 / IL2091 / IL2111 / IL3050 / IL3051 to errors — any regression in Polecat's AOT-clean surface fails the build.
- **`IsAotCompatible=true`** is set on `Polecat.csproj` itself, plus both shipping extension packages — `Polecat.AspNetCore` and `Polecat.EntityFrameworkCore` (mirrors Marten PR [#4468](https://github.com/JasperFx/marten/pull/4468)'s per-extension audit). Both flagged carry method-level annotations that name the AOT-hostile upstream APIs they wrap:
  - `Polecat.AspNetCore` — `StreamMany<T>` / `StreamOne<T>` / `StreamAggregate<T>` `ExecuteAsync` overrides carry `[RequiresDynamicCode]` + `[RequiresUnreferencedCode]` for the `JsonSerializer.SerializeToUtf8Bytes<T>` reflective overloads; `McpEndpointExtensions` class-level RUC/RDC for the JSON-RPC payload serialization in `MapPolecatMcp` (both removed in 6.0). AOT consumers building Minimal-API endpoints can return `new StreamMany<MyDoc>(query)` from a `[RequiresDynamicCode]`-annotated endpoint, or supply a `JsonSerializerContext` and write a custom `IResult`.
  - `Polecat.EntityFrameworkCore` — `TDoc` type parameters carry the full EF Core entity DAM set (`PublicConstructors | NonPublicConstructors | PublicFields | NonPublicFields | PublicProperties | NonPublicProperties | Interfaces`) matching `DbContext.Find<TEntity>` requirements; `TDbContext` parameters carry `PublicConstructors` matching `Activator.CreateInstance(typeof(TDbContext), ...)`. Concrete closed generics (`EfCoreSingleStreamProjection<MyEntity, MyDbContext>`) satisfy these implicitly.
- **`Polecat.AotSmoke`** also references both extensions and exercises a constructor / `typeof()` from each, so a future annotation regression in either extension trips the smoke build before downstream consumers see it.
- The **post-#276 fail-fast** semantics apply identically to AOT consumers — a projection registered without a `[GeneratedEvolver]` dispatcher throws `InvalidProjectionException` at host build (not at runtime via FEC fallback like Polecat 3.x). The remediation is the same as the non-AOT story — see the [SG-only projection apply dispatch](#projections-and-self-aggregating-documents-must-be-partial) section above.

### Out of scope (no Polecat 4 change)

- **Obsolete API removals.** A grep of the 3.x codebase for `[Obsolete]` declarations returned no matches; the 4.0 release does not remove any APIs that were obsoleted in 3.x.
- **Schema migrations.** The only `pc_*` table-shape change in the whole 3.x → 4.0 line is the document `version` column widening to `bigint` — covered in [Schema changes](#schema-changes) above, applied non-destructively by the normal migration step. Everything else (event store, streams, tags, hilo, snapshots) is unchanged; a 3.x database upgrades in place.

### Dependency lockstep

Polecat 4 ships in lockstep with the rest of the Critter Stack 2026 wave. The supported pairings are:

| Polecat | Marten | JasperFx | JasperFx.Events | Weasel |
|---|---|---|---|---|
| 4.0 | 9.0 | 2.0 | 2.0 | 9.0 |

Mixing major versions across products is unsupported in this wave (the dedup work moves abstractions between assemblies and ABI-binds them to specific majors). If you upgrade Polecat to 4.0, plan to upgrade Marten and Weasel-side dependencies to their 9.0 lines at the same time.

## References

- [Polecat 4.0 master plan](https://github.com/JasperFx/polecat/issues/46)
- [Critter Stack 2026 umbrella](https://github.com/JasperFx/jasperfx/issues/217)
- [Marten 8 → 9 migration guide](https://martendb.io/migration-guide)
- [JasperFx 2.0 master plan](https://github.com/JasperFx/jasperfx/issues/215)
