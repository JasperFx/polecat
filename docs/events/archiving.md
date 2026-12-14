# Archiving Streams

Polecat supports archiving event streams to logically remove them from active queries without permanently deleting the data.

## Archiving a Stream

```cs
session.Events.ArchiveStream(streamId);
await session.SaveChangesAsync();
```

This sets `is_archived = 1` on both the `pc_streams` and `pc_events` tables for the stream.

## Effects of Archiving

When a stream is archived:

- **Archived events are left out of event reads unless you opt in.** The rows stay in `pc_events`, but
  `FetchStreamAsync`, `QueryAllRawEvents()`, `QueryRawEvents()`, `QueryEventsAsync`, `QueryEventData<T>`,
  `QueryRawEventDataOnly<T>`, `LoadAsync`, live aggregation and tag queries all read past them. See
  [Reading archived events](#reading-archived-events).
- The async daemon's event loader skips archived events
- `FetchStreamStateAsync` and `QueryStreamStates()` still answer for the stream, with `IsArchived` set
- Attempting to append to an archived stream throws `ArchivedStreamException`
- `ApplyEventDataMasking` still reaches it, because archiving a stream doesn't erase it

The append refusal is raised at `SaveChangesAsync()`, when Polecat reads the stream's state, and it
names the way back:

> Event stream 'a1b2…' is archived and cannot be appended to. Call UnArchiveStream to reopen it, or
> start a new stream.

The exception is `JasperFx.Events.ArchivedStreamException`, the type Marten, Polecat and Fisher all
throw, so store-agnostic code needs one catch.

::: warning
Masking reaches archived streams from every source: both kinds of `IncludeStream`, and `IncludeEvents`
unless your filter rules them out itself with `IsArchived`.

Before this was fixed, masking left archived rows out, so protected data stayed in place while the pass
reported success. If you relied on masking for data that was archived when you ran it, run the same
`ApplyEventDataMasking` call again after upgrading. That also runs your rules again over everything the
first pass reached, so if a rule isn't safe to run twice, such as one that draws a new pseudonym, add
`x.IsArchived` to the filter of an `IncludeEvents` that still names the same subject, like
`IncludeEvents(x => x.StreamId == streamId && x.IsArchived)`. Never use `x.IsArchived` as the whole
filter for this, which masks every archived event in the store.
:::

## Hot/Cold Storage Partitioning {#hot-cold-storage-partitioning}

Polecat can put `pc_events` on a SQL Server partition scheme by `is_archived`, so archived events sit in a partition
of their own. This is off by default. With it on, archiving a stream moves its events out of the active partition, so
the part of `pc_events` that your appends, reads and the async daemon work against only holds the streams still in
use.

::: tip Turn it on if your system archives whole streams
We strongly recommend turning this on when your system archives whole streams that are rarely read afterward: closed
accounts, completed orders, finished workflows. The active partition then stays the size of your live data instead of
growing with your whole history, which is the point of archiving those streams. If your system rarely or never
archives a stream, leave it off. You would pay its cost on every write and get nothing back.
:::

```cs
opts.EventGraph.UseArchivedStreamPartitioning = true;
```

With it on, the clustered primary key of `pc_events` is `(seq_id, is_archived)` on the partition scheme, and each
[DCB tag table](/events/dcb) has `is_archived` in its primary key and no foreign key to `pc_events`, so Polecat deletes
tag rows itself wherever it deletes events. `pc_streams` is never partitioned, so an archived stream's id still can't
be reused. It cannot be combined with [per-tenant event partitioning](/events/multitenancy) (`UseTenantPartitionedEvents`),
because a SQL Server table has only one partition scheme; setting both is refused.

::: warning Turning it on rewrites pc_events
On an existing store, the first schema migration after you turn it on moves `pc_events` onto the partition scheme in
place ([#1041](https://github.com/JasperFx/polecat/issues/1041)). It rebuilds the clustered primary key on the scheme,
which moves every row, and archived streams' events land in the archived partition. That rewrites the whole table,
twice over, so it takes time and transaction log space in proportion to the table. Run it through `db-patch` in a
maintenance window on a large store. Turning it off again is the same rewrite.
:::

### What it costs

Partitioning is not free: every write to `pc_events` goes to a partition through the partition scheme, and the
clustered key carries `is_archived`. Polecat's cost has not been measured on its own yet. Marten measured a cost of the
same kind on PostgreSQL ([Marten's numbers](https://martendb.io/events/archiving#what-it-costs)), largest on bulk
loading and smaller on everyday appends. Expect something similar in kind on SQL Server, and measure your own workload
before and after turning it on.

## Unarchiving a Stream

Restore an archived stream — this is what the refusal above points you at:

```cs
session.Events.UnArchiveStream(streamId);
await session.SaveChangesAsync();
```

This sets `is_archived = 0` on both tables, making the stream active again. The stream keeps the
version it had, so an append at an expected version or through `FetchForWriting` builds on it.
Unarchiving a stream that isn't archived, or doesn't exist, does nothing.

`UnArchiveStream(Guid)` and `UnArchiveStream(string)` are also on the shared
`JasperFx.Events.IEventStoreOperations`, next to `ArchiveStream`, so code written against that interface
rather than against Polecat can reopen a stream too.

## Reading archived events

Archived events are filtered out unless you ask for them, as on Marten and Fisher. There are two ways to
ask, both in a predicate over `IEvent`, on `QueryAllRawEvents()` or `QueryRawEvents()`:

<!-- snippet: sample_polecat_reading_archived_events -->
<a id='snippet-sample_polecat_reading_archived_events'></a>
```cs
// Live and archived events together. MaybeArchived() is in Polecat.Events.Archiving.
var everything = await session.Events.QueryAllRawEvents()
    .Where(x => x.MaybeArchived() && x.StreamId == streamId)
    .ToListAsync();

// Naming IsArchived replaces the implicit filter, so this finds only archived events...
var archived = await session.Events.QueryAllRawEvents()
    .Where(x => x.IsArchived && x.StreamId == streamId)
    .ToListAsync();

// ...and this finds only live ones.
var live = await session.Events.QueryAllRawEvents()
    .Where(x => !x.IsArchived && x.StreamId == streamId)
    .ToListAsync();
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/archived_events_are_opt_in_tests.cs#L114-L129' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_reading_archived_events' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Naming `IsArchived` replaces the implicit `is_archived = 0` rather than sitting beside it, so a predicate
answers for itself. What counts:

- **Any predicate that filters rows.** `Where`, and the predicate of a terminal such as `CountAsync`,
  `AnyAsync` or `FirstOrDefaultAsync`, wherever it sits in the chain.
- **Either side of an `||`.** `x.IsArchived || x.Version == 1` finds every archived event and every first
  event. `!x.IsArchived || x.Version == 1` also finds the first event of an archived stream, because naming
  `IsArchived` took the implicit filter away.
- **Not `OrderBy` or `Select`.** They name the member without filtering anything, so archived events stay
  out.

[`AggregateToAsync`](/events/querying#aggregatetoasync) folds what its query matched, so it reaches archived
events through the same predicates.

`FetchStreamAsync`, `LoadAsync` and `QueryEventsAsync(EventQuery)` have no opt-in, so read an archived stream
through one of the predicates above. Neither do `QueryEventData<T>` and `QueryRawEventDataOnly<T>`, because
those predicates are over the event body, which cannot speak for the row. An `IsArchived` member on the body
itself has no effect on archiving. The `IEventStore` explorer's `ReadStreamAsync` is a diagnostic read and
shows archived events, as it does on Marten and Fisher.

## Tombstoning (Deleting a Stream)

`ArchiveStream` hides a stream but keeps every row. When the rows have to actually go, for test or
demo data, a stream started in error, or a purge job, `TombstoneStream` is the hard delete: it removes
the stream and every event in it from the database.

::: tip
A tombstone deletes the stream's rows from the live database and nothing else. Projected documents,
backups and the transaction log keep what they had. For a GDPR erasure request, see
[Personal Data and GDPR Erasure](/events/personal-data).
:::

<!-- snippet: sample_polecat_tombstone_stream -->
<a id='snippet-sample_polecat_tombstone_stream'></a>
```cs
await using var session2 = theStore.LightweightSession();

// Queues a hard DELETE of the stream, its events and their tag rows.
// Nothing touches the database until SaveChangesAsync()
session2.Events.TombstoneStream(streamId);
await session2.SaveChangesAsync(TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/tombstone_stream_tests.cs#L23-L30' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_tombstone_stream' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

There is an overload for each stream identity, `TombstoneStream(Guid)` and `TombstoneStream(string)`;
use the one that matches `StreamIdentity`.

::: warning
Tombstoning permanently `DELETE`s the stream record and all associated events from the database. This
cannot be undone, and unlike `ArchiveStream` there is no `UnArchiveStream` to bring it back.
:::

What to expect:

- **It is queued.** Like `ArchiveStream` and `Append`, `TombstoneStream` only adds an operation to the
  session's unit of work. The `DELETE` runs when you call `SaveChangesAsync()`, in the same transaction
  as anything else in that session, and discarding the session without saving deletes nothing.
- **The whole stream goes.** The row in `pc_streams` and every row for that stream in `pc_events` are
  deleted. The stream's [DCB tag rows](/events/dcb) go with them, through a cascade or, under
  `UseArchivedStreamPartitioning`, a delete of their own. So do its natural key rows, through a
  cascade or, under conjoined tenancy, a delete of their own, which frees the key for a new stream.
- **Tag values go when nothing carries them any more.** `pc_dcb_tag_version` keeps a row per tag value,
  with the value as text. A tombstone deletes the row of each tag on the stream that no other stream in
  the tenant carries, in the same transaction, and it never creates one. See
  [what a tombstone erases](/events/dcb#what-a-tombstone-erases).
- **It conflicts with a boundary that read the stream's tags.** A boundary that read them throws
  `DcbConcurrencyException` on save instead of saving a decision made from events that are gone, whether
  the tag's row was moved, deleted or never existed. The retry reads the stream as deleted.
- **It is tenant-scoped.** Only the stream in the session's tenant is deleted. Under conjoined
  tenancy, a stream with the same id in another tenant is untouched.
- **A missing stream is a no-op.** Tombstoning a stream that does not exist, or was already deleted,
  is not an error.
- **The id can be reused.** After the delete, you can start a new stream with the same identity.
- **Sequence numbers are not reused.** The deleted events leave a gap in the event sequence, and new
  events keep counting up from the high-water mark. A tombstoned stream can never hide later events
  from an async projection.
- **Projected documents are left alone.** Tombstoning deletes events, not the documents that
  projections already built from them. If an aggregate snapshot or read model should go too, delete
  it in the same session (for example with `session.Delete<T>(id)`) so both land in one transaction.

`TombstoneStream` is part of the shared `JasperFx.Events.IEventStoreOperations` contract as of
JasperFx 2.90.0, the same surface Marten implements, so store-agnostic code can call it through
`IEventStoreOperations` without referencing Polecat. Polecat's behaviour is pinned by the shared
`StreamTombstoningCompliance` suite.

## Archiving vs Tombstoning

| Operation | Reversible | Data Preserved | Use Case |
| :--- | :--- | :--- | :--- |
| Archive | Yes | Yes | Soft removal, compliance holds |
| Tombstone (`TombstoneStream`) | No | No | Purges, test data, cleanup |

::: tip Archiving is not erasure
Neither archiving, tombstoning nor compacting erases personal data. Each one leaves a copy somewhere:
in projections, in backups, or in the transaction log. The Critter Stack's answer to a GDPR erasure
request is crypto-shredding with [Tayra](https://tayra.dev). See
[Personal Data and GDPR Erasure](/events/personal-data).
:::

## Compacting a Stream

Compaction is the third option in that table: it replaces a stream's history with a single
`Compacted<T>` snapshot event and deletes the events it folded. The stream keeps its version, so
appending carries on as before, but a fold no longer has to replay everything below the compaction
point — `Compacted<T>` fast-forwards it.

```cs
await using var session = store.LightweightSession();
await session.Events.CompactStreamAsync<Freighter>(streamId);
await session.SaveChangesAsync();
```

Like every other session operation, the typed overload only *queues* the work — the replace, the
deletes and the compaction watermark all land on `SaveChangesAsync()`.

::: warning
Compaction `DELETE`s the events it folds. What survives is the snapshot inside the marker, so an
aggregate that cannot be rebuilt from that snapshot alone cannot be rebuilt at all. Use
`StreamCompactingRequest<T>.Archiver` to copy the events somewhere first if you need them.
:::

Compacting deletes events, so Polecat refuses to compact a stream while any asynchronous projection or subscription
has not processed its events yet. `CompactStreamAsync()` throws an `InvalidOperationException` naming the projections
and subscriptions that are behind, and nothing is compacted; compact again once they caught up. A projection or
subscription that has never run counts as behind. The one exception is a single stream projection of the type you are
compacting to, which reads the `Compacted<T>` snapshot instead of the deleted events. Before this check, a multi-stream
projection or a subscription (Wolverine's event forwarding included) that was behind never saw the compacted events
at all ([#1086](https://github.com/JasperFx/polecat/issues/1086)).

Being past an event isn't always proof of having seen it. When the async daemon's high water mark skips a sequence
range, an event can still commit late inside that range, after every projection moved past it. The daemon's late
event recovery checks a skipped range for such events for `LateEventDetectionWindow` (one hour by default) after the
skip. Until it's done, Polecat also refuses to compact a stream whose events sit in the gaps of that range, and the
exception names the skip, its range, and when recovery will close it
([#1099](https://github.com/JasperFx/polecat/issues/1099)). This only applies with `Projections.EnableLateEventDetection`
on, which is off by default since Polecat 6.2: without it nothing closes a skip and nothing looks for the late event, so
waiting could not help ([#1226](https://github.com/JasperFx/polecat/issues/1226)).

An archiver can be closed over either `IDocumentOperations` or `IDocumentSession`. If you set one that
Polecat cannot call, `CompactStreamAsync` throws an `InvalidOperationException` and nothing is
compacted, because the alternative is deleting the events without archiving them.

::: warning
A stream that folds to no aggregate is left alone. That is a stream deleted by its own aggregate
through `ShouldDelete`, at the cutoff you asked for if you set one. `CompactStreamAsync` queues nothing
for it, doesn't call the archiver, and doesn't record a compaction watermark.

Before this was fixed, compacting such a stream replaced its whole history with a `Compacted<T>` event
holding a null snapshot, and nothing threw. The deleted events can only come back from a backup, or
from wherever your archiver copied them to.
:::

### Compacting without a compile-time type

`IEventStore.CompactStreamAsync` is the untyped overload. It reads the stream's recorded aggregate
type from `pc_streams` and closes the typed operation over it, which is the only form available to a
caller holding a runtime `Type` — a compaction policy that selects streams by aggregate type, for
instance, or a tool with a "compact this stream" button:

```cs
var streams = ((IEventStore)store).OpenReadOnlyEventStore().QueryStreamStates();

var overgrown = await streams
    .Where(x => x.AggregateType == typeof(Freighter) && x.Version - x.CompactedVersion > 500)
    .ToListAsync();

foreach (var state in overgrown)
{
    // Resolves Freighter from the stream state, and commits on its own
    await ((IEventStore)store).CompactStreamAsync(state.Id, cancellationToken);
}
```

Two differences from the typed overload are worth knowing:

- It opens and commits its own session, so there is no `SaveChangesAsync()` to call.
- It needs an aggregate type on the stream. A stream started with `StartStream<T>()` records one; a
  stream started without a type has nothing to resolve, and the call is refused rather than silently
  doing nothing. Name the type explicitly with `CompactStreamAsync<T>` in that case.

`StreamState.CompactedVersion` is the watermark the last compaction reached, so
`Version - CompactedVersion` is the stream's un-compacted growth — which is what makes a policy like
the one above idempotent instead of re-compacting the same streams on every pass.

### Compacting a stream in one tenant's scope

Both untyped overloads take an optional tenant id. The stream-state read and the compaction itself
then run on a session opened for that tenant, which is the action-side twin of
`OpenReadOnlyEventStore(tenantId)`:

```cs
var streams = ((IEventStore)store).OpenReadOnlyEventStore("blue").QueryStreamStates();

var overgrown = await streams
    .Where(x => x.Version - x.CompactedVersion > 500)
    .ToListAsync();

foreach (var state in overgrown)
{
    await ((IEventStore)store).CompactStreamAsync(state.Id, "blue", cancellationToken);
}
```

Pass this overload whenever the selector was tenanted, and the tenant-less one only for a
single-tenanted store. A policy that selects a tenant's streams through the tenanted reader and then
calls the tenant-less action is reading and writing in two different scopes: on a conjoined store the
action looks for those stream ids in the *default* tenant's partition, where they are not visible and
are reported as missing, and on a store whose default tenant is disabled the call is refused
outright. A null or empty tenant id means the default tenant, matching the reader.
