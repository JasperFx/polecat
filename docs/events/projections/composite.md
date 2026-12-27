# Composite Projections

Composite projections orchestrate multiple projection stages that must run in a specific order. Within each stage, projections can run in parallel.

## How It Works

A composite projection defines stages:

1. **Stage 1**: Projections A and B run in parallel
2. **Stage 2**: Projection C runs after Stage 1 completes (it depends on A and B)
3. **Stage 3**: Projections D and E run in parallel after Stage 2

All stages share a single `IProjectionBatch` that is flushed to SQL Server **once**,
after every stage has run. This is what makes a composite update atomic.

## Defining a Composite Projection

```cs
opts.Projections.CompositeProjectionFor("OrderComposite", composite =>
{
    composite.Add<OrderProjection>();                  // stage 1
    composite.Add<InventoryProjection>();              // stage 1 (parallel)
    composite.Add<DashboardProjection>(stageNumber: 2); // stage 2 (depends on stage 1)
});
```

You can also register self-aggregating snapshot projections directly:

```cs
opts.Projections.CompositeProjectionFor("OrderSnapshots", composite =>
{
    composite.Snapshot<Order>();                  // stage 1
    composite.Snapshot<OrderSummary>(stageNumber: 2);
});
```

## Lifecycle

Composite projections always run asynchronously. They flow through the standard async daemon, so you must enable it on the host:

```cs
builder.Services.AddPolecat(opts =>
{
    opts.Connection("...");
    opts.Projections.CompositeProjectionFor("OrderComposite", composite =>
    {
        composite.Add<OrderProjection>();
        composite.Add<DashboardProjection>(2);
    });
})
.AddAsyncDaemon(DaemonMode.Solo)
.ApplyAllDatabaseChangesOnStartup();
```

## Thread Safety

The `PolecatProjectionBatch` used by composite projections uses `ConcurrentBag` and `ConcurrentQueue` internally to safely handle parallel projections within a stage.

## Cross-stage document visibility

::: warning
A downstream stage **cannot** see the document writes of an upstream stage by issuing
a SQL query against `IQuerySession` — those writes are still queued on the shared
in-memory projection batch and have not been committed yet. The query goes to SQL
Server, which has not received them.
:::

All stages of a composite share one `IProjectionBatch` that flushes once, after every
stage has run. This is what makes a composite atomic, but it also means that during a
later stage's `EnrichEventsAsync`, the document writes produced by earlier stages are
still queued in memory. A query like:

```cs
// Inside a stage-2 projection's EnrichEventsAsync — DOES NOT see Order
// rows written by an upstream stage-1 projection in this same batch
var orders = await querySession.Query<Order>().ToListAsync();
```

will return only what was committed by **previous** batches. During a projection
rebuild, where every event is replayed from scratch, neither the upstream nor the
downstream documents have been committed yet, so the query returns an empty result.

Polecat (via JasperFx.Events 1.35.0+) supports four ways for a downstream stage to
consume upstream stage output:

* **`Updated<T>` and `ProjectionDeleted<T, TId>` synthetic events.** When an upstream
  `SingleStreamProjection<T>` or `MultiStreamProjection<T>` updates or deletes a
  document, JasperFx injects a synthetic event into the downstream stage's event
  stream. The current snapshot of `T` is carried directly on the event payload, so no
  database lookup is needed.
* **`EnrichWith<T>().ForEvent<E>().ForEntityId(...).AddReferences()`** (and the
  related `EnrichAsync` overloads). These walk the upstream's in-memory aggregate
  cache for `T` rather than the database, so they observe in-flight writes from
  earlier stages in the same batch.
* **`group.TryFindUpstreamCache<TId, T>(out var cache)`** for custom enrichment
  callbacks (notably inside `EnrichUsingEntityQuery`) that need to look up an
  in-flight upstream entity by id when it isn't the type of the enclosing
  `EnrichWith<T>`. Returns `false` when no upstream stage of this composite produces
  entities of that type — see [the example below](#looking-up-arbitrary-upstream-entities).
* **`group.ReferencePeerView<T>()`** for a parallel projected view that shares the
  same identity as the projection being built.

Direct use of `querySession.Query<T>()` from inside `EnrichEventsAsync` is
appropriate for **static reference data committed in earlier batches** and not for
documents produced by upstream stages of the *current* batch.

### Looking up arbitrary upstream entities

`EnrichUsingEntityQuery`'s callback receives a cache parameter typed for the
enclosing `EnrichWith<T>`. When the callback also needs to read an in-flight upstream
entity of a *different* type — for example an `OrderShippingNotification` enrichment
that needs to consult the upstream `Order` that is being projected in the same batch
— call `group.TryFindUpstreamCache<TId, T>` against the captured `SliceGroup` to
reach into the upstream stage's in-memory aggregate cache.

<!-- snippet: sample_polecat_try_find_upstream_cache -->
<a id='snippet-sample_polecat_try_find_upstream_cache'></a>
```cs
public partial class OrderShippingNotificationProjection : MultiStreamProjection<OrderShippingNotification, Guid>
{
    public OrderShippingNotificationProjection()
    {
        Identity<IEvent<CompositeOrderShipped>>(e => e.StreamId);
    }

    public override Task EnrichEventsAsync(SliceGroup<OrderShippingNotification, Guid> group,
        IQuerySession querySession, CancellationToken cancellation)
    {
        // Ask the upstream CompositeOrderProjection (running earlier in the same composite stage)
        // for its in-memory aggregate cache. A SQL query for CompositeOrder in this same batch
        // would return nothing — those writes are still queued on the shared IProjectionBatch
        // and have not been committed to SQL Server yet.
        if (!group.TryFindUpstreamCache<Guid, CompositeOrder>(out var upstreamOrders))
        {
            return Task.CompletedTask;
        }

        foreach (var slice in group.Slices)
        {
            if (upstreamOrders.TryFind(slice.Id, out var order))
            {
                // Stamp a synthetic References<CompositeOrder> event onto the slice so
                // the Evolve method can read the upstream entity's data.
                slice.Reference(order);
            }
        }

        return Task.CompletedTask;
    }

    public override OrderShippingNotification? Evolve(OrderShippingNotification? snapshot, Guid id, IEvent e)
    {
        switch (e.Data)
        {
            case CompositeOrderShipped shipped:
                snapshot ??= new OrderShippingNotification { Id = id };
                snapshot.Carrier = shipped.Carrier;
                break;

            case References<CompositeOrder> orderRef:
                snapshot ??= new OrderShippingNotification { Id = id };
                snapshot.CustomerId = orderRef.Entity.CustomerId;
                snapshot.OrderTotal = orderRef.Entity.Total;
                break;
        }

        return snapshot;
    }
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/composite_try_find_upstream_cache_tests.cs#L66-L120' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_try_find_upstream_cache' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

`TryFindUpstreamCache` returns `false` when no upstream stage of this composite is
registered as producing entities of that type, and the cache it returns is a hint —
`IAggregateCache.TryFind` may still miss for entities outside the cache window
(`Options.CacheLimitPerTenant`), in which case the caller should fall back to
whatever is appropriate for that data.

::: tip
`CacheLimitPerTenant` is a *memory* tunable, not a correctness knob. As of
JasperFx.Events 1.35.0 the upstream cache is held until every composite stage has
completed, so a tiny `CacheLimitPerTenant` no longer starves a downstream stage.
See `composite_try_find_upstream_cache_tests.tiny_upstream_cache_limit_does_not_starve_downstream_stage`
for the regression coverage.
:::

### Fan-out enrichment with `ForEntityIds`

When a single event references **multiple** entities of the same type — for example
a `BatchTransfer` event carrying a list of account ids — use the
`ForEntityIds` (or `ForEntityIdsFromEvent`) variant of `EnrichWith` to fan out the
lookup:

```cs
public class TransferEnrichingProjection : MultiStreamProjection<TransferSummary, Guid>
{
    public TransferEnrichingProjection()
    {
        EnrichWith<Account>()
            .ForEvent<BatchTransfer>()
            .ForEntityIds(e => e.AccountIds)
            .AddReferences();
    }
}
```

This produces one `References<Account>` event per id per slice, so the projection's
`Apply` / `Evolve` method can read each referenced entity directly. Duplicates within
a single event are passed through to the application callback as-is; ids are
de-duplicated only when fetching from storage to avoid redundant loads.

## Keeping Members That Didn't Change <Badge type="tip" text="6.0" />

By default, bumping a composite's `Version` replays every member, including the ones whose code didn't change.
On a big composite that can mean rebuilding a large read model because a small one next to it changed.

Turn on `KeepUnchangedMembers` and each member runs under its own version instead. When you deploy a change, bump
the composite's version **and** the version of each member you changed:

<!-- snippet: sample_polecat_composite_keep_unchanged_members -->
<a id='snippet-sample_polecat_composite_keep_unchanged_members'></a>
```cs
opts.Projections.CompositeProjectionFor(CompositeName, composite =>
{
    // Bump the composite's version and the version of each member you changed...
    composite.Version = compositeVersion;
    composite.Add(new KeptStableTallyProjection());
    composite.Add(new KeptChangingTallyProjection { Version = changingVersion });

    // ...and the members whose version didn't change keep their documents and their progress
    composite.KeepUnchangedMembers = keepUnchangedMembers;
});
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DaemonTests/Daemon/composite_keep_unchanged_members_tests.cs#L33-L46' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_composite_keep_unchanged_members' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The composite then replays from the start. A member you changed has a new version, so it starts from nothing, in a
document table of its own. A member whose version didn't change still has its progression row, so it skips the
replay up to that row and keeps its documents exactly as they are. Once the replay passes it, it's an ordinary member
again. A rebuild works the same way right after a bump: it tears down only the members you changed. A rebuild with
no bump is a repair, so it still rebuilds every member.

Two limits:

- **One stage only.** A member in a later stage reads what the earlier stages produce as they replay, which a kept
  member wouldn't produce. A composite with more than one stage replays every member, its members take the
  composite's version as before, and the daemon logs a warning saying so.
- **No member may enrich itself from another member's documents.** A kept member's documents are already at their
  latest state while the changed members replay, so an enrichment that reads them would read the future.

## Use Cases

- **Dependent read models** — Dashboard that depends on individual aggregates
- **Multi-stage processing** — Transform data through a pipeline
- **Performance optimization** — Parallelize independent projections within a stage

## Things to Know

- Composite projections can include any kind of projection (single-stream, multi-stream, event projections, flat-table projections).
- Composite projections can only run asynchronously.
- A rebuild deletes each member's documents before it replays. A custom `IProjection` member has to say which
  documents it writes, or the rebuild leaves them in place and the replay counts every event again. Either implement
  `IPublishesTypes` from `JasperFx.Events.Projections` on the projection, which Polecat reads wherever the projection
  is registered, a composite included (from Polecat 6.5, #1279; before that only a projection registered on its own),
  or declare the teardown when you add it:

  ```cs
  public class CleaningScheduleProjection : IProjection, IPublishesTypes
  {
      public IEnumerable<Type> PublishedTypes() => [typeof(CleaningSchedule)];

      // ApplyAsync() as before
  }

  composite.Add(new CleaningScheduleProjection());

  // or, without IPublishesTypes
  composite.Add(new CleaningScheduleProjection(),
      options => options.DeleteViewTypeOnTeardown<CleaningSchedule>());
  ```
- In `pc_event_progression`, you will see rows for both the parent composite and every constituent projection — they should never disagree.
- You can use as many stages as you wish, but two or three is usually enough.
- Members grouped by a DCB tag (`IdentityFromTag()` projections, [single tag projections](/events/projections/single-tag-projections)
  and `[AggregateByTag]` snapshots) receive their events from Polecat 6.2 on, when the composite started reading the
  stored tags back. Before that they silently got none.
- If you rebuild a composite projection, you have to rebuild every constituent projection, unless it
  [keeps its unchanged members](#keeping-members-that-didn-t-change) and you've just bumped it.
- The constituent projections take the composite's `Version`, whatever they set themselves. Set `composite.Version`
  inside `CompositeProjectionFor()` to deploy a new version, and every member gets its own progression row and
  its own document table (see [blue/green deployments](async-daemon.md#blue-green-deployments-with-projection-versioning)).
  The exception is a single-stage composite with `KeepUnchangedMembers` on, whose members keep their own versions.
