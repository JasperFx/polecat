# Projections Overview

Projections are the mechanism for building read models from events. Polecat supports several projection types and lifecycle strategies.

Polecat's projections also feed the event model JasperFx derives from your code. See
[Event Modeling](https://shared-libs.jasperfx.net/event-modeling/) in the JasperFx documentation.

Choosing between inline, live and async is mostly a consistency decision. [Event Sourcing Without the Eventual Consistency Tax: Strong Consistency Options in Marten and Polecat](https://jasperfx.net/news/strong-consistency-event-sourcing-marten-polecat) works through the trade-offs.

## Projection Lifecycle

Every projection runs with one of three lifecycle strategies:

### Inline

Projections run in the **same transaction** as the event append. This provides strong consistency -- the read model is always up to date:

```cs
opts.Projections.Add<SingleStreamProjection<OrderSummary, Guid>>(ProjectionLifecycle.Inline);
```

### Async

Projections run in the **background** via the async daemon. The read model is eventually consistent:

```cs
opts.Projections.Add<SingleStreamProjection<OrderSummary, Guid>>(ProjectionLifecycle.Async);
```

### Live

Projections are built **on demand** by replaying events each time. No read model is persisted:

```cs
var order = await session.Events.AggregateStreamAsync<OrderSummary>(streamId);
```

## Projection Types

| Type | Description | Use Case |
| :--- | :--- | :--- |
| [Single Stream](/events/projections/single-stream-projections) | One aggregate per stream | Order, Invoice, Account |
| [Multi Stream](/events/projections/multi-stream-projections) | Aggregate across multiple streams | Dashboard, Report |
| [Single Tag](/events/projections/single-tag-projections) | One document per value of a DCB tag, across streams | Room, Seat, Course |
| [Event Projection](/events/projections/event-projections) | Per-event document creation | Audit log, Search index |
| [Flat Table](/events/projections/flat) | Direct SQL table writes | Reporting, Analytics |
| [Composite](/events/projections/composite) | Multi-stage orchestration | Complex pipelines |

## Conventional Projection Methods

Polecat discovers projection methods by convention:

::: tip
JasperFx's source generator writes the dispatch to these methods at build time, so the class has to be `partial` and
each method `public`. [Projection Apply Dispatch](https://shared-libs.jasperfx.net/codegen/projection-apply-dispatch)
says exactly which projections need what, and [Build Diagnostics](https://shared-libs.jasperfx.net/codegen/diagnostics#projections-and-aggregates)
explains the build errors and warnings you get when one doesn't qualify, such as `JFXEVT003` (not `partial`) and
`JFXEVT009` (not `public`).
:::

### Create

Creates the initial aggregate from a stream-starting event:

```cs
public static OrderSummary Create(OrderCreated e) =>
    new() { Status = "Created", Amount = e.Amount };
```

### Apply

Applies an event to an existing aggregate:

```cs
public void Apply(OrderShipped e)
{
    Status = "Shipped";
    ShippedDate = e.ShippedAt;
}
```

### ShouldDelete

Signals that the aggregate should be deleted:

```cs
public bool ShouldDelete(OrderCancelled e) => true;
```

## Registration

```cs
var store = DocumentStore.For(opts =>
{
    opts.Connection("...");

    // Single stream projection (inline)
    opts.Projections.Add<SingleStreamProjection<OrderSummary, Guid>>(ProjectionLifecycle.Inline);

    // Multi stream projection as async
    opts.Projections.Add<DashboardProjection>(ProjectionLifecycle.Async);

    // Event projection
    opts.Projections.Add<AuditLogProjection>(ProjectionLifecycle.Inline);
});
```

## Catching a changed projection in CI

`dotnet run -- projections fingerprint --write projections.lock.json` records the definition of every inline and
async projection, and `--check projections.lock.json` fails a CI build when a projection changed and the file did
not. It needs no database. See [Projection Definitions and the CI Check](https://shared-libs.jasperfx.net/events/projection-definitions)
in the JasperFx documentation. Polecat doesn't record definitions in the database, so `--accept` isn't supported.
