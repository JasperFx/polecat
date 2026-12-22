# Batched Queries

Polecat supports batching multiple queries into a single database round-trip using `IBatchedQuery`.

## Creating a Batch

```cs
var batch = session.CreateBatchQuery();
```

## Batch Operations

### Load by ID

```cs
var userTask = batch.Load<User>(userId);
```

### Load by a DateOnly ID <Badge type="tip" text="6.4" /> {#load-by-a-dateonly-id}

A document keyed by a `DateOnly`, or by a strong-typed id wrapping one, joins the batch through `Load<T>(DateOnly)`.
Both kinds of id are stored as the date, so the raw date loads either:

<!-- snippet: sample_polecat_batch_load_by_date_only -->
<a id='snippet-sample_polecat_batch_load_by_date_only'></a>
```cs
await using var query = theStore.QuerySession();
var batch = query.CreateBatchQuery();

var tally = batch.Load<DailyTally>(new DateOnly(2026, 12, 21));
var missing = batch.Load<DailyTally>(new DateOnly(2026, 1, 1));

await batch.Execute(token);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/Batching/batch_load_by_date_only_tests.cs#L40-L48' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_batch_load_by_date_only' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

### Load Many

```cs
var usersTask = batch.LoadMany<User>(userId1, userId2, userId3);
```

### LINQ Query

```cs
var ordersTask = batch.Query<Order>()
    .Where(x => x.Status == "Active")
    .ToList();
```

### Raw SQL

A raw-SQL read can share the batch's round trip with everything else in it. Parameters are substituted
for the first occurrences of `?`, in order, and `T` may be a scalar, a JSON-deserializable class or a
registered document type — the same rules [`IAdvancedSql`](./query-json) applies, because it is the same
reader:

```cs
var countTask = batch.Query<int>(
    "SELECT COUNT(*) FROM dbo.pc_doc_order WHERE JSON_VALUE(data, '$.status') = ?", "Active");

// A document type needs id and data selected, in that order
var ordersTask = batch.Query<Order>(
    "SELECT id, data FROM dbo.pc_doc_order WHERE JSON_VALUE(data, '$.status') = ?", "Active");
```

For SQL that contains a literal `?` of its own — inside a string literal, say — pass an explicit
placeholder character instead. Only the first `parameters.Length` occurrences of it are substituted:

```cs
var rows = batch.Query<string>('^',
    "SELECT 'shipped?' FROM dbo.pc_doc_order WHERE id = ^", orderId);
```

::: warning
**Raw SQL is not tenant-scoped**, unlike every other member of `IBatchedQuery`, and no table is ensured
to exist first. You wrote the SQL, so you own its `tenant_id` filter. This matches `IAdvancedSql` rather
than the document members, and the asymmetry is deliberate.
:::

::: tip
A wrong placeholder count throws from the `Query<T>(sql, ...)` call itself rather than from
`Execute()`, so the mistake is reported where it was made.
:::

## Executing the Batch

```cs
await batch.Execute();

// Now resolve the results
var user = await userTask;
var users = await usersTask;
var orders = await ordersTask;
```

All queries in the batch execute in a single database call, significantly reducing latency when you need to load multiple independent pieces of data.

If `Execute()` fails it throws, and every item that has not read its result fails the same way, or is cancelled if the batch was. So awaiting an item after a failed `Execute()` reports the failure rather than waiting forever. An item that read its result before the failure keeps it.

A batch runs once. A second `Execute()` throws `InvalidOperationException`, whether the first one worked or
not, and nothing is sent. Any item you added in between fails with the same exception. Create a new batch to
read again.

## Query Plans

For reusable query specifications, implement `IBatchQueryPlan<T>`:

```cs
public class ActiveOrdersPlan : QueryListPlan<Order>
{
    protected override IQueryable<Order> Query(IQuerySession session)
    {
        return session.Query<Order>().Where(x => x.Status == "Active");
    }
}

// Use in a batch
var ordersTask = batch.QueryByPlan(new ActiveOrdersPlan());
await batch.Execute();
var orders = await ordersTask;
```

Query plans can also be used independently:

```cs
var orders = await session.QueryByPlanAsync(new ActiveOrdersPlan());
```

## Batched Event Store Fetches

`batch.Events` exposes the batched counterparts of `FetchStreamStateAsync` and `FetchStreamAsync`, so a
raw event-stream read can share the batch's single round trip with document loads and LINQ queries:

```cs
var batch = session.CreateBatchQuery();

var stateTask = batch.Events.FetchStreamState(streamId);
var eventsTask = batch.Events.FetchStream(streamId);
var orderTask = batch.Load<Order>(orderId);

await batch.Execute();

var state = await stateTask;    // StreamState?, null when the stream does not exist
var events = await eventsTask;  // IReadOnlyList<IEvent>, empty when the stream does not exist
var order = await orderTask;
```

Both come in `Guid` and `string` overloads for the two stream identity modes, and `FetchStream` carries the
same optional `version` / `timestamp` / `fromVersion` filters as `FetchStreamAsync`:

```cs
// Events up to and including version 5
var capped = batch.Events.FetchStream(streamId, version: 5);

// Everything appended from version 10 onward
var tail = batch.Events.FetchStream(streamId, fromVersion: 10);
```

### Aggregates <Badge type="tip" text="6.0" />

`batch.Events` also fetches aggregates: `FetchLatest`, `FetchForWriting` (with or without an expected version) and
`FetchForExclusiveWriting`, by stream id, by a strong-typed id, or by a [natural key](/events/natural-keys#batch-queries),
owned or mapped. Each is one command, so they all share the batch's round trip:

```cs
var batch = session.CreateBatchQuery();

var order = batch.Events.FetchLatest<OrderAggregate>(orderId);
var summary = batch.Events.FetchLatest<OrderSummary, OrderNumber>(orderNumber);
var stream = batch.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber);

await batch.Execute();
```

The writing forms need a document session, and hand back the same `IEventStream<T>` the standalone fetch does. An
exclusive fetch opens the session's transaction before the batch runs, and holds its lock until the session commits.

## Event Stream Query Plans

`FetchStreamStatePlan` and `FetchStreamPlan` wrap those fetches as query plans. Both implement **both**
`IQueryPlan<T>` and `IBatchQueryPlan<T>`, so the same plan instance works standalone or in a batch:

```cs
// Standalone
var state  = await session.QueryByPlanAsync(new FetchStreamStatePlan(streamId));
var events = await session.QueryByPlanAsync(new FetchStreamPlan(streamId, version: 5));

// Batched — one round trip
var batch = session.CreateBatchQuery();
var stateFetcher  = batch.QueryByPlan(new FetchStreamStatePlan(streamId));
var eventsFetcher = batch.QueryByPlan(new FetchStreamPlan(streamId));
await batch.Execute();
```

::: tip
Implementing both interfaces matters beyond convenience. Through Wolverine's fetch-specification feature,
a plan that implements only `IBatchQueryPlan<T>` produces uncompilable generated code — so a custom plan
you intend to route through a handler's `Load` should implement the pair as well.
:::
