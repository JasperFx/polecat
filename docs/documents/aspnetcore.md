# Polecat.AspNetCore

Polecat ships a small companion package, **Polecat.AspNetCore**, with helpers for ASP.NET Core
development. The main feature is a set of typed `IResult` wrappers that let you return
Polecat documents and event-sourced aggregates directly from Minimal API endpoints with
correct status codes, content types, and OpenAPI metadata.

Install the NuGet package:

```powershell
PM> Install-Package Polecat.AspNetCore
```

## Typed Streaming Result Types

For Minimal API endpoints (and frameworks like [Wolverine.Http](https://wolverinefx.net/guide/http/)
that dispatch any `IResult` return value), Polecat.AspNetCore ships three typed result wrappers:

| Type | Source | Response shape | 404 on miss? |
| --- | --- | --- | --- |
| `StreamOne<T>` | `IQueryable<T>` — document query | Single `T` | yes |
| `StreamMany<T>` | `IQueryable<T>` — document query | JSON array `T[]` | no (empty array = 200) |
| `StreamPaged<T>` | `IQueryable<T>` + page number/size | Paged JSON envelope | no (empty page = 200) |
| `StreamPagedByCursor<T>` | `IQueryable<T>` + cursor/page size | Keyset page envelope | no (empty page = 200) |
| `StreamAggregate<T>` | `IQuerySession` + stream id — event-sourced | Single `T` | yes |
| `StreamAggregate<T, TKey>` <Badge type="tip" text="6.5" /> | `IQuerySession` + natural key, strong-typed id or stream id — event-sourced | Single `T` | yes |

Each type implements both `IResult` (so ASP.NET dispatches it via `ExecuteAsync`) and
`IEndpointMetadataProvider` (so OpenAPI generators see the right response shape).

### JSON casing

Every `Stream*` result, including `StreamEventState` and `StreamEvents` below, writes its JSON with the
**store's serializer** (`StoreOptions.Serializer`, set with `ConfigureSerialization`), so a client sees
the same property names whichever result an endpoint returns. `StreamOne<T>`, `StreamPaged<T>` and
`StreamPagedByCursor<T>` send the stored JSON, which the store's serializer wrote. `StreamMany<T>`,
`StreamAggregate<T>`, `StreamEventState` and `StreamEvents` serialize their values with that same
serializer. The default is camelCase; configure another casing on the store and all of them follow it:

```csharp
builder.Services.AddPolecat(opts =>
{
    opts.ConnectionString = connectionString;

    // Every Stream* result now writes snake_case: "is_open", "member_count", ...
    opts.ConfigureSerialization(casing: Casing.SnakeCase);
});
```

The results do not use ASP.NET Core's or Wolverine's JSON options. A response body is the stored
document's JSON, so its shape follows the store's settings, as it does in Marten.AspNetCore.

::: warning
Before [#1236](https://github.com/JasperFx/polecat/issues/1236), `StreamMany<T>`, `StreamAggregate<T>`,
`StreamEventState` and `StreamEvents` serialized with `System.Text.Json`'s defaults and wrote PascalCase
whatever the store was configured with. They now write the store's casing (camelCase by default). A
client that read their PascalCase property names case-sensitively must use the store's casing instead.
:::

### StreamOne — single document with 404 on miss

```csharp
app.MapGet("/issues/{id:guid}",
    (Guid id, IQuerySession session) =>
        new StreamOne<Issue>(session.Query<Issue>().Where(x => x.Id == id)));
```

Returns `200 application/json` with the document JSON on a hit, `404` on a miss.
`Content-Length` and `Content-Type` are set automatically.

### StreamMany — JSON array

```csharp
app.MapGet("/issues/open",
    (IQuerySession session) =>
        new StreamMany<Issue>(session.Query<Issue>().Where(x => x.IsOpen)));
```

Returns `200 application/json` with a JSON array body. An empty result set yields `[]`,
not a 404.

The rows are written to the response as they are read
([`ToAsyncEnumerable()`](/documents/querying/linq/#streaming-results)), so the whole result set is
never in memory, and the response is chunked rather than carrying a `Content-Length`. The query runs
before anything is written, so a query that fails still fails the request with nothing sent. A failure
after rows have started flowing cuts the response short.

### StreamPaged — one page of documents plus paging metadata

```csharp
app.MapGet("/issues/paged/{pageNumber:int}/{pageSize:int}",
    (int pageNumber, int pageSize, IQuerySession session) =>
        new StreamPaged<Issue>(
            session.Query<Issue>().OrderBy(x => x.Number), pageNumber, pageSize));
```

Streams a single page of documents **plus** paging metadata as one JSON envelope in a
**single database round trip** — the total row count rides along on every row via
`COUNT(*) OVER()`, so there is no separate `COUNT` query. Raw persisted document JSON is
streamed straight into `items` with no deserialize/reserialize:

```json
{"pageNumber":3,"pageSize":25,"totalItemCount":1207,"pageCount":49,
 "hasNextPage":true,"hasPreviousPage":true,"items":[...]}
```

The envelope key names and shape are byte-for-byte identical to Marten's `StreamPaged`, so
clients are interchangeable across the two stores. OpenAPI describes the `200` response as `PagedResult<T>`, a
type with exactly this shape that clients can deserialize the page into (the endpoint itself never
builds one). Include an `OrderBy` on the query for a
stable page order (SQL Server requires an `ORDER BY` for `OFFSET/FETCH` paging).

`pageNumber` is 1-based; both `pageNumber` and `pageSize` must be `>= 1` (otherwise an
`ArgumentOutOfRangeException` is thrown). An empty match — or paging past the end of the set
— yields `totalItemCount: 0`, `pageCount: 0`, `items: []`.

::: warning
Paging **past the end of a non-empty set** (e.g. 10 items, page 5 of size 3 → `OFFSET 12`)
returns zero rows, so the window-function total is lost and the envelope reports
`totalItemCount: 0` even though items exist. This matches `PagedList`/Marten behavior; page
within range to get an accurate total.
:::

The same one-round-trip envelope is available off any Polecat `IQueryable<T>` without ASP.NET
Core via `StreamPagedJsonArray`:

```csharp
await session.Query<Issue>().OrderBy(x => x.Number)
    .StreamPagedJsonArray(pageNumber, pageSize, destinationStream);
```

A query that pages its own rows first is paged the way it reads <Badge type="tip" text="6.6" />:
`OrderBy(x => x.Number).Take(100)` streamed in pages of 25 is four pages of those 100 documents, and
`totalItemCount` is 100. Before 6.6 the envelope's page replaced the query's `Take()` or `Skip()`, and its total
counted the whole match. A query whose page was reordered or filtered and then paged again, or a paged `Distinct()`,
is refused with a `BadLinqExpressionException`.

### StreamPagedByCursor — keyset (cursor) pagination

```csharp
app.MapGet("/issues/paged-cursor/{pageSize:int}",
    (int pageSize, string? cursor, IQuerySession session) =>
        new StreamPagedByCursor<Issue>(
            session.Query<Issue>().OrderBy(x => x.Number).ThenBy(x => x.Id), cursor, pageSize));
```

As with `StreamPagedJsonArray`, a query that pages its own rows first is paged through those rows only. See
[the keyset paging rules](/documents/querying/linq/paging#rules). <Badge type="tip" text="6.6" />

Streams one keyset (seek) page — constant cost at any depth — as a JSON envelope, and echoes
the continuation cursor in a `Polecat-Continuation` response header:

```json
{"items":[...],"nextCursor":"v1:..."}
```

`nextCursor` is `null` at the end of the set, and the `Polecat-Continuation` header is left off. The envelope is
written by the shared `CursorPageEnvelope` from `JasperFx.Events.AspNetCore`, the same writer Marten and Fisher use,
with Polecat's own header name. <Badge type="tip" text="6.6" /> OpenAPI describes the `200` response as `CursorPagedResult<T>`. The wrapped query must order so its terminal key
is the document identity (e.g. `OrderBy(x => x.Number).ThenBy(x => x.Id)`); a query lacking an
`OrderBy` or with a non-identity terminal key is rejected. See
[Keyset (Cursor) Pagination](./querying/linq/paging.md#keyset-cursor-pagination) for the
mechanics and rules.

### StreamAggregate — event-sourced aggregate (latest)

```csharp
app.MapGet("/orders/{id:guid}",
    (Guid id, IQuerySession session) =>
        new StreamAggregate<Order>(session, id));
```

Returns `200 application/json` with the latest projected aggregate state, or `404` if no
stream exists. A constructor overload accepts `string` ids for stores configured with
string-keyed streams.

`T` only has to be a class, as with `FetchLatest<T>`, so an aggregate built by a static `Create`
method, such as a positional record, works. The session parameter is `IQuerySession`; an
`IDocumentSession`, which is what Marten's `StreamAggregate<T>` takes, passes too.

### StreamAggregate by natural key <Badge type="tip" text="6.5" />

`StreamAggregate<T, TKey>` finds the aggregate by any key `FetchLatest<T, TKey>` takes: a natural key
(`[NaturalKey]`, or `[MappedNaturalKey<TSource>]`), a strong-typed identifier wrapping the stream id, or the stream id
itself. The key is resolved the way `FetchLatest<T, TKey>` resolves it, in the session's tenant, and only a live stream
counts, so an unknown key, a null key or an archived stream answers `404`
([#1269](https://github.com/JasperFx/polecat/issues/1269), the port of marten#6322):

```csharp
app.MapGet("/orders/by-number/{number}",
    (string number, IQuerySession session) =>
        new StreamAggregate<Order, OrderNumber>(session, new OrderNumber(number)));
```

It has the same `OnFoundStatus`, `ContentType` and `EmitETag` as `StreamAggregate<T>`. The key and its stream's
version are read in one statement, the `ETag` is that version, and a matching `If-None-Match` answers `304` without
building the aggregate. The aggregate written is the one of the stream the `ETag` describes.

Without the `IResult` wrapper, `session.Events.WriteLatest<T, TKey>(key, httpContext)` writes the same `200` or `404`
response from a handler, with no `ETag`.

## Streaming Event Stream Metadata and Events

`StreamEventState` and `StreamEvents` are the event-side siblings of `StreamAggregate<T>`, backed by
the `FetchStreamStatePlan` / `FetchStreamPlan` query plans — so the same plan can be batched through
`IBatchedQuery.QueryByPlan()` and returned from an endpoint.

```csharp
app.MapGet("/orders/{id:guid}/state",  (Guid id, IQuerySession s) => new StreamEventState(s, id));
app.MapGet("/orders/{id:guid}/events", (Guid id, IQuerySession s) => new StreamEvents(s, id));
```

Both take `Guid`, `string` and pre-built-plan constructors, and both implement `IResult` and
`IEndpointMetadataProvider` so OpenAPI advertises the right `200` and `404` shapes.

### StreamEventState vs StreamAggregate

- **`StreamEventState`** writes the stream's *metadata* — version, created/last timestamps, archived flag.
- **`StreamAggregate<T>`** writes the projected aggregate *state* built from the stream's events.

### The response DTOs

Neither result writes the framework's own types to the wire, because neither can. `StreamState.AggregateType`
and `IEvent.EventType` are `System.Type`, and System.Text.Json refuses to serialize those:

```
NotSupportedException: Serialization and deserialization of 'System.Type' instances
is not supported. Path: $.AggregateType.
```

So the bodies are `StreamStateResponse` and `EventResponse`: the aggregate type reduces to its simple
name, and `IEvent`'s assembly-qualified `DotNetTypeName` is deliberately kept off the wire — use
`EventTypeName`, Polecat's stable event type alias, as the client-side discriminator. The property names
match Marten's equivalents, so a client can move between the two stores unchanged. Both DTOs, and the
event `Data` inside them, are written with the store's serializer, so they follow the store's casing
(`eventTypeName` by default; see [JSON casing](#json-casing)).

### The response types come from JasperFx <Badge type="tip" text="6.6" /> {#shared-event-stream-response-types}

`StreamStateResponse` and `EventResponse` live in `JasperFx.Events.AspNetCore` now, shared with Marten and
Fisher, so an HTTP client reads the same shape whichever store is behind the endpoint. `StreamEventState` and
`StreamEvents` write the shared types, and their OpenAPI metadata names them. The JSON is unchanged, field for field
and byte for byte, and the OpenAPI schema names stay `StreamStateResponse` and `EventResponse`.

Polecat's own `Polecat.AspNetCore.StreamStateResponse` and `Polecat.AspNetCore.EventResponse` still compile, but
they are marked `[Obsolete]` and go away in Polecat 7. Code that reads a response back, a test deserializing the body
for example, should switch to the JasperFx types:

```csharp
using JasperFx.Events.AspNetCore;

var state = JsonSerializer.Deserialize<StreamStateResponse>(body, options);
var events = JsonSerializer.Deserialize<EventResponse[]>(body, options);
```

A file that imports both `Polecat.AspNetCore` and `JasperFx.Events.AspNetCore` sees two types of each name while the
obsolete ones remain, and the compiler reports the name as ambiguous (CS0104). Qualify the name, or add a using
alias such as `using EventResponse = JasperFx.Events.AspNetCore.EventResponse;`.

### Empty streams are ambiguous

`FetchStream` yields an empty list both for a stream that does not exist and for a filter that excludes
every event, and the two cannot be told apart. `StreamEvents` exposes `OnEmptyStatus`, defaulting to `404`
to match the other single-resource results. Set it to `200` to return an empty array instead — which is
what you want when paging forward with `fromVersion` and running off the end is expected:

```csharp
app.MapGet("/orders/{id:guid}/events", (Guid id, long fromVersion, IQuerySession s) =>
    new StreamEvents(s, id, fromVersion: fromVersion)
    {
        OnEmptyStatus = StatusCodes.Status200OK
    });
```

Both responses set `Content-Length`, and serialization buffers through an `ArrayBufferWriter<byte>` so the
JSON never round-trips through a .NET string.

### StreamOne vs StreamAggregate

- **`StreamOne<T>`** is for regular documents — objects stored via `session.Store()` and
  queried with `session.Query<T>()`.
- **`StreamAggregate<T>`** is for event-sourced aggregates — Polecat rebuilds (or reads the
  snapshot of) the latest aggregate state from events before writing the response.

### ETag / Conditional Requests

`StreamOne<T>` and `StreamAggregate<T>` support HTTP conditional requests
(`ETag` / `If-None-Match` → `304 Not Modified`) so polling clients skip re-downloading
unchanged documents/aggregates. It is **on by default**.

- On a normal hit, an `ETag` response header carrying the version is emitted.
- An incoming `If-None-Match` that matches the current version yields `304 Not Modified`
  with an empty body and the `ETag` header — for `StreamAggregate<T>` this skips the
  aggregation entirely (the stream version is read cheaply first).
- The version source differs by type:
  - **`StreamOne<T>`** uses the document's `version` column (read inline with the document
    JSON in a single round trip — no follow-up metadata query).
  - **`StreamAggregate<T>`** uses the event stream's version (via `FetchStreamStateAsync`,
    read before folding).
- `StreamMany<T>` is intentionally out of scope (a cheap collection-wide ETag is hard to
  derive).

Opt out per endpoint with `EmitETag = false`, which restores the exact pre-ETag behavior
(no header, no conditional handling):

```csharp
app.MapGet("/issues/{id:guid}",
    (Guid id, IQuerySession session) =>
        new StreamOne<Issue>(session.Query<Issue>().Where(x => x.Id == id))
        {
            EmitETag = false
        });
```

::: tip
ETag values are opaque per RFC 7232. Polecat document tables always carry a `version`
column, so a document ETag is always available when `EmitETag` is on; the only way to
suppress it is `EmitETag = false`. `ETagHelpers` handles the `*` wildcard, comma-separated
`If-None-Match` lists, and `W/` weak validators (weak comparison, the correct function for
`If-None-Match`).
:::

<Badge type="tip" text="6.6" /> The ETag formatting, the `If-None-Match` matching and the 200 / 304 / 404 decision now
come from the shared `JasperFx.Events.AspNetCore` package (`HttpETags` and `ConditionalResponses`), so Polecat,
Marten and Fisher answer a conditional request the same way. `ETagHelpers` stays where it is and forwards to
`HttpETags`. Two details are now the same in all three stores:

- A `w/` prefix counts as weak too, not just `W/`, so `If-None-Match: w/"3"` matches the tag `"3"`.
- An empty tag never matches anything, the `*` wildcard included. With no validator there is nothing a `304`
  could confirm.

A `404` from these results now also sends `Content-Length: 0`.

### Customizing status code and content type

All three types expose `init`-only properties:

```csharp
app.MapPost("/issues",
    (CreateIssue cmd, IQuerySession session) =>
        new StreamOne<Issue>(session.Query<Issue>().Where(x => x.Id == cmd.IssueId))
        {
            OnFoundStatus = StatusCodes.Status201Created,
            ContentType = "application/vnd.myapi.issue+json"
        });
```

::: tip
`StreamOne<T>` and `StreamPaged<T>` stream the raw persisted document JSON straight through
(no deserialize/reserialize). `StreamMany<T>` reads its rows through the regular query path one at a
time, and `StreamAggregate<T>` builds its aggregate through the projection path; both serialize through
the store's serializer, so their JSON has the same casing as the stored JSON (see
[JSON casing](#json-casing)). All of them eliminate
the endpoint boilerplate (null-check, status code, content type, OpenAPI metadata).

`StreamMany<T>`, `StreamPaged<T>` and `StreamPagedByCursor<T>` honor a `Select()`: a page is what the
query selected, server-side, so a projection can keep a field out of the response. `StreamOne<T>` is
the exception. Its ETag belongs to the document, so it always streams the whole document.
:::
