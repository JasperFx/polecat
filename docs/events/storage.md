# Event Storage

Polecat stores events in SQL Server 2025 using three core tables.

## pc_events

The main event log table:

| Column | Type | Description |
| :--- | :--- | :--- |
| `seq_id` | `bigint IDENTITY(1,1)` | Global sequence number (PK) |
| `id` | `uniqueidentifier` | Unique event ID |
| `stream_id` | `uniqueidentifier` or `varchar(250)` | Stream identifier |
| `version` | `int` | Position within the stream |
| `data` | `json` | Serialized event body |
| `bdata` | `varbinary(max)` | Binary event body, `NULL` unless the event type opted in — see [Binary Event Serialization](/events/binary-serialization) |
| `type` | `nvarchar(250)` | Event type name (snake_case) |
| `timestamp` | `datetimeoffset` | When the event was recorded |
| `tenant_id` | `varchar(250)` | Tenant identifier |
| `dotnet_type` | `nvarchar(500)` | Full .NET type name |
| `correlation_id` | `nvarchar(250)` | Request correlation |
| `causation_id` | `nvarchar(250)` | Event causation chain |
| `headers` | `json` | Custom metadata headers |
| `is_archived` | `bit` | Archive flag |

## pc_streams

Stream metadata:

| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | `uniqueidentifier` or `varchar(250)` | Stream identifier (PK) |
| `type` | `nvarchar(250)` | Aggregate type name |
| `version` | `int` | Current stream version |
| `timestamp` | `datetimeoffset` | Last event timestamp |
| `created` | `datetimeoffset` | Stream creation time |
| `tenant_id` | `varchar(250)` | Tenant identifier |
| `is_archived` | `bit` | Archive flag |

## pc_event_progression

Async daemon progress tracking:

| Column | Type | Description |
| :--- | :--- | :--- |
| `name` | `nvarchar(250)` | Projection/subscription name (PK) |
| `last_seq_id` | `bigint` | Last processed sequence ID |
| `last_updated` | `datetimeoffset` | Last update timestamp |

## pc_event_projection_floors

Created unless `StoreOptions.Events.EnableProjectionFloors` is `false` (on by default since Polecat 6, off under `RestoreV5Defaults()`).

Persisted projection start floors: the sequence below which a projection has no meaningful
history. Written by `AsyncOptions.SubscribeFromFirstRun()` on a projection's first start, or by an
operator through `IEventDatabase.SetProjectionFloorAsync`. A floor lives in its own table so it survives
a rebuild's teardown and every `Advanced.Clean` call. See
[Start floors](/events/projections/async-daemon#start-floors).

| Column | Type | Description |
| :--- | :--- | :--- |
| `name` | `varchar(200)` | Projection name, without its version (PK) |
| `tenant_id` | `varchar(250)` | Tenant, or the empty string for a store-global floor (PK) |
| `floor_seq_id` | `bigint` | The floor sequence |
| `last_updated` | `datetimeoffset` | Last update timestamp |

## Event Type Naming

Polecat converts .NET event type names to snake_case for storage:

- `QuestStarted` → `quest_started`
- `MembersJoined` → `members_joined`
- `InvoiceLineItemAdded` → `invoice_line_item_added`

### Reading an event back <Badge type="tip" text="6.5" />

A stored event is read back as the registered event type stored under its `type` name, and only falls back to its
`dotnet_type` when no registered type has that name. So an event type moved to another namespace, with the same
class name, reads back as the new type even while the old one is still loaded
([#1259](https://github.com/JasperFx/polecat/issues/1259)). Register the type up front (below) when the reading side
may not have appended it yet.

Reading a stream, querying raw events or reading events by DCB tag fails rather than leaving an event out
<Badge type="tip" text="6.5" />, as Marten does:

- an event whose type resolves to nothing throws `JasperFx.Events.UnknownEventTypeException`
  ([#1257](https://github.com/JasperFx/polecat/issues/1257));
- an event whose body can't be deserialized throws `JasperFx.Events.EventDeserializationFailureException`, naming the
  event's sequence, type, stream and tenant, with the serializer's exception inside
  ([#1258](https://github.com/JasperFx/polecat/issues/1258)).

Before 6.5 the first was silently left out, so an aggregate folded without it, and the second surfaced as the
serializer's own `JsonException`. The async daemon is unchanged: its `SkipUnknownEvents` and `SkipSerializationErrors`
options still decide.

An [upcaster](/events/upcasting) that throws is reported the same way as a body that can't be deserialized
<Badge type="tip" text="6.6" />: `EventDeserializationFailureException`, naming the event, with the upcaster's
exception inside. Before 6.6 a session read surfaced the upcaster's own exception; the async daemon already reported it
this way, under `SkipSerializationErrors`.

A row with no `dotnet_type`, which another writer can leave, reads back with `IEvent.DotNetTypeName` set to the
registered type's name <Badge type="tip" text="6.6" />. Before 6.6 it was null, although the property is not nullable.

Every one of these reads, and the async daemon's, turns a row into an `IEvent` through the same reader
([#1279](https://github.com/JasperFx/polecat/issues/1279)), so they can't disagree about how a row reads.

## Pre-registering Event Types

Event types are registered with the store on the fly the first time they are appended, so registering
them up front is optional. It is worth doing when the *reading* side may meet an event type before the
writing side does -- most commonly the async daemon in a separate process, which has to map an
`event_type_name` back to a .NET type it has not yet seen appended:

```cs
var store = DocumentStore.For(opts =>
{
    opts.Connection(connectionString);

    opts.Events.AddEventType<QuestStarted>();
    opts.Events.AddEventType(typeof(MembersJoined));
    opts.Events.AddEventTypes([typeof(MembersDeparted), typeof(QuestEnded)]);
});
```

This mirrors Marten's `StoreOptions.Events.AddEventType<T>()` / `AddEventTypes(...)`.

## Sequence IDs

Events are assigned a global, monotonically increasing sequence ID via SQL Server's `IDENTITY(1,1)`. This provides a total ordering of all events across all streams, which is critical for the async daemon's event processing.

## JSON Storage

Event data and headers are stored using SQL Server 2025's native `json` type, serialized with System.Text.Json.
