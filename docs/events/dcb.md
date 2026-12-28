# Dynamic Consistency Boundary (DCB)

The Dynamic Consistency Boundary (DCB) pattern allows you to query and enforce consistency across events from multiple streams using **tags** -- strong-typed identifiers attached to events at append time. This is useful when your consistency boundary doesn't align with a single event stream.

The idea is the same in every Critter Stack event store. [Dynamic Consistency Boundaries in Practice](https://jasperfx.net/news/dynamic-consistency-boundaries-in-practice) works through it with Marten and Wolverine.

## Concept

In traditional event sourcing, consistency is enforced per-stream using optimistic concurrency on the stream version. DCB extends this by letting you:

1. **Tag** events with one or more strong-typed identifiers
2. **Query** events across streams by those tags
3. **Aggregate** tagged events into a view (like a live aggregation, but cross-stream)
4. **Enforce consistency** at save time -- detecting if new matching events were appended since you last read

::: tip
For a worked tutorial, see [Event Sourcing with Dynamic Consistency Boundaries](https://jasperfx.net/news/event-sourcing-with-dynamic-consistency-boundaries) on jasperfx.net.
:::

Polecat uses a single append strategy (direct `INSERT` with `OUTPUT inserted.seq_id`), so DCB tags are always persisted immediately after each event insert. There are no separate append modes to configure -- tags just work.

## Registering Tag Types

Tag types are strong-typed identifiers (typically `record` types wrapping a primitive). Register them during store configuration:

<!-- snippet: sample_polecat_dcb_registering_tag_types -->
<a id='snippet-sample_polecat_dcb_registering_tag_types'></a>
```cs
public override async ValueTask InitializeAsync()
{
    await StoreOptions(opts =>
    {
        // Register tag types -- each gets its own table (pc_event_tag_student, pc_event_tag_course)
        opts.Events.RegisterTagType<StudentId>("student")
            .ForAggregate<StudentCourseEnrollment>();
        opts.Events.RegisterTagType<CourseId>("course")
            .ForAggregate<StudentCourseEnrollment>();
    });
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L30-L42' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_registering_tag_types' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Each tag type gets its own table (`pc_event_tag_student`, `pc_event_tag_course`, etc.) with a composite primary key of `(value, seq_id)`.

### Tag Type Requirements

Tag types should be simple wrapper records around a primitive value:

<!-- snippet: sample_polecat_dcb_tag_type_definitions -->
<a id='snippet-sample_polecat_dcb_tag_type_definitions'></a>
```cs
// Strong-typed tag identifiers
public record StudentId(Guid Value);
public record CourseId(Guid Value);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.Tests.Shared/Events/DcbDocumentationTypes.cs#L9-L13' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tag_type_definitions' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Supported inner value types: `Guid`, `string`, `int`, `long`, `short` and, since 6.3, `DateOnly`. Each tag type gets a
tag table whose `value` column has the matching SQL Server type (`uniqueidentifier`, `varchar`, `int`, `bigint`,
`smallint`, `date`).

<Badge type="tip" text="6.3" /> A tag type wrapping anything else is refused where it is registered, by all three
`RegisterTagType` overloads, rather than when the store builds its tag table at startup:

```text
Unsupported tag value type 'DateTime' for tag type 'HotelManagement.BookingMoment'. Supported types: String, Guid,
Int32, Int64, Int16, DateOnly. A tag table keeps the tag's inner value in a column of that type, so wrap one of them
instead.
```

A tag type registered some other way is refused when the store is built, and [tag type discovery](#tag-type-discovery)
passes over a projection identity wrapping an unsupported type with a logged warning instead of registering it.
`DateTime` and `DateTimeOffset` are not supported, because the same instant has more than one text form. The list of
supported inner types is JasperFx's `TagValueCodec.SupportedValueTypes`.

#### A Day as a Tag <Badge type="tip" text="6.3" /> {#dateonly-tags}

A day is a natural DCB key: a room's bookings for a night, or a team's capacity for a shift. Wrap a `DateOnly`:

```cs
// A day as a DCB tag: a date column in its tag table
public readonly record struct BookingDay(DateOnly Value);

public record DayRoomBooked(string Guest, [property: DcbTag] BookingDay Day);
```

A `DateOnly` tag value is stored in a `date` column. Wherever it has to be text, it is written as `yyyy-MM-dd`, whatever
the culture of the process or the session's `LANGUAGE` and `DATEFORMAT`. That covers the DCB consistency check's keys in
`pc_dcb_tag_version`, [tag value listing](#listing-a-tag-s-values), `HasTagValue()` and the tags read back with
`QueryByTagsAsync(query, includeTags: true)`, which come back as `BookingDay`. Two processes with different cultures that
tag the same day lock the same key, and the consistency check sees each other's appends. Listing a tag's values returns
days in date order, and a `Prefix` of `2026-12` selects a month.

### Registering Tag Types under Trimming or Native AOT

`RegisterTagType<TTag>()` finds the tag's inner value by reflecting over the tag type, so it is marked
`[RequiresUnreferencedCode]` and `[RequiresDynamicCode]`, and an application analyzed for trimming or
Native AOT gets IL2026/IL3050 warnings where it calls it. Pass the unwrapper explicitly instead, which
builds the registration from `TagTypeRegistration.FromUnwrapper<TTag, TInner>` with no reflection:

```cs
opts.Events.RegisterTagType<StudentId, Guid>(x => x.Value, "student")
    .ForAggregate<StudentCourseEnrollment>();
```

The table suffix is optional and defaults to the tag type's name.

### Tag Types from Projection Identities <Badge type="tip" text="6.0" /> {#tag-type-discovery}

An aggregate projection keyed by a strong-typed identifier is registered as a tag type for you when the store is
built, so you can query and bound by that identifier with no `RegisterTagType()` call:

<!-- snippet: sample_polecat_dcb_discovered_tag_type_aggregate -->
<a id='snippet-sample_polecat_dcb_discovered_tag_type_aggregate'></a>
```cs
// A strong-typed identifier that is never registered as a tag type
public readonly record struct RepairOrderId(Guid Value);

public record RepairOrderOpened(string Vehicle);

public record RepairOrderAssigned(string Mechanic);

// Snapshotted, so its projection is keyed by RepairOrderId
public partial class RepairOrder
{
    public RepairOrderId Id { get; set; }
    public string Vehicle { get; set; } = string.Empty;
    public string? Mechanic { get; set; }

    public static RepairOrder Create(IEvent<RepairOrderOpened> e) =>
        new() { Id = new RepairOrderId(e.StreamId), Vehicle = e.Data.Vehicle };

    public void Apply(RepairOrderAssigned e) => Mechanic = e.Mechanic;
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_type_discovery_tests.cs#L9-L31' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_discovered_tag_type_aggregate' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

<!-- snippet: sample_polecat_dcb_discovered_tag_type -->
<a id='snippet-sample_polecat_dcb_discovered_tag_type'></a>
```cs
opts.Events.AddEventType<RepairOrderOpened>();
opts.Events.AddEventType<RepairOrderAssigned>();

// No RegisterTagType<RepairOrderId>(): the projection's identity is registered as a
// tag type, for RepairOrder, when the store is built
opts.Projections.Snapshot<RepairOrder>(SnapshotLifecycle.Inline);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_type_discovery_tests.cs#L69-L78' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_discovered_tag_type' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

`RepairOrderId` gets the tag table an explicit `RegisterTagType<RepairOrderId>()` would give it, and it's associated
with `RepairOrder`, so `FetchForWritingByTags<RepairOrder>()` and `AggregateByTagsAsync<RepairOrder>()` work with it.
Polecat still doesn't tag your events for you, so attach the tag with `WithTag()`, a [tag rule](#tag-rules) or a
[`[DcbTag]` member](#dcb-tag-attribute) as you would for any other tag type.

A few rules:

- Primitive identities (`Guid`, `string`, `int`, `long`, `short` and `DateOnly`) are never tags.
- An explicit `RegisterTagType()` wins over a discovered one, so register it yourself to pick the table suffix.
- An identity that can't be registered automatically, under Native AOT or when the trimmer removed its members, is
  logged as a warning naming the `RegisterTagType<TTag, TInner>()` line to add instead. It never stops the store.

This is on by default, as it is in Marten. A discovered tag type is a schema change like any other tag type: it adds
its `pc_event_tag_*` table, and the first tag type in a store also adds `pc_dcb_tag_version` and its sequence. If
you use strong-typed identifiers but not DCB, turn it off:

<!-- snippet: sample_polecat_dcb_turn_off_tag_type_discovery -->
<a id='snippet-sample_polecat_dcb_turn_off_tag_type_discovery'></a>
```cs
// Strong-typed identifiers, but no DCB: keep the tag tables out of the schema
opts.Events.AutoDiscoverTagTypes = false;
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_type_discovery_tests.cs#L119-L124' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_turn_off_tag_type_discovery' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

`RestoreV5Defaults()` turns it off too.

<Badge type="tip" text="6.3" /> Discovery also registers the type of every [`[DcbTag]` member](#dcb-tag-attribute) on an
event type you registered with `AddEventType()`, so a tag type that is only ever used through `[DcbTag]` needs no
`RegisterTagType()` call either. It sees the event types registered when the store is built. Register the event type
explicitly, or register the tag type, if Polecat would otherwise first meet the event when it is appended.

## Tagging Events

Use `BuildEvent` and `WithTag` to attach tags before appending:

<!-- snippet: sample_polecat_dcb_tagging_events -->
<a id='snippet-sample_polecat_dcb_tagging_events'></a>
```cs
var enrolled = theSession.Events.BuildEvent(new StudentEnrolled("Alice", "Math"));
enrolled.WithTag(studentId, courseId);
theSession.Events.Append(streamId, enrolled);
await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L51-L56' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tagging_events' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Events can have multiple tags of different types. Tags are persisted to their respective tag tables in the same transaction as the event.

A tag has to be of a registered tag type. Since 6.0, `WithTag()` with a type you never registered throws when the
event is appended, instead of saving the event and silently dropping a tag Polecat has nowhere to put.

### Tag Rules <Badge type="tip" text="6.0" /> {#tag-rules}

Tagging every event at its call site is a rule nothing enforces, and a forgotten tag isn't an error to a tag query: it's
simply absent from the answer. A tag rule states the rule once, and Polecat applies it wherever the event is built.
Say the events name their identifiers as plain `Guid`s:

<!-- snippet: sample_polecat_dcb_tag_rule_events -->
<a id='snippet-sample_polecat_dcb_tag_rule_events'></a>
```cs
// Tag types: strong-typed identifiers wrapping one value
public record InvoiceId(Guid Value);
public record LineId(Guid Value);

// The events name their identifiers as plain Guids, so tag inference can't find them
public interface IInvoiceEvent
{
    Guid Invoice { get; }
}

public record InvoiceOpened(Guid Invoice, string Customer) : IInvoiceEvent;
public record LineInvoiced(Guid Invoice, Guid Line, decimal Amount) : IInvoiceEvent;
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_sources_documentation_samples.cs#L8-L23' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tag_rule_events' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Register the tag types, and tell Polecat how to derive each tag from an event:

<!-- snippet: sample_polecat_dcb_tag_rules -->
<a id='snippet-sample_polecat_dcb_tag_rules'></a>
```cs
opts.Events.RegisterTagType<InvoiceId>("invoice");
opts.Events.RegisterTagType<LineId>("line");

// Declared on an interface, so it reaches every event that belongs to an invoice
opts.Events.TagWith<IInvoiceEvent>(e => new InvoiceId(e.Invoice));
opts.Events.TagWith<LineInvoiced>(e => new LineId(e.Line));
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_sources_documentation_samples.cs#L53-L62' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tag_rules' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

This closes the two gaps that [tag inference](#tag-routing) leaves open. Inference matches a property by its *type*, so
an event that names its identifiers as `Guid` or `string` can never be inferred, and it only runs on the
`IEventBoundary` path. A rule applies to ordinary appends, `StartStream`, aggregate handlers and DCB boundaries alike,
because it runs where the event is built.

Rules compose the way you'd expect:

- returning `null` leaves the event untagged;
- a rule declared on a base type or interface applies to every event assignable to it;
- several rules may contribute different tag types to one event;
- a tag type already on the event is left alone, so a rule never fights an explicit `WithTag()`.

A rule that produces a tag type you never registered throws, rather than writing an event whose tag no query can ever
match.

#### Typed Tag Rules <Badge type="tip" text="6.0" /> {#typed-tag-rules}

Give `TagWith` a second type argument, the tag type the rule produces, and it tags the event exactly the same way:

<!-- snippet: sample_polecat_dcb_typed_tag_rules -->
<a id='snippet-sample_polecat_dcb_typed_tag_rules'></a>
```cs
// The second type argument is the tag type the rule produces
opts.Events.TagWith<IInvoiceEvent, InvoiceId>(e => new InvoiceId(e.Invoice));
opts.Events.TagWith<LineInvoiced, LineId>(e => new LineId(e.Line));

// A struct tag type works too, and null still leaves the event untagged
opts.Events.TagWith<InvoiceOpened, InvoiceTermId>(e =>
    e.Customer == "" ? null : new InvoiceTermId(e.Invoice));
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_sources_documentation_samples.cs#L73-L83' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_typed_tag_rules' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Prefer the typed form. An untyped rule returns `object`, so nothing outside the rule knows which tag it adds until it
runs. A typed rule declares its tag type, so `EventRegistry.TagTypesFromRules(eventType)` can list it (counting rules
declared on base types and interfaces), and an Event Model, Wolverine's `describe-event-model` for one, can report the
tag on the event the same way it reports a `[DcbTag]` member. `TagEventsBy()` below can't declare its tag types, so an
Event Model won't show the tags it adds.

When an application already owns a single place that knows what an event is about, hand that over whole instead of
restating it as one registration per tag type:

<!-- snippet: sample_polecat_dcb_tag_events_by -->
<a id='snippet-sample_polecat_dcb_tag_events_by'></a>
```cs
opts.Events.TagEventsBy(data => data switch
{
    LineInvoiced e => [new InvoiceId(e.Invoice), new LineId(e.Line)],
    IInvoiceEvent e => [new InvoiceId(e.Invoice)],
    _ => Array.Empty<object>()
});
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_sources_documentation_samples.cs#L91-L100' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tag_events_by' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Return an empty sequence to leave an event untagged. The rule receives the event body: the stream is assigned after the
event is built, so it isn't available here.

### Tag Members with `[DcbTag]` <Badge type="tip" text="6.0" /> {#dcb-tag-attribute}

When the identifiers are already members of the event, of the tag types themselves, mark them with `[DcbTag]` and leave
out the rule:

<!-- snippet: sample_polecat_dcb_tag_members -->
<a id='snippet-sample_polecat_dcb_tag_members'></a>
```cs
// The identifiers are members of the event, of the tag types themselves
public record SeatReserved(
    [property: DcbTag] InvoiceId Invoice,
    [property: DcbTag] LineId Line,
    string Seat);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_sources_documentation_samples.cs#L25-L33' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tag_members' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

`DcbTagAttribute` lives in `JasperFx.Events`, so the same event types carry their tags on Polecat, Marten and Fisher. It
goes on properties and fields; a record's positional parameter needs the `property:` target, as above. Like a rule, a
`[DcbTag]` member applies wherever Polecat builds the event. A member whose value is `null` adds no tag. Since 6.3,
[tag type discovery](#tag-type-discovery) registers the member's type for an event type registered with
`AddEventType()`. Otherwise register the tag type as usual, or the event throws when it's built, whatever the member's
value:

<!-- snippet: sample_polecat_dcb_tag_members_registration -->
<a id='snippet-sample_polecat_dcb_tag_members_registration'></a>
```cs
// [DcbTag] never registers a tag type; register it as usual
opts.Events.RegisterTagType<InvoiceId>("invoice");
opts.Events.RegisterTagType<LineId>("line");
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_sources_documentation_samples.cs#L212-L218' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tag_members_registration' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The tags on an event come from three places, applied in this order, and each one leaves alone a tag type the event
already carries:

1. explicit `WithTag()` calls,
2. `[DcbTag]` members, base types' first,
3. tag rules, in the order they were registered.

The attribute, the generated readers behind it and the rules are shared with Marten and Fisher. JasperFx's
[DCB tags](https://shared-libs.jasperfx.net/events/dcb-tags) page covers them in more detail.

## Projections Grouped by Tags

A multi-stream projection can group its events by a tag type with `IdentityFromTag<TTag>()`. See
[A Projected Document per Tag Value](#projecting-by-tag) below.

## Querying Events by Tags

Use `EventTagQuery` to build a query, then execute it with `QueryByTagsAsync`:

<!-- snippet: sample_polecat_dcb_query_by_single_tag -->
<a id='snippet-sample_polecat_dcb_query_by_single_tag'></a>
```cs
var query = new EventTagQuery().Or<StudentId>(studentId);
var events = await session2.Events.QueryByTagsAsync(query, TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L59-L62' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_query_by_single_tag' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The read-only tag queries, `QueryByTagsAsync()`, `EventsExistAsync()` and `AggregateByTagsAsync()`, are on
`IQuerySession.Events` too <Badge type="tip" text="6.0" />, so a read model or an HTTP query endpoint doesn't need a
document session for them:

<!-- snippet: sample_polecat_dcb_query_by_tags_on_a_query_session -->
<a id='snippet-sample_polecat_dcb_query_by_tags_on_a_query_session'></a>
```cs
await using IQuerySession query = theStore.QuerySession();
var events = await query.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(studentId),
    TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_queries_on_a_query_session.cs#L71-L77' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_query_by_tags_on_a_query_session' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

### Multiple Tags (OR)

<!-- snippet: sample_polecat_dcb_query_multiple_tags_or -->
<a id='snippet-sample_polecat_dcb_query_multiple_tags_or'></a>
```cs
var query = new EventTagQuery()
    .Or<StudentId>(student1)
    .Or<StudentId>(student2);

var events = await session2.Events.QueryByTagsAsync(query, TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L88-L94' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_query_multiple_tags_or' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

### Filtering by Event Type

<!-- snippet: sample_polecat_dcb_query_by_event_type -->
<a id='snippet-sample_polecat_dcb_query_by_event_type'></a>
```cs
var query = new EventTagQuery()
    .Or<AssignmentSubmitted, StudentId>(studentId);

var events = await session2.Events.QueryByTagsAsync(query, TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L115-L120' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_query_by_event_type' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Events are always returned ordered by sequence number (global append order).

### Reading Every Tag Back

An event read from the store doesn't carry its tags unless you ask: `IEvent.Tags` is null. Ask, and every
event carries **all** of its tags, not only the one that selected it:

```cs
var events = await session.Events.QueryByTagsAsync(query, includeTags: true);

var page = await ((IEventStore)store).OpenReadOnlyEventStore().QueryEventsAsync(new EventQuery
{
    TagValues = { ["CourseId"] = courseId.Value.ToString() },
    IncludeTags = true
});
```

An event with no tags then has an empty list rather than null, so `Tags == null` always means "not asked
for". The tags of a page are read in one extra query keyed on the page's sequences, and under conjoined
tenancy each tag is matched to its event by tenant. A read that doesn't ask makes no extra query.

### Listing a Tag's Values

`IEventDatabase.FetchTagValuesAsync` lists the values one tag type has, each with the number of live events
carrying it and the first and last of their sequences, paged by value:

```cs
var database = (await ((IEventStore)store).AllDatabases()).Single();

var page = await database.FetchTagValuesAsync(new TagValueQuery("CourseId") { PageSize = 100 });
while (true)
{
    foreach (var value in page.Values)
    {
        Console.WriteLine($"{value.Value}: {value.EventCount} events, {value.FirstSequence}..{value.LastSequence}");
    }

    if (page.NextAfter == null) break;
    page = await database.FetchTagValuesAsync(new TagValueQuery("CourseId") { After = page.NextAfter });
}
```

- The tag is named by its CLR type name or its table suffix, in any case. An unknown name throws
  `ArgumentException`.
- Paging is a keyset on the value (`After` is exclusive), so a page is a range read of the tag table's
  primary key, never an offset. Values come in SQL Server's own order of the stored type: a numeric tag
  orders as a number, and a `Guid` tag in `uniqueidentifier` order, which compares the last bytes first and
  is **not** the order of the strings. Values are always returned in their canonical string form (a `Guid`
  as lowercase `"d"`), and `NextAfter` is the last value of the page in that form.
- `Prefix` narrows to values whose string form starts with it, ordinally and case-insensitively.
- `TenantId` narrows to one tenant under conjoined tenancy; without it every tenant's events are counted
  together under one row per value.
- Events in archived streams are not counted, and a value only archived events carry is not listed.

### Tag Predicates in LINQ (`HasTag`)

Tag predicates can also compose directly into a LINQ `Where()` over an event query, alongside ordinary event predicates (timestamp, event type, stream). Use the `IEvent.HasTag<TTag>(value)` marker method:

<!-- snippet: sample_polecat_dcb_has_tag_linq -->
<a id='snippet-sample_polecat_dcb_has_tag_linq'></a>
```cs
var events = await session.Events.QueryAllRawEvents()
    .Where(e => e.HasTag<StudentId>(alice))
    .ToListAsync(TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_linq_where_tests.cs#L53-L59' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_has_tag_linq' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

`HasTag` compiles to the same tag-table subquery that `QueryByTagsAsync` emits (a correlated `seq_id IN (SELECT seq_id FROM pc_event_tag_{suffix} WHERE value = @p)` predicate), and under conjoined tenancy it is automatically tenant-scoped. AND-ing several `HasTag` calls with normal predicates is supported:

```cs
var events = await session.Events.QueryAllRawEvents()
    .Where(e => e.HasTag<StudentId>(alice)
             && e.HasTag<CourseId>(math)
             && e.Timestamp > cutoff)
    .ToListAsync();
```

For OR-across-tags or the richer tag/event-type interplay, keep using the `EventTagQuery` builder with `QueryByTagsAsync` — that remains the rich escape hatch. `HasTag` is a marker method recognized by the LINQ provider; calling it outside a Polecat event query throws `NotSupportedException`, and using an unregistered tag type throws `InvalidOperationException`.

## Aggregating by Tags

Build an aggregate from tagged events, similar to `AggregateStreamAsync` but across streams. First define an aggregate that applies the tagged events:

<!-- snippet: sample_polecat_dcb_aggregate -->
<a id='snippet-sample_polecat_dcb_aggregate'></a>
```cs
// Aggregate for DCB
public partial class StudentCourseEnrollment
{
    public Guid Id { get; set; }
    public string StudentName { get; set; } = "";
    public string CourseName { get; set; } = "";
    public List<string> Assignments { get; set; } = new();
    public bool IsDropped { get; set; }

    public void Apply(StudentEnrolled e)
    {
        StudentName = e.StudentName;
        CourseName = e.CourseName;
    }

    public void Apply(AssignmentSubmitted e)
    {
        Assignments.Add(e.AssignmentName);
    }

    public void Apply(StudentDropped e)
    {
        IsDropped = true;
    }
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.Tests.Shared/Events/DcbDocumentationTypes.cs#L28-L54' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_aggregate' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Then aggregate across streams by tag query:

<!-- snippet: sample_polecat_dcb_aggregate_by_tags -->
<a id='snippet-sample_polecat_dcb_aggregate_by_tags'></a>
```cs
var query = new EventTagQuery()
    .Or<StudentId>(studentId)
    .Or<CourseId>(courseId);

var aggregate = await session2.Events.AggregateByTagsAsync<StudentCourseEnrollment>(query, TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L142-L148' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_aggregate_by_tags' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Returns `null` if no matching events are found.

### In a Batch Query <Badge type="tip" text="6.2" /> {#batch-tag-queries}

The read-only tag queries are in the batch API too, so a tag read shares one round trip with the batch's other loads
and queries. `batch.Events.QueryByTags(query)` returns the matching events in sequence order, and
`batch.Events.AggregateByTags<T>(query)` folds them into `T`, or returns `null` when nothing matches. They read the
same events as `QueryByTagsAsync` and `AggregateByTagsAsync`: the session's tenant under conjoined tenancy, and no
archived events. Both work from a plain `IQuerySession`, and both are on the batch itself as well
(`batch.QueryByTags(query)`).

<!-- snippet: sample_polecat_dcb_tag_queries_in_a_batch -->
<a id='snippet-sample_polecat_dcb_tag_queries_in_a_batch'></a>
```cs
await using IQuerySession query = theStore.QuerySession();
var batch = query.CreateBatchQuery();

var loaded = batch.Load<Gh1227Note>(note.Id);
var queried = batch.Events.QueryByTags(new EventTagQuery().Or<StudentId>(studentId));
var aggregated = batch.Events.AggregateByTags<StudentCourseEnrollment>(
    new EventTagQuery().Or<StudentId>(studentId).Or<CourseId>(courseId));

await batch.Execute(TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_tag_queries_in_a_batch.cs#L80-L92' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_tag_queries_in_a_batch' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Unlike [`FetchForWritingByTags`](#fetch-for-writing-consistency-boundary), these reads capture no consistency
boundary: `SaveChangesAsync` checks nothing for them. A query with no conditions is refused with an
`ArgumentException` when it is added to the batch.

### A Projected Document per Tag Value <Badge type="tip" text="6.0" /> {#projecting-by-tag}

`AggregateByTagsAsync()` builds the aggregate from scratch every time you ask for it. If you'd rather keep that view
around as a stored document, write a multi-stream projection and group it by the tag with `IdentityFromTag<TTag>()`.
Every event that carries a `TTag` tag goes to the document whose identity is that tag's value, whatever stream the event
was appended to.

Here's a little library. Every loan and every fine is its own stream, and every event says which member it's about:

<!-- snippet: sample_polecat_identity_from_tag_events -->
<a id='snippet-sample_polecat_identity_from_tag_events'></a>
```cs
// The tag type: a strong-typed identifier wrapping one value
public record MemberId(Guid Value);

// Every event that's about a library member says which one
public interface IMemberEvent
{
    Guid Member { get; }
}

// Each loan is its own stream
public record BookBorrowed(Guid Member, string Title) : IMemberEvent;
public record BookReturned(Guid Member, string Title) : IMemberEvent;

// And so is each fine
public record FineIssued(Guid Member, decimal Amount) : IMemberEvent;
public record FinePaid(Guid Member, decimal Amount) : IMemberEvent;
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/identity_from_tag_documentation_samples.cs#L9-L28' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_identity_from_tag_events' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Register the tag type, and add a [tag rule](#tag-rules) so that every member event gets tagged with its member when
it's built. Nobody has to remember to call `WithTag()`:

<!-- snippet: sample_polecat_identity_from_tag_with_a_tag_rule -->
<a id='snippet-sample_polecat_identity_from_tag_with_a_tag_rule'></a>
```cs
// One tag table, pc_event_tag_member
opts.Events.RegisterTagType<MemberId>("member");

// Tag every member event with its member when the event is built,
// whatever stream it goes to
opts.Events.TagWith<IMemberEvent>(e => new MemberId(e.Member));
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/identity_from_tag_documentation_samples.cs#L86-L95' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_identity_from_tag_with_a_tag_rule' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The projection only has to say which tag type it groups by:

<!-- snippet: sample_polecat_identity_from_tag_projection -->
<a id='snippet-sample_polecat_identity_from_tag_projection'></a>
```cs
public class MemberActivity
{
    public Guid Id { get; set; }
    public int BooksBorrowed { get; set; }
    public int BooksOut { get; set; }
    public decimal FinesOwed { get; set; }
}

public partial class MemberActivityProjection : MultiStreamProjection<MemberActivity, Guid>
{
    public MemberActivityProjection()
    {
        // Every event tagged with a MemberId goes to the member the tag names,
        // whichever stream it was appended to
        IdentityFromTag<MemberId>();
    }

    public void Apply(BookBorrowed e, MemberActivity activity)
    {
        activity.BooksBorrowed++;
        activity.BooksOut++;
    }

    public void Apply(BookReturned e, MemberActivity activity) => activity.BooksOut--;

    public void Apply(FineIssued e, MemberActivity activity) => activity.FinesOwed += e.Amount;

    public void Apply(FinePaid e, MemberActivity activity) => activity.FinesOwed -= e.Amount;
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/identity_from_tag_documentation_samples.cs#L30-L62' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_identity_from_tag_projection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

<!-- snippet: sample_polecat_registering_an_inline_identity_from_tag_projection -->
<a id='snippet-sample_polecat_registering_an_inline_identity_from_tag_projection'></a>
```cs
// Updated in the same transaction as the events
opts.Projections.Add(new MemberActivityProjection(), ProjectionLifecycle.Inline);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/identity_from_tag_documentation_samples.cs#L175-L180' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_registering_an_inline_identity_from_tag_projection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Now append events to as many streams as you like. The tag rule does the tagging, and the projection collects each
member's events into one `MemberActivity` document:

<!-- snippet: sample_polecat_identity_from_tag_appending_across_streams -->
<a id='snippet-sample_polecat_identity_from_tag_appending_across_streams'></a>
```cs
await using var session = theStore.LightweightSession();

// Alice borrows two books and returns one. Every loan is a separate stream
var dune = session.Events.StartStream(new BookBorrowed(alice, "Dune")).Id;
session.Events.StartStream(new BookBorrowed(alice, "Emma"));
session.Events.Append(dune, new BookReturned(alice, "Dune"));

// Bob borrows one book, and runs up a fine that he pays half of
session.Events.StartStream(new BookBorrowed(bob, "Ulysses"));
var fine = session.Events.StartStream(new FineIssued(bob, 4m)).Id;
session.Events.Append(fine, new FinePaid(bob, 2m));

// No explicit WithTag() anywhere: the tag rule tagged every event
await session.SaveChangesAsync(TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/identity_from_tag_documentation_samples.cs#L128-L145' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_identity_from_tag_appending_across_streams' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

A `TagEventsBy()` rule feeds the projection just the same, and so do `[DcbTag]` members and explicit `WithTag()` calls:

<!-- snippet: sample_polecat_identity_from_tag_with_tag_events_by -->
<a id='snippet-sample_polecat_identity_from_tag_with_tag_events_by'></a>
```cs
opts.Events.RegisterTagType<MemberId>("member");

// The same tags, from one place that knows what every event is about
opts.Events.TagEventsBy(data => data switch
{
    IMemberEvent e => [new MemberId(e.Member)],
    _ => Array.Empty<object>()
});
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/identity_from_tag_documentation_samples.cs#L100-L111' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_identity_from_tag_with_tag_events_by' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The projection can run `Inline` or `Async`. Polecat stores the tags with the events, and `IdentityFromTag()` tells the
async daemon to read them back, so the daemon and a rebuild group the events exactly the way the inline projection did:

<!-- snippet: sample_polecat_rebuilding_an_identity_from_tag_projection -->
<a id='snippet-sample_polecat_rebuilding_an_identity_from_tag_projection'></a>
```cs
// The daemon reads each event's stored tags back from the tag tables,
// and groups the events again by member
await daemon.RebuildProjectionAsync<MemberActivityProjection>(TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/identity_from_tag_documentation_samples.cs#L216-L222' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_rebuilding_an_identity_from_tag_projection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

A few things to know:

- Register the tag type with `RegisterTagType()`. Polecat only stores tags of a registered type, and the async daemon
  and rebuilds can only group by what was stored. A projection that groups by a tag type you never registered is
  refused when the store starts, with an `InvalidProjectionException` naming the `RegisterTagType()` line to add.
- The projection's identity is either the value the tag wraps (`Guid` here) or the tag type itself. The tag type can only
  be the identity if it's a valid [strong-typed identifier](/documents/identity) for a document, which means a `struct`.
  A `record` class tag is refused with a message that says so; use the wrapped value as the identity instead.
- When the projection's identity is the tag type itself, Polecat registers it for you, as Marten does (see
  [Tag Types from Projection Identities](#tag-type-discovery)). With `AutoDiscoverTagTypes` off, register it yourself.
- An event tagged with two values of the tag type goes to both documents.
- An event with no tag of that type isn't applied to any document, even if the projection has an `Apply()` method for it.

### One Document per Tag Value with `SingleTagProjection` <Badge type="tip" text="6.2" /> {#single-tag-projection}

When a projection's only grouping is a tag, `SingleTagProjection<TDoc, TTag, TId>` (keyed by the value the tag wraps) or
`SingleTagProjection<TDoc, TTag>` (keyed by the tag itself) says so in one line. It is a `MultiStreamProjection` whose
constructor declares `IdentityFromTag<TTag>()` for you, so everything above applies: the tag type has to be registered,
an event tagged with several values folds into each of their documents, an event with no tag of that type reaches no
document, and the async daemon can park, replay and rebuild one document by its tag. It is the form for a tag whose events
are spread over many streams, such as a room number; a tag whose value is a stream's identity is better served by a
[stream-identity tag](#stream-identity-tags) and a single-stream projection. It is the same shape as Marten's
(Marten 10.2), on the shared `ISingleTagProjection` contract from JasperFx.

<!-- snippet: sample_polecat_single_tag_projection -->
<a id='snippet-sample_polecat_single_tag_projection'></a>
```cs
// A room's events are spread over many streams: bookings, cleanings, repairs
public record RoomNumber(int Value);

public record RoomBooked(int Nights);

public record RoomCleaned;

public record RoomRetired;

public class Room
{
    public int Id { get; set; }
    public int Nights { get; set; }
    public int Cleanings { get; set; }
}

// One Room document per RoomNumber tag value, keyed by the int the tag wraps
public partial class RoomProjection : SingleTagProjection<Room, RoomNumber, int>
{
    public Room Create(RoomBooked e) => new() { Nights = e.Nights };

    public void Apply(RoomBooked e, Room room) => room.Nights += e.Nights;

    public void Apply(RoomCleaned e, Room room) => room.Cleanings++;

    public bool ShouldDelete(RoomRetired e) => true;
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/single_tag_projections.cs#L11-L41' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_single_tag_projection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

A self-aggregating document marked `[AggregateByTag(typeof(TTag))]` and registered with `Snapshot<T>()` is the same
projection with no projection class, and `Advanced.RebuildSingleTagAsync<T>(tagValue)` rebuilds one tag value's document.
Registration, the inline and async lifecycles, `[AggregateByTag]` documents, composites, rebuilding one tag value and the
limits are all in [Single Tag Projections](/events/projections/single-tag-projections).

### Identity-less Boundary Aggregates

The `StudentCourseEnrollment` aggregate above carries an `Id` property, so Polecat's source generator emits its evolver automatically and no extra annotation is needed.

Some DCB aggregates, though, are *pure boundary aggregates*: they span streams only by tag and have **no single-stream identity** -- no `Id` property and no `[AggregateIdentity]`. For these, mark the aggregate type with `[BoundaryAggregate]` (from `JasperFx.Events.Aggregation`) so the source generator emits an evolver for it, or let the generator infer it from how you use it (see [Inferred Boundary Aggregates](#inferred-boundary-aggregates) below):

```csharp
using JasperFx.Events.Aggregation;

[BoundaryAggregate]
public partial class CourseEnrollmentSummary
{
    public int EnrolledCount { get; private set; }
    public List<string> Students { get; } = new();

    public void Apply(StudentEnrolled e)
    {
        Students.Add(e.StudentName);
        EnrolledCount++;
    }

    public void Apply(StudentDropped e)
    {
        EnrolledCount--;
    }
}
```

Register its tag types as usual. `ForAggregate<T>()` is optional here:

```csharp
opts.Events.RegisterTagType<CourseId>("course")
    .ForAggregate<CourseEnrollmentSummary>();
```

`AggregateByTagsAsync<T>` and `FetchForWritingByTags<T>` take the aggregate type as their type argument, so they work
against the boundary aggregate whether or not any tag type names it. What `ForAggregate<T>()` decides is which stream an
event appended through the boundary lands on: the stream named by the first `ForAggregate` tag, or a new stream for
every event when no tag has one. See [Tag Routing](#tag-routing).

### Inferred Boundary Aggregates <Badge type="tip" text="6.4" /> {#inferred-boundary-aggregates}

The `[BoundaryAggregate]` marker isn't needed when the aggregate's own assembly uses the type as a boundary. The
JasperFx source generator (JasperFx 3.34 and later) treats an identity-less aggregate as a boundary aggregate when that
assembly calls `FetchForWritingByTags<T>()` or `AggregateByTagsAsync<T>()` with it, takes an `IEventBoundary<T>`
parameter, or uses it as a Wolverine `[DcbModel]`, `[BoundaryModel]` or `[ReadDcbModel]`:

<!-- snippet: sample_polecat_dcb_inferred_boundary_aggregate -->
<a id='snippet-sample_polecat_dcb_inferred_boundary_aggregate'></a>
```cs
// A boundary aggregate with no [BoundaryAggregate] marker and no identity. The
// FetchForWritingByTags<TheaterSeatCount>() and AggregateByTagsAsync<TheaterSeatCount>() calls
// below, in this same assembly, are what make the source generator treat it as one
// (jasperfx#1454, polecat#1248).
public partial class TheaterSeatCount
{
    public int Reserved { get; set; }

    public void Apply(TheaterSeatReserved _) => Reserved++;
    public void Apply(TheaterSeatReleased _) => Reserved--;
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_inferred_boundary_aggregate_tests.cs#L15-L29' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_inferred_boundary_aggregate' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Polecat asks JasperFx's `BoundaryAggregates.IsBoundaryAggregate(type)` which types those are, so an inferred boundary
aggregate is fetched exactly like one marked `[BoundaryAggregate]`. Before 6.4 Polecat looked for the attribute alone,
and an inferred one failed because it was resolved as an ordinary aggregate that needs an `Id`
([#1248](https://github.com/JasperFx/polecat/issues/1248)).

**Why the marker, or a use the generator can see, is required.** Without a single-stream identity the source generator can't infer a `TId`, so it *intentionally* emits nothing for an identity-less aggregate it has no other reason to treat as a boundary. A bare no-`Id` aggregate is far more often a forgotten `Id` property than a deliberate boundary aggregate, and silently generating an evolver would mask that mistake. The generator only sees uses in the aggregate's **own** assembly, so a boundary aggregate used only from another assembly still needs `[BoundaryAggregate]` (the generator's JFXEVT022 warning points this out). Without either, the DCB fetch/aggregate path fails fast at runtime:

```
InvalidProjectionException: No source-generated dispatcher found
for SingleStreamProjection<CourseEnrollmentSummary, string>
```

(The `string` type argument is vestigial -- it matches the `SingleStreamProjection<T, string>` the DCB aggregator builds and is never used by boundary-aggregate dispatch.)

The marker's opposite mistake is caught at build time: a `[BoundaryAggregate]` type with no `Evolve` method and no conventional `Apply` or `Create` methods has nothing to fold events with, and fails the build with `JFXEVT007`. See [Build Diagnostics](https://shared-libs.jasperfx.net/codegen/diagnostics#projections-and-aggregates).

**Placement.** Put `[BoundaryAggregate]` on the aggregate type itself, and keep the type `partial` so the generator can attach the emitted dispatcher. The attribute must sit on the type **in its own defining assembly** -- that is the compilation the generator emits the `[assembly: GeneratedEvolver]` into, and it is the assembly the runtime scans (`typeof(T).Assembly`) when resolving the evolver.

**Aggregates with an `Id` need no marker** and keep working unchanged -- `[BoundaryAggregate]` is only for the identity-less case.

::: tip
`[BoundaryAggregate]` requires JasperFx.Events 2.0.0-alpha.21 / JasperFx.Events.SourceGenerator 2.0.0-alpha.13 or later. The marker is a JasperFx.Events source-generator concern, so its behavior is backend-agnostic -- it works identically across the Critter Stack event stores; only the surrounding `RegisterTagType<...>().ForAggregate<T>()` registration is Polecat's SQL Server-backed API.
:::

## Fetch for Writing (Consistency Boundary)

`FetchForWritingByTags` loads the aggregate and establishes a consistency boundary. At `SaveChangesAsync` time, Polecat checks whether any new events matching the query have been appended since the read, throwing `DcbConcurrencyException` if so:

<!-- snippet: sample_polecat_dcb_fetch_for_writing_by_tags -->
<a id='snippet-sample_polecat_dcb_fetch_for_writing_by_tags'></a>
```cs
await using var session2 = theStore.LightweightSession();
var query = new EventTagQuery().Or<StudentId>(studentId);
var boundary = await session2.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, TestContext.Current.CancellationToken);

// Read current state
var aggregate = boundary.Aggregate; // may be null if no events yet
var lastSequence = boundary.LastSeenSequence;

// Append via boundary
var assignment = session2.Events.BuildEvent(new AssignmentSubmitted("HW1", 95));
assignment.WithTag(studentId, courseId);
boundary.AppendOne(assignment);

// Save -- will throw DcbConcurrencyException if another session
// appended matching events after our read
await session2.SaveChangesAsync(TestContext.Current.CancellationToken);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L167-L184' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_fetch_for_writing_by_tags' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The appended event goes to a stream that Polecat picks from its tags. Here that is the student's stream, because
`StudentId` was registered with `ForAggregate`. See [Tag Routing](#tag-routing).

### Handling Concurrency Violations

<!-- snippet: sample_polecat_dcb_handling_concurrency -->
<a id='snippet-sample_polecat_dcb_handling_concurrency'></a>
```cs
public static async Task handling_a_concurrency_violation(IDocumentSession session)
{
    try
    {
        await session.SaveChangesAsync();
    }
    catch (DcbConcurrencyException violation)
    {
        // Reload and retry -- the boundary's tag query had new matching events since the read.
        // violation.Query is the original tag query, violation.LastSeenSequence the sequence
        // the boundary was read at.
        Console.WriteLine($"DCB violation on {violation.Query} at {violation.LastSeenSequence}");
    }
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L227-L242' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_handling_concurrency' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

::: tip
The consistency check only detects events that match the **same tag query**. Events appended to unrelated tags or streams will not cause a violation.
:::

::: warning
A session can establish more than one consistency boundary. If **several** of them are violated in the
same `SaveChangesAsync()`, Polecat throws an `AggregateException` carrying one
`DcbConcurrencyException` per violated boundary rather than a single exception. A session with one
boundary -- the common case, and what the sample above shows -- always throws the
`DcbConcurrencyException` directly, however many of its tags moved.
:::

### Where the boundary moved

A `DcbConcurrencyException` also says where the boundary moved, so a retry policy or a dead-letter
reader can tell what happened without reading the event store:

| Member | |
| :--- | :--- |
| `ConflictingSequence` | The first event appended after `LastSeenSequence` that the boundary's query matches |
| `ConflictingEventType` | That event's type name |
| `ConflictingTags` | The tags **from the query** that any conflicting event carries. For a boundary over a student OR a course, it tells you whether the course moved, the student, or both |

The message carries the same facts, because a dead letter keeps only the exception's type and message:

```text
DCB consistency violation: an event matching CourseId { Value = 7f3c... } (student_enrolled, sequence 1042) was appended after sequence 1038
```

Polecat reads these only when a save has lost, inside the transaction that lost, so a save that succeeds
pays nothing for them. A boundary whose query has more than 200 conditions reports `ConflictingSequence`
and `ConflictingEventType` and leaves `ConflictingTags` empty. Before Polecat 6.0 the members were null,
and a boundary that lost on two of its tags threw an `AggregateException` of two exceptions.

## Checking Event Existence

If you only need to know whether any events matching a tag query exist -- without loading or deserializing them -- use `EventsExistAsync`. This is a lightweight existence check that avoids the overhead of fetching and materializing event data:

<!-- snippet: sample_polecat_dcb_events_exist_async -->
<a id='snippet-sample_polecat_dcb_events_exist_async'></a>
```cs
[Fact]
public async Task events_exist_returns_true_when_matching_events_found()
{
    var studentId = new StudentId(Guid.NewGuid());
    var courseId = new CourseId(Guid.NewGuid());
    var streamId = Guid.NewGuid();

    var enrolled = theSession.Events.BuildEvent(new StudentEnrolled("Alice", "Math"));
    enrolled.WithTag(studentId, courseId);
    theSession.Events.Append(streamId, enrolled);
    await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

    // Check existence -- lightweight, no event loading
    await using var session2 = theStore.LightweightSession();
    var query = new EventTagQuery().Or<StudentId>(studentId);
    var exists = await session2.Events.EventsExistAsync(query, TestContext.Current.CancellationToken);
    exists.ShouldBeTrue();
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/dcb_documentation_samples.cs#L244-L263' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_dcb_events_exist_async' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

This is useful for guard clauses and validation logic in DCB workflows where you need to check preconditions before appending new events.

`EventsExistAsync` is also available in batch queries via `batch.EventsExist(query)`.

## How It Works

### Storage

Each registered tag type creates a table:

```sql
CREATE TABLE [dbo].[pc_event_tag_student] (
    value uniqueidentifier NOT NULL,
    seq_id bigint NOT NULL,
    CONSTRAINT pk_pc_event_tag_student PRIMARY KEY (value, seq_id),
    CONSTRAINT fk_pc_event_tag_student_seq_id
        FOREIGN KEY (seq_id) REFERENCES [dbo].[pc_events](seq_id) ON DELETE CASCADE
);

CREATE INDEX ix_pc_event_tag_student_seq_id ON [dbo].[pc_event_tag_student] (seq_id);
```

The primary key answers "which events carry this tag". The index answers the opposite question, which
every delete from `pc_events` asks through the foreign key. A store whose tag tables predate it gets it
from its next schema migration as a plain `CREATE INDEX`, which holds a lock on the tag table while it
builds. To avoid that on a large table, build it yourself first with `ONLINE = ON` under the same name and
columns, and the migration leaves it alone.

The table's shape follows the event store's:

| Configuration | Difference |
| :--- | :--- |
| `TenancyStyle.Conjoined` | `tenant_id` joins the primary key |
| `UseTenantPartitionedEvents` | Also carries `tenant_ordinal`, and the foreign key is on `(seq_id, tenant_ordinal)`, because `seq_id` is numbered per tenant. The tag table itself is not partitioned |
| `UseArchivedStreamPartitioning` | `is_archived` joins the primary key and there is no foreign key. Polecat deletes the tag rows itself wherever it deletes events |

### Archived Events

`QueryByTagsAsync`, `EventsExistAsync`, `AggregateByTagsAsync` and `FetchForWritingByTags` leave out
archived events, as every other event query does. Archiving or un-archiving a stream also moves the
[version](#consistency-check) of each tag on its events, so it conflicts with a boundary that read those
tags: the boundary's decision was made from a set of events that has since changed. `AssignTagWhere` moves
the version of the tag it assigns for the same reason, and creates the row if the tag has none. An
assignment that matches no event of the session's tenant writes nothing. Tombstoning a stream conflicts
too, as [described below](#what-a-tombstone-erases).

The event store explorer's tag lookup (`IEventStore.QueryByTagsAsync`) still shows archived events,
because it is a diagnostic surface, like its stream reads.

::: warning
Through 5.47.0 these reads included archived events, so an application that relied on that will see
fewer events and may see `EventsExistAsync` answer `false`.
:::

### Consistency Check

Polecat keeps a side table, `pc_dcb_tag_version`, holding a version per tag value that moves whenever an
event carrying that tag value is appended. `FetchForWritingByTags` reads the version for every tag the query
names. At `SaveChangesAsync` time, before any events are inserted, Polecat checks those versions have not
moved. A boundary's save fails with `DcbConcurrencyException` exactly when an event its query matches was
appended after it read, which is the DCB specification's append condition.

**Reading a tag is not writing it.** The check locks each row the boundary read and compares it, and does
not move it. Only the tags on the events the save appends move a version. So two boundaries over the same
tag value both commit as long as neither appends an event the other's query matches. Through 5.x the check
also moved every version it read, so any two boundaries over one tag value conflicted (#972).

A row the boundary read and the save also appends under is checked and moved by one
`UPDATE ... WHERE version = @captured`. A row it only read is read `WITH (UPDLOCK, ROWLOCK)` and compared.
Either way concurrent saves over one row queue on its lock, and the second one compares against what the
first committed. The update lock does not hold up a `FetchForWritingByTags` read of the row, and it is a
locking read, so a check under `READ_COMMITTED_SNAPSHOT` still waits for and sees an append in flight. Every
row a save checks or moves is locked in one sorted pass, so two saves that each read the tag the other
appends under lose with a `DcbConcurrencyException` and never deadlock.

Every save that appends a tagged event moves the version, boundary or not — so an ordinary
`session.Events.Append(streamId, taggedEvent)` invalidates an in-flight boundary just as another
boundary save would.

A save that appends nothing does **not** check its boundaries. A boundary is a condition on an append,
so a session that read one and then wrote nothing has nothing for it to guard.

Under conjoined tenancy each row belongs to the tenant the events are stored under. When the events are not
conjoined, every row belongs to `*DEFAULT*`, whatever tenant id the session was opened with. A tag read returns
the same events for every tenant id then, so the rows have to be shared too. Before the fix for marten#6485 they
were keyed by the session's tenant id, and two sessions opened for different tenant ids could read the same
events through a boundary, both append, and both commit.

::: warning Upgrading a store with single tenanted events
A store written before that fix keeps its rows under the tenant ids that appended, and Polecat no longer reads
them. A boundary that finds no row for a tag still conflicts with an append made since the read, because that
append creates the row. During a rolling deployment, though, a node still running the previous release moves only
the row of its own session's tenant id, so a boundary read on an upgraded node does not see that node's appends,
and the other way round. If your sessions use more than one tenant id with single tenanted events and you rely on
DCB boundaries, upgrade every node before relying on them again. Conjoined tenancy is not affected.
:::

Every version a commit moves comes from one sequence per schema, `pc_dcb_tag_version_sequence`, so a value
never repeats, even on a row that was deleted and created again. The one other value a row holds is 0, which
a boundary's check writes when the row did not exist yet, so that it has a row to lock. 0 is also what a
missing row reads as, and both mean that nothing carrying the tag has been appended since. That is what lets a tombstone delete rows. The sequence
is created by the ordinary schema migration, as long as a tag type is registered, and starts above anything
a row could have counted up to. Rows written by earlier versions keep their values until the next commit
moves them. Under `AutoCreate.None`, apply the migration before deploying: with a tag type registered, a
tagged append, an archive or a tombstone can't run without the sequence. A login with `db_datawriter` can
draw from it. One with grants on individual tables needs `UPDATE` on the sequence too.

### Conflict Scope: Event Types Count

A query condition can name event types as well as a tag value, as `Or<AssignmentSubmitted, StudentId>(id)`
and `AndEventsOfType<...>()` do. By default an event of a type the condition does **not** name is not a
conflict, even when it carries the condition's tag value. The boundary never read it, and the DCB
specification's append condition is defined by what the query matches. To do that, Polecat keeps a second
version per (tag value, event type), a row in the same table keyed `{tag suffix}:{event type name}`, and a
condition naming event types is checked against those rows.

`opts.Events.DcbConflictScope` controls this:

| `DcbConflictScope` | Checks | Maintains per-event-type versions |
| :--- | :--- | :--- |
| `TagValueAndEventType` (default) | per event type where the condition names types, per tag value where it doesn't | yes |
| `TagValueRecordingEventTypes` | per tag value | yes |
| `TagValue` | per tag value, whatever the event type (what Polecat 5 did) | no |

```cs
var store = DocumentStore.For(opts =>
{
    opts.ConnectionString = connectionString;
    opts.Events.RegisterTagType<StudentId>("student");

    // What Polecat 5 did: any event carrying the tag value conflicts, whatever its type
    opts.Events.DcbConflictScope = DcbConflictScope.TagValue;
});
```

The per-event-type versions cost one more row write per (tag value, event type) pair a save appends. The
version table holds roughly one more row per (tag value, event type) pair ever appended. See
[`src/DcbLoadTest/RESULTS-6.0.md`](https://github.com/JasperFx/polecat/blob/main/src/DcbLoadTest/RESULTS-6.0.md)
for measurements.

::: warning Rolling out the event-type scope
A node checking per-event-type versions can't see appends from a node that doesn't maintain them: a Polecat
5 node, or one configured with `TagValue`. While both run, a conflict can be missed. Either stop every node
that appends tagged events before starting Polecat 6, or roll out Polecat 6 with
`DcbConflictScope.TagValueRecordingEventTypes` first and switch to the default once no older node is left.
Events appended before the switch have no per-event-type version, which reads as 0. That is safe, and a
boundary over them runs one more existence check on its save until the next append of that type moves the
version.
:::

### What a Tombstone Erases

A tag can be personal data, and `pc_dcb_tag_version` holds the value as text. So `TombstoneStream` deletes
the row of every tag on the stream that no other stream carries, in the same transaction as
the events, and its tag rows go with the events. Once a tombstone commits, nothing in
`pc_event_tag_*` or `pc_dcb_tag_version` holds a value that only that stream carried.

- **A tag another stream carries keeps its row.** The row is shared by value, and the other stream still
  stores the tag, so deleting it would erase nothing. Its version moves instead. The last stream to go takes
  it. An archived stream counts as carrying its tags, because its events are still stored.
- **A tombstone never creates a row.** A tag with no row stays that way. A tag can have events and no row
  if they were written before this table existed, or tagged with `AssignTagWhere` before Polecat 6.
- **A boundary still can't save through it.** A boundary that captured a version finds the row moved or
  gone. A boundary that read events under a tag with no row has no row to lose against, so its save checks
  that the events it read are still there and throws `DcbConcurrencyException` if they aren't. That check
  costs one more statement, only on a save whose boundary read events and had a tag with no row.
- **A concurrent append can't be lost.** A tombstone takes the row before it asks whether another stream
  carries the tag, and a save takes the row before it inserts an event. So the two queue, and the tombstone
  sees the appended event or the append creates a new row with a new version.
- **Tenants are separate under conjoined tenancy.** The row is per tenant, and only the tombstoned stream's
  tenant is considered. When the events are not conjoined the rows are `*DEFAULT*`'s, a stream of any tenant id
  keeps a tag, and the tombstone also erases the rows an earlier release left under the tenant ids that appended.
- **Per-event-type rows go the same way.** A `{suffix}:{event type}` row is deleted once no other stream
  (in the tenant, under conjoined tenancy) carries the tag value on an event of that type, whatever `DcbConflictScope` is configured.

What this doesn't do:

- **Archiving isn't erasure.** `ArchiveStream` and `UnArchiveStream` keep the events, so they move rows and
  create missing ones.
- **Compaction doesn't erase either.** It removes events without touching rows, so a tag that only compacted
  events carried keeps its row, and tombstoning the stream afterwards can't find it. Delete such a row
  yourself. `CleanAllEventDataAsync` and `DeleteAllTenantDataAsync` take the rows too.
- **It doesn't look outside the tag tables.** A value you copied into a projected document or a backup is
  yours to remove, and the transaction log keeps what it keeps until it is truncated. For a stream you have
  to keep, use `ApplyEventDataMasking`, which doesn't touch tags.
- **It doesn't cover a rolling upgrade from 5.47.0 while it runs.** An older node still counts up from the
  current value, doesn't delete rows, and can create a row at 1. Finish the rollout before relying on this.
  A row an older node's tombstone leaves behind stays until you delete it.

::: warning
Through 5.20.0 this check was an `EXISTS` query over the tag tables. That is a non-locking predicate read:
concurrent savers each ran it before any of them had committed, so none could see the others, and their
event inserts did not collide either because a boundary routinely spans distinct streams. Every racer
committed. If you rely on DCB boundaries under concurrent load, upgrade — and note that the new table is
created by the ordinary schema migration, with no data migration needed.
:::

### Tag Routing {#tag-routing}

An event appended through `IEventBoundary.AppendOne()` or `AppendMany()` belongs to exactly one stream, although all of
its tags are written. Polecat picks that stream from the event's tags, in the order they were added:

- **A [stream-identity tag](#stream-identity-tags) routes first** <Badge type="tip" text="6.2" />. When the event
  carries a tag whose type was registered with `AsStreamIdentity()`, its value names the stream, wherever the tag sits
  among the event's tags. The rest of this list applies to events without one.
- **The first tag whose tag type was registered with `ForAggregate<T>()` names the stream.** The tag's value is the
  stream identity, and the event is appended to that stream, which is created if it doesn't exist yet with `T` as its
  aggregate type. Every event carrying the same value of that tag ends up in the same stream. In the
  [Fetch for Writing](#fetch-for-writing-consistency-boundary) sample, `StudentId` is registered with `ForAggregate`,
  so the assignment lands on the student's stream.
- **A tag value has to fit the store's stream identity.** With `StreamIdentity.AsString`, any value can name a stream.
  With the default Guid identity, only a `Guid` value can, so a `ForAggregate` tag type that wraps a `string`, `int` or
  `long` is passed over.
- **When no tag names a stream, the event starts a new stream of its own**, with a new id, every time it is appended.

Without `ForAggregate`, the tag reads behave exactly the same: `QueryByTagsAsync`, `AggregateByTagsAsync` and
`FetchForWritingByTags` find the events by their tags, and the consistency check covers them. What changes is the
stream view. Nothing gathers those events into one stream, so `FetchStreamAsync`, `AggregateStreamAsync` and
single-stream projections see one event per stream. Register `ForAggregate<T>()` when you want the boundary's appends
to build up a stream per tag value, such as a stream per student, and leave it off when the events only need to be
found by their tags.

A tag type that Polecat [discovers from a projection's identity](#tag-type-discovery) gets `ForAggregate()` pointing at
the projected document type, so it names streams too.

The tag of a [`SingleTagProjection`](#single-tag-projection) is not a stream identity: it is registered without
`ForAggregate()`, because a room number or other value spread over many streams does not name one stream.

### A Tag Type That Is a Stream Identity <Badge type="tip" text="6.2" /> {#stream-identity-tags}

When a tag's value **is** the identity of a stream, say so when you register it, and every event a boundary appends with
that tag goes to the stream its value keys:

<!-- snippet: sample_polecat_stream_identity_tag_types -->
<a id='snippet-sample_polecat_stream_identity_tag_types'></a>
```cs
// A folio's tag: its value IS the identity of the folio's stream
public record FolioId(Guid Value);

// A guest's tag, a second stream identity, for the ambiguity rule
public record GuestId(Guid Value);

// A room's tag: an int can't key a stream, so it stays a plain tag
public record RoomNumber(int Value);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/stream_identity_tags.cs#L12-L23' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_stream_identity_tag_types' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

<!-- snippet: sample_polecat_registering_a_stream_identity_tag -->
<a id='snippet-sample_polecat_registering_a_stream_identity_tag'></a>
```cs
// Events a DCB boundary appends with a FolioId tag go to the folio's stream
opts.Events.RegisterTagType<FolioId>("folio").AsStreamIdentity();
opts.Events.RegisterTagType<GuestId>("guest").AsStreamIdentity();

// A plain tag, as before
opts.Events.RegisterTagType<RoomNumber>("room");

// So Folio can be an ordinary snapshot of that stream
opts.Projections.Snapshot<Folio>(SnapshotLifecycle.Inline);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/stream_identity_tags.cs#L72-L84' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_registering_a_stream_identity_tag' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The decision is still a DCB decision over the folio's tag, and the events land in the folio's stream, where an ordinary
`Snapshot<Folio>()` sees them:

<!-- snippet: sample_polecat_appending_through_a_stream_identity_tag -->
<a id='snippet-sample_polecat_appending_through_a_stream_identity_tag'></a>
```cs
await using var session = theStore.LightweightSession();

var boundary = await session.Events.FetchForWritingByTags<FolioBalance>(new EventTagQuery().Or<FolioId>(folio), Ct);

// Tagged with the folio and with a plain room tag: the folio's tag picks the stream
boundary.AppendOne(session.Events.BuildEvent(new FolioCharged(25m)).WithTag(folio, new RoomNumber(101)));
boundary.AppendOne(session.Events.BuildEvent(new FolioSettled(125m)).WithTag(folio));

await session.SaveChangesAsync(Ct);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Events/stream_identity_tags.cs#L106-L118' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_appending_through_a_stream_identity_tag' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The rules come from JasperFx's shared `EventBoundary<T>`, which is what Polecat's boundary is (the same rules as Marten
10.2):

- Only a tag whose value can key a stream can be a stream identity: one wrapping a `Guid`, or a `string` on a store with
  `StreamIdentity.AsString`. Keep a tag wrapping an `int` plain and project it with a
  [`SingleTagProjection`](#single-tag-projection). A string stream-identity tag on a `Guid` store is refused when the
  `DocumentStore` is built.
- An event with several distinct stream-identity values is refused with `AmbiguousTagStreamException`, unless exactly one
  of their tag types is marked `AsStreamIdentity(primary: true)`. The same value tagged twice is fine.
- A stream-identity tag routes before any `ForAggregate()` tag. Events without one route exactly as before.
- The append to the tag's stream carries no expected version, and creates the stream if it doesn't exist. What guards the
  decision is the boundary's own check at `SaveChangesAsync()`: a second decision over the same tag fails with
  `DcbConcurrencyException`. The stream's version goes up by one per event, so a writer holding the stream through
  `FetchForWriting()` still fails its own version check.
