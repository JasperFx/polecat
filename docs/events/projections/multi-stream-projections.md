# Multi Stream Projections

Multi stream projections aggregate events from multiple streams into a single document.

## Defining a Multi Stream Projection

```cs
public class CustomerDashboard
{
    public Guid Id { get; set; }
    public int TotalOrders { get; set; }
    public decimal TotalSpent { get; set; }
    public DateTimeOffset? LastOrderDate { get; set; }
}

public class CustomerDashboardProjection : MultiStreamProjection<CustomerDashboard, Guid>
{
    public CustomerDashboardProjection()
    {
        // Route events to the correct aggregate by extracting the customer ID
        Identity<OrderCreated>(e => e.CustomerId);
        Identity<OrderShipped>(e => e.CustomerId);
        Identity<OrderCancelled>(e => e.CustomerId);
    }

    public static CustomerDashboard Create(OrderCreated e) =>
        new()
        {
            TotalOrders = 1,
            TotalSpent = e.Amount,
            LastOrderDate = DateTimeOffset.UtcNow
        };

    public void Apply(OrderCreated e, CustomerDashboard current)
    {
        current.TotalOrders++;
        current.TotalSpent += e.Amount;
        current.LastOrderDate = DateTimeOffset.UtcNow;
    }

    public void Apply(OrderCancelled e, CustomerDashboard current)
    {
        current.TotalOrders--;
        current.TotalSpent -= e.RefundAmount;
    }
}
```

## Registration

```cs
opts.Projections.Add<CustomerDashboardProjection>(ProjectionLifecycle.Async);
```

Multi stream projections can run inline or async, but async is typically recommended since they process events across streams.

## Event Routing

The `Identity<TEvent>()` method tells Polecat which aggregate document an event belongs to:

```cs
// Route by a property on the event
Identity<OrderCreated>(e => e.CustomerId);

// For string IDs
Identity<OrderCreated>(e => e.CustomerKey);
```

If your events carry [DCB tags](/events/dcb), group them by a tag type with `IdentityFromTag<TTag>()` instead. Polecat can
find one document's events through the tag table, so the async daemon can park, replay and rebuild one document at a
time. See [A Projected Document per Tag Value](/events/dcb#projecting-by-tag). When the tag is the projection's only
grouping, [`SingleTagProjection`](/events/projections/single-tag-projections) <Badge type="tip" text="6.2" /> declares
`IdentityFromTag<TTag>()` for you, and an `[AggregateByTag]` document does without a projection class at all.

## A Single Global Document {#a-single-global-document}

A sales report, a dashboard total, or any other read model that exists exactly once is a `MultiStreamProjection` whose
identity rules all return the same well-known id. No special projection type is needed, and a dedicated one wouldn't be
any faster.

Two events contribute to the report:

<!-- snippet: sample_polecat_global_document_events -->
<a id='snippet-sample_polecat_global_document_events'></a>
```cs
public record FolioSettled(Guid BookingId, decimal TotalCharges);

public record FolioRefunded(Guid BookingId, decimal Amount);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/global_document_projection_tests.cs#L12-L18' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_global_document_events' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The document carries its own well-known id, and every `Identity()` rule returns it. The `Apply()` methods are written
as usual:

<!-- snippet: sample_polecat_global_document_projection -->
<a id='snippet-sample_polecat_global_document_projection'></a>
```cs
public class SalesReport
{
    // The one well-known identity. Every contributing event maps to it
    public const string TheReport = "sales";

    public string Id { get; set; } = TheReport;
    public decimal TotalRevenue { get; set; }
    public int TransactionCount { get; set; }
    public decimal AverageBookingValue { get; set; }
}

public partial class SalesReportProjection : MultiStreamProjection<SalesReport, string>
{
    public SalesReportProjection()
    {
        // One Identity() rule per contributing event type, all naming the same document.
        // A common interface or base type on the events would need just one rule
        Identity<FolioSettled>(_ => SalesReport.TheReport);
        Identity<FolioRefunded>(_ => SalesReport.TheReport);
    }

    public void Apply(FolioSettled e, SalesReport report)
    {
        report.TotalRevenue += e.TotalCharges;
        report.TransactionCount++;
        report.AverageBookingValue = Math.Round(report.TotalRevenue / report.TransactionCount, 2);
    }

    public void Apply(FolioRefunded e, SalesReport report)
    {
        report.TotalRevenue -= e.Amount;
        report.AverageBookingValue = Math.Round(report.TotalRevenue / report.TransactionCount, 2);
    }
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/global_document_projection_tests.cs#L20-L57' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_global_document_projection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Register it as `Async`:

<!-- snippet: sample_polecat_registering_global_document_projection -->
<a id='snippet-sample_polecat_registering_global_document_projection'></a>
```cs
// Async: the daemon is the only writer of the one row every contributing event updates
opts.Projections.Add<SalesReportProjection>(ProjectionLifecycle.Async);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/global_document_projection_tests.cs#L87-L92' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_registering_global_document_projection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Every contributing event updates the same row. An `Inline` registration would have each transaction that appends one of
those events read the row and write it back, so concurrent transactions would overwrite each other's totals. The async
daemon is the only writer of an `Async` projection's documents, and it folds a whole batch of events into the document in
one update.

Read it by its id:

<!-- snippet: sample_polecat_reading_global_document -->
<a id='snippet-sample_polecat_reading_global_document'></a>
```cs
var report = await session.LoadAsync<SalesReport>(SalesReport.TheReport, cancellation);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/global_document_projection_tests.cs#L70-L74' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_reading_global_document' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

From an HTTP endpoint, `StreamOne<T>` from [Polecat.AspNetCore](/documents/aspnetcore) writes the stored JSON to the
response without deserializing it. Wolverine HTTP endpoints can return it too, and Wolverine's `[Entity]` attribute loads
the document as an argument when the request carries its id, for example from a `/reports/{id}` route.

<!-- snippet: sample_polecat_streaming_global_document -->
<a id='snippet-sample_polecat_streaming_global_document'></a>
```cs
// The report's stored JSON goes straight to the response, with a 404 if it doesn't exist yet
app.MapGet("/sales-report", (IQuerySession session) =>
    new StreamOne<SalesReport>(session.Query<SalesReport>().Where(x => x.Id == SalesReport.TheReport)));
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.AspNetCore.Testing/global_document_streaming_sample.cs#L8-L14' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_streaming_global_document' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

### Under Conjoined Tenancy

With conjoined tenancy on the events, the projected documents are conjoined too, and each tenant gets its own copy of
the global document. Every tenant has a `"sales"` report, made from that tenant's events and read through a session
opened for that tenant:

<!-- snippet: sample_polecat_global_document_under_conjoined_tenancy -->
<a id='snippet-sample_polecat_global_document_under_conjoined_tenancy'></a>
```cs
// The projected documents follow the events: each tenant gets its own "sales" report
opts.Events.TenancyStyle = TenancyStyle.Conjoined;
opts.Projections.Add<SalesReportProjection>(ProjectionLifecycle.Async);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/global_document_projection_tests.cs#L149-L155' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_global_document_under_conjoined_tenancy' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Time-Based Segmentation

Multi-stream projections can segment a single event stream by time period. This is useful for monthly reports, daily summaries, billing periods, or any scenario where you need per-period aggregations of a single stream's events.

The key technique is using a composite identity that combines the stream ID with a time bucket (e.g., `"{streamId}:{yyyy-MM}"`), derived from the event's timestamp metadata via `IEvent<T>`.

**Events:**

<!-- snippet: sample_polecat_monthly_account_activity_events -->
<a id='snippet-sample_polecat_monthly_account_activity_events'></a>
```cs
public record AccountOpened(string AccountName);
public record AccountDebited(decimal Amount, string Description);
public record AccountCredited(decimal Amount, string Description);
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/time_based_multi_stream_projection_tests.cs#L9-L15' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_monthly_account_activity_events' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

**Read model document:**

<!-- snippet: sample_polecat_monthly_account_activity_document -->
<a id='snippet-sample_polecat_monthly_account_activity_document'></a>
```cs
public partial class MonthlyAccountActivity
{
    public string Id { get; set; } = "";
    public Guid AccountId { get; set; }
    public string Month { get; set; } = "";
    public int TransactionCount { get; set; }
    public decimal TotalDebits { get; set; }
    public decimal TotalCredits { get; set; }
    public decimal NetChange => TotalCredits - TotalDebits;
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/time_based_multi_stream_projection_tests.cs#L17-L30' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_monthly_account_activity_document' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

**Projection with time-based routing:**

<!-- snippet: sample_polecat_monthly_account_activity_projection -->
<a id='snippet-sample_polecat_monthly_account_activity_projection'></a>
```cs
public partial class MonthlyAccountActivityProjection : MultiStreamProjection<MonthlyAccountActivity, string>
{
    public MonthlyAccountActivityProjection()
    {
        // Route each event to a document keyed by "{streamId}:{yyyy-MM}"
        // This segments a single account stream into monthly summaries
        Identity<IEvent<AccountDebited>>(e =>
            $"{e.StreamId}:{e.Timestamp:yyyy-MM}");
        Identity<IEvent<AccountCredited>>(e =>
            $"{e.StreamId}:{e.Timestamp:yyyy-MM}");
    }

    public MonthlyAccountActivity Create(IEvent<AccountDebited> e) => new()
    {
        AccountId = e.StreamId,
        Month = e.Timestamp.ToString("yyyy-MM"),
        TransactionCount = 1,
        TotalDebits = e.Data.Amount
    };

    public MonthlyAccountActivity Create(IEvent<AccountCredited> e) => new()
    {
        AccountId = e.StreamId,
        Month = e.Timestamp.ToString("yyyy-MM"),
        TransactionCount = 1,
        TotalCredits = e.Data.Amount
    };

    public void Apply(IEvent<AccountDebited> e, MonthlyAccountActivity view)
    {
        view.TransactionCount++;
        view.TotalDebits += e.Data.Amount;
    }

    public void Apply(IEvent<AccountCredited> e, MonthlyAccountActivity view)
    {
        view.TransactionCount++;
        view.TotalCredits += e.Data.Amount;
    }
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.EventSourcingTests/Projections/time_based_multi_stream_projection_tests.cs#L32-L75' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_monthly_account_activity_projection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Register the projection as inline (for immediate consistency) or async (for eventual consistency):

```cs
// Inline — projected immediately during SaveChangesAsync
opts.Projections.Add<MonthlyAccountActivityProjection>(ProjectionLifecycle.Inline);

// Async — projected by the async daemon in the background
opts.Projections.Add<MonthlyAccountActivityProjection>(ProjectionLifecycle.Async);
```

Each account stream's events are routed to monthly documents automatically. Querying is straightforward:

```cs
// Get all monthly summaries for an account
var monthlies = await session.Query<MonthlyAccountActivity>()
    .Where(x => x.AccountId == accountId)
    .OrderBy(x => x.Month)
    .ToListAsync();

// Get a specific month
var jan = await session.LoadAsync<MonthlyAccountActivity>($"{accountId}:2026-01");
```

::: tip
When using async projections, make sure to start the async daemon — see [Asynchronous Projections](/events/projections/async-daemon) for details.
:::

## ID Types

Multi stream projections support any ID type for the aggregate:

```cs
// Guid IDs
public class MyProjection : MultiStreamProjection<MyDoc, Guid> { }

// String IDs
public class MyProjection : MultiStreamProjection<MyDoc, string> { }

// Int IDs
public class MyProjection : MultiStreamProjection<MyDoc, int> { }
```
