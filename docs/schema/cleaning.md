# Tearing Down Document Storage

Polecat provides methods for cleaning up data, primarily useful during testing and development.

## Cleaning All Documents

Delete all data from all document tables:

```cs
await store.Advanced.CleanAllDocumentsAsync();
```

This executes `DELETE FROM` on every `pc_doc_*` table. <Badge type="tip" text="6.4" /> When documents reference each
other through foreign keys (`Schema.For<T>().ForeignKey<TReferenced>(...)`), a table is emptied before the tables it references, so
the clean is not refused by its own constraints.

## Cleaning a Specific Type

Delete all documents of a specific type:

```cs
await store.Advanced.CleanAsync<User>();
```

## Cleaning All Event Data

Delete all events, streams, and progression data:

```cs
await store.Advanced.CleanAllEventDataAsync();
```

This cleans:

- `pc_events` -- All event records
- `pc_streams` -- All stream metadata
- `pc_event_progression` -- All daemon progression
- `pc_natural_key_*` -- All natural key lookups
- `pc_event_tag_*` and `pc_dcb_tag_version` -- All DCB tag rows and boundary versions

It leaves `pc_dcb_tag_version_sequence` where it is, so a boundary captured before the clean can't match
a row created after it.

It leaves documents in place, including the snapshots of aggregates projected with
`ProjectionLifecycle.Async`. Fetching one of those aggregates afterwards throws `SnapshotWithoutStreamException`,
so delete its documents too, for example with `CleanAsync<T>()`.

It deliberately leaves `pc_event_projection_floors` alone. A projection's start floor is
configuration about where its history begins, so it outlives a data reset, just as it outlives a
rebuild.

## Usage in Tests

Cleaning is most commonly used in integration test setup:

```cs
public class MyTests : IAsyncLifetime
{
    private IDocumentStore _store = null!;

    public async Task InitializeAsync()
    {
        _store = DocumentStore.For(opts => { ... });

        // Clean slate for each test
        await _store.Advanced.CleanAllDocumentsAsync();
        await _store.Advanced.CleanAllEventDataAsync();
    }

    public async Task DisposeAsync()
    {
        await _store.DisposeAsync();
    }
}
```

::: warning
These methods permanently delete data. They should only be used in development and testing environments, never in production.
:::
