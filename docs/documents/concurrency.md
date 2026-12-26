# Optimistic Concurrency

Polecat supports two forms of optimistic concurrency control to prevent lost updates.

## Guid-Based Versioning (IVersioned)

Each save generates a new Guid version. Concurrent modifications are detected when the expected version doesn't match:

```cs
public class Order : IVersioned
{
    public Guid Id { get; set; }
    public Guid Version { get; set; }
    public string Description { get; set; } = "";
}
```

Usage:

```cs
// Load and modify
var order = await session.LoadAsync<Order>(orderId);
// order.Version is automatically populated

order.Description = "Updated";
session.Store(order);
await session.SaveChangesAsync();
// order.Version is now a new Guid

// If another session modified the order between load and save,
// SaveChangesAsync throws ConcurrencyException
```

### UpdateExpectedVersion

Explicitly set the expected version for concurrency checks:

```cs
session.UpdateExpectedVersion(order, expectedGuidVersion);
```

## Numeric Revisions (IRevisioned)

An integer revision counter that increments on each save:

```cs
public class Order : IRevisioned
{
    public Guid Id { get; set; }
    public int Version { get; set; }
    public string Description { get; set; } = "";
}
```

A supplied revision is the **target version** — the revision the document is being asked to *become* —
and it is accepted only when it is **strictly greater** than the revision currently stored. A revision
of `0` means "auto": increment whatever is stored, whatever that is.

```cs
var order = await session.LoadAsync<Order>(orderId);
// order.Version == 1 (after first save)

order.Description = "Updated";
session.UpdateRevision(order, order.Version + 1);   // target revision 2
await session.SaveChangesAsync();
// order.Version == 2
```

::: warning
`Store(order)` passes the document's own `Version` as the target revision, so re-storing a document
still carrying the revision it was loaded at raises a `ConcurrencyException` — the loaded value is
equal to what is stored, and equal is not greater. Either name the next revision with
`UpdateRevision(order, order.Version + 1)`, or set `order.Version = 0` to take the auto path.
:::

An explicit revision may also **jump**, which is what lets a caller adopt a revision decided somewhere
else — an upstream version, a stream version, an imported record:

```cs
session.UpdateRevision(order, 10);   // from 3 straight to 10
await session.SaveChangesAsync();
// order.Version == 10 — exactly the revision named, not 11
```

### Explicit revisions on insert

A brand-new document carrying a non-zero `Version` is stored at **exactly** that revision rather than
normalised to 1, and the strictly-greater guard then applies from there:

```cs
session.Insert(new Order { Id = id, Version = 7, Description = "Imported" });
await session.SaveChangesAsync();
// the row lands at revision 7; the next auto store lands at 8
```

Leave `Version` at its default `0` to start a document at revision 1.

## Long Numeric Revisions (ILongVersioned)

`ILongVersioned` is the 64-bit counterpart of `IRevisioned` — identical behavior, but the revision is
a `long` instead of an `int`:

```cs
public class CustomerOrderHistory : ILongVersioned
{
    public Guid Id { get; set; }
    public long Version { get; set; }
    public string Description { get; set; } = "";
}
```

Usage mirrors `IRevisioned`, with a `long` overload of `UpdateRevision` for explicit checks:

```cs
var view = await session.LoadAsync<CustomerOrderHistory>(id);
view.Description = "Updated";
session.UpdateRevision(view, 4_000_000_000L);   // the TARGET revision, above whatever is stored
await session.SaveChangesAsync();
```

::: tip
Prefer `ILongVersioned` over `IRevisioned` for `MultiStreamProjection`-derived views whose `Version`
tracks the **global event sequence number**. That sequence is monotonic across every stream the view
folds in and can climb past `Int32.MaxValue` (~2.1 billion) on a busy store, where an `int` revision
would overflow. A plain single-stream aggregate, whose `Version` is just that stream's event count,
is fine with `IRevisioned`.
:::

Both interfaces persist into the same `version` column, which is always `bigint` (Decision D2) so the
two are storage-compatible: `IRevisioned` values fit and are downcast on read, while `ILongVersioned`
carries the full 64-bit value. Existing tables with an `int` version column are widened to `bigint`
in place on the next schema migration — a non-destructive `ALTER COLUMN`, never a drop/recreate.

## Configuration

### Auto-Detection

Polecat automatically detects concurrency mode from interfaces:

- Implements `IVersioned` → Guid-based versioning
- Implements `IRevisioned` → Numeric revisions (int)
- Implements `ILongVersioned` → Numeric revisions (long)

### Naming the version member yourself

A document that cannot (or would rather not) implement one of the marker interfaces can name the
member the version lives on, through the metadata mapping. The member's own type chooses the mode,
exactly as the interface does:

```cs
opts.Schema.For<Order>().Metadata(m => m.Version.MapTo(x => x.Etag));        // Guid  -> Guid versioning
opts.Schema.For<Invoice>().Metadata(m => m.Version.MapTo(x => x.Revision));  // int   -> numeric revisions
opts.Schema.For<Ledger>().Metadata(m => m.Version.MapTo(x => x.Sequence));   // long  -> long numeric revisions
```

The `[VersionMetadata]` attribute is the same declaration on the document itself:

```cs
public class Order
{
    public Guid Id { get; set; }

    [VersionMetadata] public Guid Etag { get; set; }
}
```

A mapped member behaves exactly as the interface member does in every respect — it is stamped on
write, populated on load, carries the expected version into the guard, and obeys the same
"`Guid.Empty` / `0` means never stored" rule. `UpdateExpectedVersion` and `UpdateRevision` assign to
it too.

::: warning
A mapped version member must be a `Guid`, an `int` or a `long`. Anything else is refused when the
store is built, rather than silently ignored.
:::

::: warning
Guid versioning and numeric revisions are mutually exclusive — one per document type. A marker
interface wins over a mapped member, so mapping the version on a type that already implements one
only relocates where the value is read from and written to.
:::

## Checking a Version Without Writing <Badge type="tip" text="6.4" /> {#checking-a-version-without-writing}

A command can read one document to decide whether it may change another. `AssertExpectedVersion` and
`AssertExpectedRevision` register the version you read as a check that runs when the session saves, without writing the
document you read:

<!-- snippet: sample_polecat_assert_expected_version -->
<a id='snippet-sample_polecat_assert_expected_version'></a>
```cs
await using (var session = theStore.LightweightSession())
{
    // Fails the whole save with a ConcurrencyException if the document has moved on since
    // it was read at this version, and writes nothing to it either way
    session.AssertExpectedVersion<VersionedDoc>(doc.Id, version);

    await session.SaveChangesAsync(Token);
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/Versioning/assert_expected_version.cs#L97-L106' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_assert_expected_version' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

- `AssertExpectedVersion<T>(id, Guid version)` and `AssertExpectedVersion(entity, Guid version)` check a document with
  Guid-based versioning. `AssertExpectedRevision<T>(id, long revision)` and `AssertExpectedRevision(entity, long revision)`
  check one with numeric revisions. The id overloads take a `Guid`, `string`, `int`, `long` or strong-typed id.
- `SaveChangesAsync` runs a `SELECT` against the stored version. A document that has moved on, is missing or is
  soft-deleted throws `ConcurrencyException`, and the whole unit of work rolls back, the session's other writes included.
- A check that passes leaves the document's version and last-modified time as they were.
- Under conjoined tenancy the check reads the session's tenant, or the scope's under `ForTenant(...)`.
- A session whose only pending work is a check still runs it.
- Calling `AssertExpectedVersion` for a type that does not use Guid-based versioning, or `AssertExpectedRevision` for one
  that does not use numeric revisions, throws `InvalidOperationException` straight away.

## Deleting Only at an Expected Version <Badge type="tip" text="6.6" /> {#deleting-only-at-an-expected-version}

`Delete()` and `HardDelete()` remove a document whatever version it is at. When a delete has to be guarded by the version
you read, use `DeleteExpectedVersion` or `DeleteExpectedRevision` instead:

<!-- snippet: sample_polecat_delete_expected_version -->
<a id='snippet-sample_polecat_delete_expected_version'></a>
```cs
await using (var session = theStore.LightweightSession())
{
    // Deletes the document only if it is still at the version that was read. Otherwise the
    // whole save fails with a ConcurrencyException and nothing is deleted
    session.DeleteExpectedVersion<VersionedDoc>(doc.Id, version);

    await session.SaveChangesAsync(Token);
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/Versioning/delete_expected_version.cs#L117-L124' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_delete_expected_version' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

- `DeleteExpectedVersion<T>(id, Guid version)` and `DeleteExpectedVersion(entity, Guid version)` delete a document with
  Guid-based versioning. `DeleteExpectedRevision<T>(id, long revision)` and `DeleteExpectedRevision(entity, long revision)`
  delete one with numeric revisions. The id overloads take an `object`, `Guid`, `string`, `int` or `long` id; an `int`
  is accepted for a `long`-keyed document.
- The delete matches only a row that exists, is at exactly the expected version or revision (a revision is matched on
  equality, not "at least"), belongs to the session's tenant under conjoined tenancy, and is not already soft-deleted.
  Anything else deletes nothing: `SaveChangesAsync` throws `ConcurrencyException` and the whole unit of work rolls back.
  A missing document and one that was already deleted fail the same way as a stale version.
- A type that soft-deletes is soft-deleted, as its ordinary `Delete()` is. The version and revision are left alone.
- Under conjoined tenancy the delete runs under the session's tenant, or the scope's under `ForTenant(...)`.
- The delete is reported in `PendingChanges.Deleted` and in the change set listeners see, and an identity-map session
  forgets the document.
- Calling `DeleteExpectedVersion` for a type that does not use Guid-based versioning, or `DeleteExpectedRevision` for one
  that does not use numeric revisions, throws `InvalidOperationException` straight away.

The statement is Weasel's shared version-checked delete, the same one Marten uses for its `DeleteExpectedVersion`.

## ConcurrencyException

When a concurrent modification is detected, Polecat throws `ConcurrencyException` (from JasperFx):

```cs
try
{
    await session.SaveChangesAsync();
}
catch (ConcurrencyException ex)
{
    // Handle the conflict -- reload, merge, or notify the user
}
```

## How It Works

- **First save** (version is zero/empty): No concurrency check -- the document is inserted
- **Subsequent saves**: The MERGE/UPDATE statement includes a version check in its WHERE clause
- **Version sync**: After a successful save, the new version is read back from the database via OUTPUT clause and synced to the in-memory document
- **LINQ queries**: Version columns are included in SELECT, and version properties are synced on deserialization
