# Deleting Documents

Polecat supports both hard deletes (permanent removal) and soft deletes (logical deletion).

## Hard Deletes

By default, `Delete()` performs a permanent deletion:

```cs
// Delete by ID
session.Delete<User>(userId);

// Delete by document instance
session.Delete(user);

// Delete by predicate
session.DeleteWhere<User>(x => x.Internal == true);

await session.SaveChangesAsync();
```

### Deleting by Predicate in a Hierarchy <Badge type="tip" text="6.4" /> {#deleting-by-predicate-in-a-hierarchy}

A sub-class shares its root type's table, and `DeleteWhere<TSubClass>()` deletes only that sub-class's rows, as
`Query<TSubClass>()` reads only them. `DeleteWhere<TRoot>()` still reaches every row of the hierarchy. Before 6.4,
`DeleteWhere<TSubClass>()` deleted every row of the hierarchy that matched the predicate, whatever its sub-class.

## Soft Deletes

Soft deletes mark documents as deleted without removing them from the database. Enable soft deletes in one of three ways:

### Via Attribute

```cs
[SoftDeleted]
public class Order
{
    public Guid Id { get; set; }
    public string Description { get; set; } = "";
}
```

### Via Interface

```cs
public class Order : ISoftDeleted
{
    public Guid Id { get; set; }
    public bool Deleted { get; set; }
    public DateTimeOffset? DeletedAt { get; set; }
}
```

### Via Policy

```cs
// For a specific type
opts.Policies.ForDocument<Order>(mapping =>
{
    mapping.DeleteStyle = DeleteStyle.SoftDelete;
});

// For all document types
opts.Policies.AllDocumentsSoftDeleted();
```

### How Soft Deletes Work

When soft deletes are enabled:

- `Delete()` sets `is_deleted = 1` and `deleted_at = SYSDATETIMEOFFSET()` in the database
- If the document implements `ISoftDeleted`, the in-memory properties are also updated, unless the document is
  already marked as deleted <Badge type="tip" text="6.3" />, in which case `DeletedAt` keeps its first value, just
  like the database row
- Deleting a document that is already soft deleted is a no-op: `deleted_at` keeps the time of the first deletion
- All queries automatically filter out soft-deleted documents
- `HardDelete()` still performs a permanent removal

### Querying Soft-Deleted Documents

LINQ extensions allow querying deleted documents:

```cs
// Include deleted documents in results
var all = await session.Query<Order>()
    .Where(x => x.MaybeDeleted())
    .ToListAsync();

// Only return deleted documents
var deleted = await session.Query<Order>()
    .Where(x => x.IsDeleted())
    .ToListAsync();

// Deleted since a specific time
var recentlyDeleted = await session.Query<Order>()
    .Where(x => x.DeletedSince(cutoff))
    .ToListAsync();

// Deleted before a specific time
var oldDeleted = await session.Query<Order>()
    .Where(x => x.DeletedBefore(cutoff))
    .ToListAsync();
```

::: warning Only against a soft-deleted type
All four operators are refused with a `BadLinqExpressionException` when the document type is not
configured for soft deletes, because there is no `is_deleted` column for them to filter on. They
used to be silently ignored instead, so `IsDeleted()` on a hard-delete type returned *every* row
rather than none. If you remove a type from soft-delete configuration, its existing
`IsDeleted()` / `MaybeDeleted()` queries will now throw — which is the point, but it is a behavior
change. Marten and Fisher refuse the same calls.
:::

### Undoing Soft Deletes

Restore soft-deleted documents:

```cs
session.UndoDeleteWhere<Order>(x => x.Description == "Restore me");
await session.SaveChangesAsync();
```

`UndoDeleteWhere` also throws an `InvalidOperationException` for a type that is not soft-deleted — a
delete removed the row outright, so there is nothing to undo.

## Hard Delete (Force)

Even when soft deletes are enabled, you can force a permanent deletion:

```cs
session.HardDelete<Order>(orderId);
await session.SaveChangesAsync();
```
