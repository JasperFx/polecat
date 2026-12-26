# Storing Documents

Polecat provides several methods for persisting documents to SQL Server.

## Store (Upsert)

The `Store()` method performs an upsert -- inserting new documents or updating existing ones:

```cs
await using var session = store.LightweightSession();

var user = new User { FirstName = "Alice", LastName = "Smith" };
session.Store(user);
// user.Id is now assigned (for Guid IDs)

await session.SaveChangesAsync();
```

Store multiple documents at once:

```cs
session.Store(user1, user2, user3);
```

## Insert

`Insert()` will throw if a document with the same ID already exists:

```cs
session.Insert(new User { FirstName = "Bob" });
await session.SaveChangesAsync();
```

## Update

`Update()` will throw if the document does not already exist:

```cs
var user = await session.LoadAsync<User>(id);
user.LastName = "Updated";
session.Update(user);
await session.SaveChangesAsync();
```

## SaveChangesAsync

All pending operations are flushed to the database in a single transaction:

```cs
session.Store(user1);
session.Insert(order1);
session.Delete<Invoice>(invoiceId);

// All three operations execute in one transaction
await session.SaveChangesAsync();
```

::: tip
`SaveChangesAsync()` processes event stream operations first, then document operations. This ensures inline projections can create documents from events in the same transaction.
:::

### Documents with foreign keys <Badge type="tip" text="6.5" />

When the documents in one save have a foreign key between them, Polecat orders the writes so the key holds at every
statement, as Marten does: a referenced document is written before the documents that reference it, and deleted after
them, whatever order you queued them in ([#1255](https://github.com/JasperFx/polecat/issues/1255)). So this works:

```cs
session.Store(issue);  // issue.AuthorId references the author below
session.Store(author);
await session.SaveChangesAsync();
```

Documents of one type keep the order you queued them in, which is what a foreign key from a type to itself needs, and
a patch or `DeleteWhere()` is never moved past, nor is anything moved past it. A save that both writes and deletes one
document, or whose types' foreign keys form a cycle, is sent as queued. Before 6.5 every save was sent as queued.

A foreign key to a sub-class of a document hierarchy (`ForeignKey<SubClass>(...)`) references the hierarchy's table,
where that sub-class's documents are stored, because a sub-class has no table of its own. The constraint therefore
checks that the id belongs to some document of the hierarchy, not to that sub-class in particular. Earlier versions
keyed the constraint to a `pc_doc_{subclass}` table that nothing created, so the schema could not be applied
([marten#6448](https://github.com/JasperFx/marten/issues/6448)).

#### Declaring the same foreign key more than once

Declaring an identical foreign key twice, for example once in a shared convention and again in one module's
`Schema.For<T>()`, adds only one constraint. If the second declaration resolves to the same constraint name with
different settings, such as another `OnDelete`, another referenced document type, or another member under the same
`ConstraintName`, Polecat throws an `InvalidOperationException` when the document type is configured. The message
names the document, the constraint and both definitions. Declare the foreign key once with all of its settings, or
give a genuinely second foreign key its own `ConstraintName`.

::: warning Behaviour change in 6.5
Before 6.5 the second, differing declaration was dropped without a word and the first one won, so a configuration
like this started and quietly lacked the cascade or the reference it asked for. It now fails at startup instead
([#1288](https://github.com/JasperFx/polecat/issues/1288), the port of
[marten#6449](https://github.com/JasperFx/marten/issues/6449)).
:::

## ID Assignment

### Guid IDs

Automatically assigned on `Store()` or `Insert()` if the ID is `Guid.Empty`:

```cs
var user = new User(); // Id is Guid.Empty
session.Store(user);   // Id is now assigned
```

### Numeric IDs (int/long)

Automatically assigned via [HiLo sequences](/documents/identity#hilo-sequences):

```cs
var invoice = new Invoice(); // Id is 0
session.Store(invoice);      // Id is now assigned from HiLo
```

### String IDs

Must be assigned by the application before storing:

```cs
var doc = new MyDoc { Id = "custom-id-123" };
session.Store(doc);
```

### Strongly Typed IDs

Wrapper types are automatically handled:

```cs
public record struct OrderId(Guid Value);

var order = new Order(); // Id.Value is Guid.Empty
session.Store(order);    // Id.Value is now assigned
```
