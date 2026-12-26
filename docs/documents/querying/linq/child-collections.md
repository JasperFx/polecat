# Querying within Child Collections

A collection is stored as a JSON array inside the document. These are the questions Polecat can ask of
one in a predicate:

| Query | SQL |
|---|---|
| `x.Tags.Contains("admin")` | `OPENJSON` over the array |
| `x.Tags.Count`, `x.Scores.Length` | `SELECT COUNT(*) FROM OPENJSON(...)` |
| `x.Tags.IsEmpty()` | the same count, against `0` |
| `x.Tags == null`, `x.Tags != null` | whether the array is there at all |

These work the same way for any member stored as a JSON array, sets included: a `SortedSet<T>` or
`ImmutableSortedSet<T>` member is stored as an array in its sorted order, so an index into an
`ImmutableSortedSet<T>` (`x.Labels[0]`) reads that order. Before 6.6, `Contains()` on a `SortedSet<T>`,
`ImmutableSortedSet<T>`, `FrozenSet<T>` or `ImmutableHashSet<T>` member was refused as an untranslatable call.
<Badge type="tip" text="6.6" />

## Indexing

An index into an array or a list, or a key of a dictionary, is read as a JSON path anywhere a member can be,
including `Where()`, `OrderBy()` and `Select()`:

<!-- snippet: sample_polecat_linq_indexing -->
<a id='snippet-sample_polecat_linq_indexing'></a>
```cs
var byElement = await session.Query<Product>()
    .Where(x => x.Values[1] == 3)
    .ToListAsync();

var byNestedElement = await session.Query<Product>()
    .Where(x => x.Grid[1][0] > 6 && x.Children[0].Name == "first")
    .ToListAsync();

var orderedByElement = await session.Query<Product>()
    .OrderBy(x => x.Values.ElementAt(2))
    .ToListAsync();

var byKey = await session.Query<User>()
    .Where(x => x.Scores["math"] > 80)
    .ToListAsync();
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.LinqTests/Linq/linq_documentation_samples.cs#L514-L530' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_linq_indexing' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The index has to be known before the query runs: a constant, a captured local or a static. One past the end
reads as missing, so it matches no comparison and a scalar `Select` of it reads the type's default, where
LINQ-to-Objects would throw. A negative index is refused.

A member declared as `IReadOnlyDictionary<TKey, TValue>` is a dictionary like any other: its indexer and `Count`
read the JSON object's keys. `ContainsKey()`, `Keys`, `Values`, `Any()` over the entries and `Contains()` of a
`KeyValuePair` have no translation for any dictionary, and are refused with a `BadLinqExpressionException`
<Badge type="tip" text="6.6" />. Before 6.6, `Contains()` of an entry failed in SqlClient instead, for a member
declared as `Dictionary<,>` or `IReadOnlyDictionary<,>`.

## SelectMany

`SelectMany()` flattens a collection the documents hold, of child documents or of values, enums and strings:

<!-- snippet: sample_polecat_linq_select_many -->
<a id='snippet-sample_polecat_linq_select_many'></a>
```cs
var lines = await session.Query<Order>()
    .Where(x => x.Status == "open")
    .OrderBy(x => x.Number).Take(10)
    .SelectMany(x => x.Lines)
    .Where(l => l.Quantity > 1)
    .ToListAsync();

var tags = await session.Query<Post>().SelectMany(x => x.Tags).Distinct().ToListAsync();

var rows = await session.Query<Order>()
    .SelectMany(x => x.Lines, (x, l) => new { x.Number, l.Sku })
    .ToListAsync();
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.LinqTests/Linq/linq_documentation_samples.cs#L536-L549' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_linq_select_many' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

It is `CROSS APPLY OPENJSON(data, '$.lines')`. Everything before it chooses the parents, so a `Take()` or
`Skip()` in front of it pages the documents, and one after it pages the flattened rows. The rows come back in
LINQ's order: the parents' ordering, then each element's position in its collection. `Where`, `OrderBy`,
`Select`, `Distinct` (of a scalar), `First`, `Single`, `Count`, `Any` and the aggregates all work after it.
One `SelectMany()` is translated per query, and not after a `Select`, `GroupBy` or `Distinct`. The JSON
streaming, cursor paging and batched query paths refuse it, because its rows are not documents.

::: warning `Any`, `All` and `Count()` are not translated
`x.Items.Any()`, `x.Items.Any(i => i.Quantity > 10)`, `x.Items.All(...)` and the `x.Items.Count()` method
are all refused with a `BadLinqExpressionException`, rather than being run against nothing. So are
`OrderBy` or `Select` over a child's members. For "has any", use the `Count` property or `IsEmpty()`. To
filter on a child's members, run the query as raw SQL through `session.AdvancedSql.QueryAsync<T>(...)`
with `OPENJSON`, or materialize the query and finish the work in memory.
:::

## Contains

Check if a simple collection contains a value:

```cs
public class User
{
    public Guid Id { get; set; }
    public List<string> Tags { get; set; } = new();
}

var admins = await session.Query<User>()
    .Where(x => x.Tags.Contains("admin"))
    .ToListAsync();
```

The value is compared with each element the way `==` compares strings: all of it, under the database's
collation.

## Count

`Count` and `Length` are the collection's own properties, and they translate wherever a member can be
written, apart from a `GroupBy` key or an aggregate over a group. See
[Members of .NET Types](/documents/querying/linq/#members-of-net-types).

```cs
var busy = await session.Query<User>()
    .Where(x => x.Tags.Count > 2)
    .ToListAsync();
```

## IsEmpty

```cs
var untagged = await session.Query<User>()
    .Where(x => x.Tags.IsEmpty())
    .ToListAsync();
```

A null collection counts as empty here. `x.Tags == null` tells the two apart.

## Nested Property Access

An object inside the document is not a collection, and its members can be queried directly:

```cs
public class Order
{
    public Guid Id { get; set; }
    public Address ShippingAddress { get; set; } = new();
}

var nyOrders = await session.Query<Order>()
    .Where(x => x.ShippingAddress.City == "New York")
    .ToListAsync();
```
