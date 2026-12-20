# Binary Documents <Badge type="tip" text="6.3" />

Some documents are mostly a binary payload, like a file, an image, a PDF or some kind of serialized blob, plus a
little bit of metadata that you want to query by: a file name, a content type, an owner or some tags. You _could_
just put a `byte[]` property on a normal Polecat document, but then the bytes are serialized into the JSON as a
base64 string that's a third bigger than the raw bytes and goes through SQL Server's JSON handling on every write.
The other option is to keep a side table by hand and give up Polecat's unit of work, identity map and metadata for
that data.

Polecat has a better option. Implement the `JasperFx.IBinaryDocument` marker interface on your document type:

<!-- snippet: sample_binary_document_type -->
<a id='snippet-sample_binary_document_type'></a>
```cs
/// <summary>
///     A file stored as a binary document: the name, content type and tags are JSON in the
///     document's "data" column, and the bytes are in its "binary_data" varbinary(max) column
/// </summary>
public class StoredFile : IBinaryDocument
{
    public Guid Id { get; set; }
    public string FileName { get; set; } = "";
    public string ContentType { get; set; } = "";
    public List<string> Tags { get; set; } = new();

    // Never written to the JSON. Polecat stores it in binary_data and puts
    // it back on the document whenever the document is loaded
    public byte[]? BinaryData { get; set; }
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/BinaryDocuments/binary_documents.cs#L15-L33' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_binary_document_type' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

and Polecat will:

* Store everything _but_ the `BinaryData` member as JSON in the `data` column, exactly like any other document
* Store the `BinaryData` bytes in a separate, nullable `binary_data varbinary(max)` column on the document's table
* Put the bytes back on the document whenever it's loaded

There's nothing else to configure. Using a binary document looks just like using any other document:

<!-- snippet: sample_storing_and_loading_a_binary_document -->
<a id='snippet-sample_storing_and_loading_a_binary_document'></a>
```cs
var file = new StoredFile
{
    Id = Guid.NewGuid(),
    FileName = "invoice.pdf",
    ContentType = "application/pdf",
    BinaryData = await loadPdfAsync()
};

await using (var session = theStore.LightweightSession())
{
    session.Store(file);
    await session.SaveChangesAsync();
}

await using (var query = theStore.QuerySession())
{
    // The bytes come back from binary_data, the rest from the JSON
    var loaded = await query.LoadAsync<StoredFile>(file.Id);
    loaded!.BinaryData.ShouldBe(file.BinaryData);
}
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/BinaryDocuments/binary_documents.cs#L103-L126' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_storing_and_loading_a_binary_document' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The same `IBinaryDocument` interface works with Marten and Fisher too, so a binary document type can be shared
across the Critter Stack's document stores.

## What Works

The `binary_data` column is written by every way Polecat writes a document:

* `Store()`, `Insert()` and `Update()`, including optimistic concurrency with `IVersioned` and numeric revisions
  with `IRevisioned`
* [Bulk inserts](/documents/bulk-insert), with every `BulkInsertMode` and with `BulkInsertWithVersionAsync()`
* [Multi-tenancy](/documents/multi-tenancy), whether conjoined or by separate databases
* Document hierarchies, as long as the _root_ of the hierarchy implements `IBinaryDocument`. Polecat throws an
  `InvalidOperationException` if only a sub-class implements the interface, because the bytes live in a column on
  the root's table

And the bytes come back on every way Polecat loads a whole document:

* `LoadAsync()` and `LoadManyAsync()`
* LINQ queries that return the document type, including `ToAsyncEnumerable()`
* [Batched queries](/documents/querying/batched-queries), both `Load()` / `LoadMany()` and `Query<T>()`
* [Soft-deleted](/documents/deletes#soft-deletes) documents, which keep their bytes until they are hard deleted

Both session types work with binary documents. Polecat has no dirty-tracked session, so there's no change detection
to worry about: every `Store()` writes the whole row, bytes included.

[Patching](/documents/partial-updates-patching) only changes the JSON and never touches the `binary_data` column.

LINQ can tell you whether there's a payload at all, and that filter runs against the `binary_data` column:

<!-- snippet: sample_querying_for_binary_documents_without_a_payload -->
<a id='snippet-sample_querying_for_binary_documents_without_a_payload'></a>
```cs
// Runs against the binary_data column: "binary_data IS NULL"
var missing = await query.Query<StoredFile>()
    .Where(x => x.BinaryData == null)
    .ToListAsync();
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/BinaryDocuments/binary_documents.cs#L402-L409' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_querying_for_binary_documents_without_a_payload' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Comparing `BinaryData` to anything but `null` throws a `BadLinqExpressionException`, and
`Select(x => x.BinaryData)` isn't supported. Load the whole document instead.

## Querying Only the Metadata

Every query that returns the whole document reads the `binary_data` column, and that's a lot of data to pull over the
wire if you only want a list of file names. Use a `Select()` projection to read just the metadata from the JSON
without ever touching the `binary_data` column:

<!-- snippet: sample_selecting_binary_document_metadata_only -->
<a id='snippet-sample_selecting_binary_document_metadata_only'></a>
```cs
// Only the JSON is read; the binary_data column is never selected
var names = await query.Query<StoredFile>()
    .Where(x => x.ContentType == "text/plain")
    .Select(x => new FileSummary(x.Id, x.FileName))
    .ToListAsync();
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/BinaryDocuments/binary_documents.cs#L372-L380' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_selecting_binary_document_metadata_only' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Raw JSON

The bytes are never in the JSON, so anything that reads the raw JSON of a document, like `LoadJsonAsync()`,
[the JSON queries](/documents/querying/query-json) or the ASP.NET Core [streaming helpers](/documents/aspnetcore),
returns the metadata but not the payload. The same goes for a document read by a hand-written SQL query through
`AdvancedSql`, a `GroupBy()` that collects whole documents, and either side of a `Join()`, which all deserialize the
JSON alone.

## Serialization

Polecat keeps the `BinaryData` member out of the JSON in both directions, for any type implementing
`IBinaryDocument`. That includes a System.Text.Json `JsonSerializerContext` set as the `TypeInfoResolver` through
`ConfigureSerialization(configure: ...)`, and the resolver `NonPublicMembersStorage` swaps in. If you plug in a
completely custom `ISerializer`, it's up to you to leave `BinaryData` out of the JSON.

A binary document type that's used anywhere else Polecat serializes JSON, like inside an event or as a child of
another document, loses its `BinaryData` there.

## Schema Changes

Making an existing document type implement `IBinaryDocument` adds the nullable `binary_data` column through
Polecat's normal schema migrations. Existing documents load with a null `BinaryData`. If those documents were
storing bytes in their JSON before, Polecat no longer reads them from there, so you'll need to move that data into
the new column yourself.

## Limits

SQL Server limits a `varbinary(max)` value to 2 GB, and Polecat reads and writes the whole payload in memory. That's
fine for files measured in kilobytes or a few megabytes. For really large or streamed content, keep the bytes
somewhere else like a blob store, and store a reference to them on a normal document.
