using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using JasperFx;
using Microsoft.Data.SqlClient;
using Polecat.Linq;
using Polecat.Linq.SoftDeletes;
using Polecat.Patching;
using Polecat.Serialization;
using Polecat.Tests.Harness;
using Weasel.Core;

namespace Polecat.Tests.BinaryDocuments;

#region sample_binary_document_type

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

#endregion

/// <summary>
///     Port of marten#6351 (marten#6355). Polecat has no dirty-tracking sessions, no Newtonsoft serializer, no
///     <c>Include()</c> and no compiled queries, so Marten's tests of those have no counterpart here.
/// </summary>
public class binary_documents : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static byte[] bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static StoredFile newFile(string name, string? content = "hello")
    {
        return new StoredFile
        {
            Id = Guid.NewGuid(),
            FileName = name,
            ContentType = "text/plain",
            Tags = ["a", "b"],
            BinaryData = content == null ? null : bytes(content)
        };
    }

    private async Task storeAsync(params StoredFile[] files)
    {
        await using var session = theStore.LightweightSession();
        session.Store(files);
        await session.SaveChangesAsync(Ct);
    }

    private async Task<(string Json, byte[]? Binary)> rawRowAsync<T>(object id, string? tenantId = null)
    {
        var table = theStore.GetProvider(typeof(T)).Mapping.QualifiedTableName;

        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"select CAST(data AS nvarchar(max)), binary_data from {table} where id = @id"
                          + (tenantId == null ? "" : " and tenant_id = @tenant");
        cmd.Parameters.AddWithValue("id", id);
        if (tenantId != null) cmd.Parameters.AddWithValue("tenant", tenantId);

        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        (await reader.ReadAsync(Ct)).ShouldBeTrue($"no row for {id}");

        var json = reader.GetString(0);
        var binary = await reader.IsDBNullAsync(1, Ct) ? null : reader.GetFieldValue<byte[]>(1);
        return (json, binary);
    }

    private async Task<long> rowVersionAsync(Guid id)
    {
        var table = theStore.GetProvider(typeof(StoredFile)).Mapping.QualifiedTableName;

        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"select version from {table} where id = @id";
        cmd.Parameters.AddWithValue("id", id);
        return (long)(await cmd.ExecuteScalarAsync(Ct))!;
    }

    [Theory]
    [InlineData(DocumentTracking.None)]
    [InlineData(DocumentTracking.IdentityOnly)]
    public async Task store_and_load_round_trip(DocumentTracking tracking)
    {
        ConfigureStore(_ => { });

        #region sample_storing_and_loading_a_binary_document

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

        #endregion

        await using var session2 = theStore.OpenSession(new SessionOptions { Tracking = tracking });
        var loaded2 = await session2.LoadAsync<StoredFile>(file.Id, Ct);
        loaded2.ShouldNotBeNull();
        loaded2.FileName.ShouldBe("invoice.pdf");
        loaded2.ContentType.ShouldBe("application/pdf");
        loaded2.BinaryData.ShouldBe(file.BinaryData);
    }

    private static Task<byte[]> loadPdfAsync() => Task.FromResult(bytes("%PDF-1.7 not really a pdf"));

    [Fact]
    public async Task the_bytes_are_stored_in_binary_data_and_never_in_the_json()
    {
        ConfigureStore(_ => { });

        var file = newFile("one.txt", "binary content");
        await storeAsync(file);

        var (json, binary) = await rawRowAsync<StoredFile>(file.Id);
        json.ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);
        json.ShouldContain("one.txt");
        binary.ShouldBe(bytes("binary content"));

        // The serializer's own output leaves it out too
        theStore.Options.Serializer.ToJson(file).ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<StoredFile>(file.Id, Ct))!.BinaryData.ShouldBe(bytes("binary content"));

        // Raw JSON reads do not carry the payload
        var rawJson = await query.LoadJsonAsync<StoredFile>(file.Id, Ct);
        rawJson.ShouldNotBeNull();
        rawJson.ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);
    }

    [Theory]
    [InlineData(Casing.Default)]
    [InlineData(Casing.CamelCase)]
    [InlineData(Casing.SnakeCase)]
    public async Task no_casing_lets_the_bytes_into_the_json(Casing casing)
    {
        ConfigureStore(opts => opts.ConfigureSerialization(casing: casing));

        var file = newFile("cased.txt", "cased");
        await storeAsync(file);

        var (json, binary) = await rawRowAsync<StoredFile>(file.Id);
        json.ShouldNotContain("binary", Case.Insensitive);
        json.ShouldContain("cased.txt");
        binary.ShouldBe(bytes("cased"));
    }

    [Fact]
    public async Task a_source_generated_json_context_leaves_the_bytes_out_too()
    {
        ConfigureStore(opts =>
            opts.ConfigureSerialization(configure: o => o.TypeInfoResolver = BinaryDocumentsJsonContext.Default));

        theStore.Options.Serializer.ToJson(newFile("context.txt", "context"))
            .ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);

        var file = newFile("context.txt", "context");
        await storeAsync(file);

        var (json, binary) = await rawRowAsync<StoredFile>(file.Id);
        json.ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);
        binary.ShouldBe(bytes("context"));

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<StoredFile>(file.Id, Ct))!.BinaryData.ShouldBe(bytes("context"));
    }

    [Fact]
    public void replacing_the_resolver_through_configure_keeps_the_bytes_out()
    {
        var serializer = new Serializer();
        serializer.Configure(o => o.TypeInfoResolver = BinaryDocumentsJsonContext.Default);

        serializer.ToJson(newFile("configured.txt", "configured"))
            .ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);
    }

    [Fact]
    public async Task a_resolver_replaced_after_the_serializer_was_built_is_wrapped_when_the_store_binds_it()
    {
        // NonPublicMembersStorage and a Configure() call through the Weasel base type both replace the resolver
        // where Polecat's Serializer cannot see it
        ConfigureStore(opts =>
        {
            opts.ConfigureSerialization(nonPublicMembersStorage: NonPublicMembersStorage.NonPublicSetters);
            ((SystemTextJsonSerializer)opts.Serializer).Configure(o => o.WriteIndented = false);
        });

        var file = newFile("bound.txt", "bound");
        await storeAsync(file);

        var (json, binary) = await rawRowAsync<StoredFile>(file.Id);
        json.ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);
        binary.ShouldBe(bytes("bound"));
    }

    [Fact]
    public async Task a_null_payload_is_stored_as_null_and_loads_as_null()
    {
        ConfigureStore(_ => { });

        var file = newFile("empty.txt", null);
        await storeAsync(file);

        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBeNull();

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<StoredFile>(file.Id, Ct))!.BinaryData.ShouldBeNull();
    }

    [Fact]
    public async Task an_empty_payload_is_not_null()
    {
        ConfigureStore(_ => { });

        var file = newFile("zero.txt", "");
        await storeAsync(file);

        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBe([]);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<StoredFile>(file.Id, Ct);
        loaded!.BinaryData.ShouldNotBeNull();
        loaded.BinaryData.Length.ShouldBe(0);
    }

    [Fact]
    public async Task insert_update_and_store_all_write_the_payload()
    {
        ConfigureStore(_ => { });

        var file = newFile("versions.txt", "v1");
        await using (var session = theStore.LightweightSession())
        {
            session.Insert(file);
            await session.SaveChangesAsync(Ct);
        }

        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBe(bytes("v1"));

        await using (var session = theStore.LightweightSession())
        {
            file.BinaryData = bytes("v2");
            session.Update(file);
            await session.SaveChangesAsync(Ct);
        }

        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBe(bytes("v2"));

        await using (var session = theStore.LightweightSession())
        {
            file.BinaryData = bytes("v3");
            session.Store(file);
            await session.SaveChangesAsync(Ct);
        }

        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBe(bytes("v3"));

        // Storing null clears the column
        await using (var session = theStore.LightweightSession())
        {
            file.BinaryData = null;
            session.Store(file);
            await session.SaveChangesAsync(Ct);
        }

        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBeNull();
    }

    [Theory]
    [InlineData(8000)] // the largest varbinary(n)
    [InlineData(8001)] // the smallest that has to travel as varbinary(max)
    [InlineData(5 * 1024 * 1024)]
    public async Task large_payload_round_trip(int size)
    {
        ConfigureStore(_ => { });

        var payload = new byte[size];
        new Random(6351).NextBytes(payload);

        var file = newFile("big.bin");
        file.BinaryData = payload;
        await storeAsync(file);

        await using (var query = theStore.QuerySession())
        {
            var loaded = await query.LoadAsync<StoredFile>(file.Id, Ct);
            loaded!.BinaryData!.SequenceEqual(payload).ShouldBeTrue();
        }

        // And again through the UPDATE branch of the MERGE
        payload[0] ^= 0xFF;
        await storeAsync(file);
        (await rawRowAsync<StoredFile>(file.Id)).Binary!.SequenceEqual(payload).ShouldBeTrue();
    }

    [Fact]
    public async Task load_many_and_linq_queries_carry_the_payload()
    {
        ConfigureStore(_ => { });

        var files = new[] { newFile("a.txt", "A"), newFile("b.txt", "B"), newFile("c.txt", null) };
        await storeAsync(files);

        await using var query = theStore.QuerySession();

        var many = await query.LoadManyAsync<StoredFile>(files.Select(x => x.Id), Ct);
        many.Count.ShouldBe(3);
        many.Single(x => x.FileName == "a.txt").BinaryData.ShouldBe(bytes("A"));
        many.Single(x => x.FileName == "c.txt").BinaryData.ShouldBeNull();

        var queried = await query.Query<StoredFile>().Where(x => x.FileName == "b.txt").SingleAsync(Ct);
        queried.BinaryData.ShouldBe(bytes("B"));

        var ordered = await query.Query<StoredFile>().OrderBy(x => x.FileName).ToListAsync(Ct);
        ordered.Select(x => x.BinaryData).ShouldBe([bytes("A"), bytes("B"), null]);

        var first = await query.Query<StoredFile>().OrderByDescending(x => x.FileName).Skip(1).FirstAsync(Ct);
        first.BinaryData.ShouldBe(bytes("B"));

        var streamed = new List<StoredFile>();
        await foreach (var file in query.Query<StoredFile>().OrderBy(x => x.FileName).ToAsyncEnumerable(Ct))
        {
            streamed.Add(file);
        }

        streamed[0].BinaryData.ShouldBe(bytes("A"));
    }

    [Fact]
    public async Task a_select_projection_of_the_metadata_never_reads_the_payload()
    {
        ConfigureStore(_ => { });

        var file = newFile("projected.txt", "lots of bytes");
        await storeAsync(file);

        await using var query = theStore.QuerySession();

        #region sample_selecting_binary_document_metadata_only

        // Only the JSON is read; the binary_data column is never selected
        var names = await query.Query<StoredFile>()
            .Where(x => x.ContentType == "text/plain")
            .Select(x => new FileSummary(x.Id, x.FileName))
            .ToListAsync();

        #endregion

        names.ShouldContain(new FileSummary(file.Id, "projected.txt"));

        query.ToSql(query.Query<StoredFile>().Select(x => new FileSummary(x.Id, x.FileName)))
            .ShouldNotContain("binary_data");

        // Selecting the whole document reads the column
        query.ToSql(query.Query<StoredFile>()).ShouldContain("binary_data");
    }

    [Fact]
    public async Task linq_can_filter_on_whether_there_is_a_payload()
    {
        ConfigureStore(_ => { });

        var withBytes = newFile("with.txt", "some");
        var without = newFile("without.txt", null);
        await storeAsync(withBytes, without);

        await using var query = theStore.QuerySession();

        #region sample_querying_for_binary_documents_without_a_payload

        // Runs against the binary_data column: "binary_data IS NULL"
        var missing = await query.Query<StoredFile>()
            .Where(x => x.BinaryData == null)
            .ToListAsync();

        #endregion

        missing.Select(x => x.Id).ShouldBe([without.Id]);
        query.ToSql(query.Query<StoredFile>().Where(x => x.BinaryData == null)).ShouldContain("binary_data IS NULL");

        var present = await query.Query<StoredFile>().Where(x => x.BinaryData != null).ToListAsync(Ct);
        present.Select(x => x.Id).ShouldBe([withBytes.Id]);
    }

    [Fact]
    public async Task linq_refuses_to_compare_the_payload_to_anything_but_null()
    {
        ConfigureStore(_ => { });

        await using var query = theStore.QuerySession();
        var payload = bytes("some");

        await Should.ThrowAsync<BadLinqExpressionException>(async () =>
            await query.Query<StoredFile>().Where(x => x.BinaryData == payload).ToListAsync(Ct));
    }

    [Fact]
    public async Task batched_queries_carry_the_payload()
    {
        ConfigureStore(_ => { });

        var one = newFile("one.txt", "1");
        var two = newFile("two.txt", "2");
        await storeAsync(one, two);

        await using var query = theStore.QuerySession();
        var batch = query.CreateBatchQuery();
        var loaded = batch.Load<StoredFile>(one.Id);
        var many = batch.LoadMany<StoredFile>(one.Id, two.Id);
        var queried = batch.Query<StoredFile>().Where(x => x.FileName == "two.txt").ToList();
        var first = batch.Query<StoredFile>().Where(x => x.FileName == "one.txt").FirstOrDefault();
        await batch.Execute(Ct);

        (await loaded)!.BinaryData.ShouldBe(bytes("1"));
        (await many).Count.ShouldBe(2);
        (await many).Single(x => x.Id == two.Id).BinaryData.ShouldBe(bytes("2"));
        (await queried).Single().BinaryData.ShouldBe(bytes("2"));
        (await first)!.BinaryData.ShouldBe(bytes("1"));
    }

    [Fact]
    public async Task bulk_insert_writes_the_payload()
    {
        ConfigureStore(_ => { });

        var files = Enumerable.Range(0, 50).Select(i => newFile($"bulk-{i}.txt", i % 5 == 0 ? null : $"bulk {i}"))
            .ToArray();

        await theStore.Advanced.BulkInsertAsync(files, Ct);

        await using (var query = theStore.QuerySession())
        {
            var loaded = await query.Query<StoredFile>().ToListAsync(Ct);
            loaded.Count.ShouldBe(50);
            foreach (var file in loaded)
            {
                var i = int.Parse(file.FileName.Replace("bulk-", "").Replace(".txt", ""));
                if (i % 5 == 0)
                {
                    file.BinaryData.ShouldBeNull();
                }
                else
                {
                    file.BinaryData.ShouldBe(bytes($"bulk {i}"));
                }
            }
        }

        // Overwriting duplicates carries the column too
        files[1].BinaryData = bytes("replaced");
        await theStore.Advanced.BulkInsertAsync([files[1]], BulkInsertMode.OverwriteExisting, 200, Ct);
        (await rawRowAsync<StoredFile>(files[1].Id)).Binary.ShouldBe(bytes("replaced"));

        // So does the version-checked MERGE
        files[2].BinaryData = bytes("version checked");
        await theStore.Advanced.BulkInsertWithVersionAsync([(files[2], 1L)], Ct);
        (await rawRowAsync<StoredFile>(files[2].Id)).Binary.ShouldBe(bytes("version checked"));
    }

    [Fact]
    public async Task patching_leaves_the_payload_alone()
    {
        ConfigureStore(_ => { });

        var file = newFile("patched.txt", "keep me");
        await storeAsync(file);

        await using (var session = theStore.LightweightSession())
        {
            session.Patch<StoredFile>(file.Id).Set(x => x.FileName, "renamed.txt");
            await session.SaveChangesAsync(Ct);
        }

        var (json, binary) = await rawRowAsync<StoredFile>(file.Id);
        json.ShouldContain("renamed.txt");
        json.ShouldNotContain(nameof(IBinaryDocument.BinaryData), Case.Insensitive);
        binary.ShouldBe(bytes("keep me"));
    }

    [Fact]
    public async Task identity_map_returns_the_same_instance_with_the_payload()
    {
        ConfigureStore(_ => { });

        var file = newFile("mapped.txt", "mapped");
        await storeAsync(file);

        await using var session = theStore.IdentitySession();
        var first = await session.LoadAsync<StoredFile>(file.Id, Ct);
        var second = await session.LoadAsync<StoredFile>(file.Id, Ct);
        second.ShouldBeSameAs(first);
        second!.BinaryData.ShouldBe(bytes("mapped"));
    }

    [Fact]
    public async Task an_unchanged_store_still_writes_the_row()
    {
        // Polecat has no dirty-tracking session, so there is no change detection to defeat: every Store() writes
        // the whole row, payload included. This pins that the version still moves on a payload-only change.
        ConfigureStore(_ => { });

        var file = newFile("unchanged.txt", "same");
        await storeAsync(file);
        var before = await rowVersionAsync(file.Id);

        file.BinaryData = bytes("different");
        await storeAsync(file);

        (await rowVersionAsync(file.Id)).ShouldBe(before + 1);
        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBe(bytes("different"));
    }

    [Fact]
    public async Task soft_deleted_binary_documents_keep_their_payload()
    {
        ConfigureStore(opts => opts.Policies.AllDocumentsSoftDeleted());

        var file = newFile("deleted.txt", "still here");
        await storeAsync(file);

        await using (var session = theStore.LightweightSession())
        {
            session.Delete<StoredFile>(file.Id);
            await session.SaveChangesAsync(Ct);
        }

        (await rawRowAsync<StoredFile>(file.Id)).Binary.ShouldBe(bytes("still here"));

        await using (var query = theStore.QuerySession())
        {
            (await query.Query<StoredFile>().Where(x => x.Id == file.Id).ToListAsync(Ct)).ShouldBeEmpty();

            var deleted = await query.Query<StoredFile>().IsDeleted().Where(x => x.Id == file.Id).SingleAsync(Ct);
            deleted.BinaryData.ShouldBe(bytes("still here"));
        }

        await using (var session = theStore.LightweightSession())
        {
            session.UndoDeleteWhere<StoredFile>(x => x.Id == file.Id);
            await session.SaveChangesAsync(Ct);
        }

        await using (var query = theStore.QuerySession())
        {
            (await query.LoadAsync<StoredFile>(file.Id, Ct))!.BinaryData.ShouldBe(bytes("still here"));
        }
    }

    [Fact]
    public async Task conjoined_tenancy_keeps_each_tenants_payload()
    {
        ConfigureStore(opts => opts.Schema.For<StoredFile>().MultiTenanted());

        var id = Guid.NewGuid();

        await using (var red = theStore.LightweightSession("red"))
        {
            red.Store(new StoredFile { Id = id, FileName = "shared.txt", BinaryData = bytes("red") });
            await red.SaveChangesAsync(Ct);
        }

        await using (var blue = theStore.LightweightSession("blue"))
        {
            blue.Store(new StoredFile { Id = id, FileName = "shared.txt", BinaryData = bytes("blue") });
            await blue.SaveChangesAsync(Ct);
        }

        await using (var red = theStore.QuerySession("red"))
        {
            (await red.LoadAsync<StoredFile>(id, Ct))!.BinaryData.ShouldBe(bytes("red"));
            (await red.Query<StoredFile>().SingleAsync(Ct)).BinaryData.ShouldBe(bytes("red"));
        }

        await using (var blue = theStore.QuerySession("blue"))
        {
            (await blue.LoadAsync<StoredFile>(id, Ct))!.BinaryData.ShouldBe(bytes("blue"));
        }

        (await rawRowAsync<StoredFile>(id, "red")).Binary.ShouldBe(bytes("red"));

        await theStore.Advanced.BulkInsertAsync(
            [new StoredFile { Id = id, FileName = "shared.txt", BinaryData = bytes("green") }],
            BulkInsertMode.InsertsOnly, 200, "green", Ct);

        await using (var green = theStore.QuerySession("green"))
        {
            (await green.LoadAsync<StoredFile>(id, Ct))!.BinaryData.ShouldBe(bytes("green"));
        }
    }

    [Theory]
    [InlineData(DocumentTracking.None)]
    [InlineData(DocumentTracking.IdentityOnly)]
    public async Task works_with_numeric_revisions(DocumentTracking tracking)
    {
        ConfigureStore(_ => { });

        var doc = new RevisionedFile { Id = Guid.NewGuid(), Name = "rev", BinaryData = bytes("r1") };
        await using (var session = theStore.LightweightSession())
        {
            session.Store(doc);
            await session.SaveChangesAsync(Ct);
        }

        await using (var session = theStore.OpenSession(new SessionOptions { Tracking = tracking }))
        {
            var loaded = await session.LoadAsync<RevisionedFile>(doc.Id, Ct);
            loaded!.Version.ShouldBe(1);
            loaded.BinaryData.ShouldBe(bytes("r1"));

            loaded.BinaryData = bytes("r2");
            loaded.Version = 0; // let the store assign the next revision
            session.Store(loaded);
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        var reloaded = await query.LoadAsync<RevisionedFile>(doc.Id, Ct);
        reloaded!.Version.ShouldBe(2);
        reloaded.BinaryData.ShouldBe(bytes("r2"));
    }

    [Fact]
    public async Task works_with_optimistic_concurrency()
    {
        ConfigureStore(_ => { });

        var doc = new VersionedFile { Id = Guid.NewGuid(), Name = "ver", BinaryData = bytes("v1") };
        await using (var session = theStore.LightweightSession())
        {
            session.Store(doc);
            await session.SaveChangesAsync(Ct);
        }

        await using (var session = theStore.LightweightSession())
        {
            var loaded = await session.LoadAsync<VersionedFile>(doc.Id, Ct);
            loaded!.Version.ShouldNotBe(Guid.Empty);
            loaded.BinaryData = bytes("v2");
            session.Store(loaded);
            await session.SaveChangesAsync(Ct);
        }

        (await rawRowAsync<VersionedFile>(doc.Id)).Binary.ShouldBe(bytes("v2"));
    }

    [Fact]
    public async Task works_with_a_string_identity()
    {
        ConfigureStore(_ => { });

        var doc = new NamedBlob { Id = "blobs/one", BinaryData = bytes("named") };
        await using (var session = theStore.LightweightSession())
        {
            session.Store(doc);
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<NamedBlob>("blobs/one", Ct))!.BinaryData.ShouldBe(bytes("named"));
        (await query.LoadManyAsync<NamedBlob>(["blobs/one"], Ct)).Single().BinaryData.ShouldBe(bytes("named"));
    }

    [Fact]
    public async Task hierarchies_store_the_payload_on_the_root_table()
    {
        ConfigureStore(opts => opts.Schema.For<Attachment>().AddSubClass<ImageAttachment>());

        var image = new ImageAttachment { Id = Guid.NewGuid(), Name = "cat.png", Width = 10, BinaryData = bytes("png") };
        var plain = new Attachment { Id = Guid.NewGuid(), Name = "notes.txt", BinaryData = bytes("txt") };
        await using (var session = theStore.LightweightSession())
        {
            session.Store(image);
            session.Store(plain);
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();

        var loadedImage = await query.LoadAsync<ImageAttachment>(image.Id, Ct);
        loadedImage!.Width.ShouldBe(10);
        loadedImage.BinaryData.ShouldBe(bytes("png"));

        var all = await query.Query<Attachment>().OrderBy(x => x.Name).ToListAsync(Ct);
        all.Count.ShouldBe(2);
        all[0].ShouldBeOfType<ImageAttachment>().BinaryData.ShouldBe(bytes("png"));
        all[1].BinaryData.ShouldBe(bytes("txt"));

        (await query.Query<ImageAttachment>().SingleAsync(Ct)).BinaryData.ShouldBe(bytes("png"));
    }

    [Fact]
    public void a_sub_class_cannot_be_binary_under_a_root_that_is_not()
    {
        var ex = Should.Throw<InvalidOperationException>(() =>
        {
            ConfigureStore(opts => opts.Schema.For<PlainRoot>().AddSubClass<BinarySubClass>());
            _ = theStore.GetProvider(typeof(PlainRoot));
        });

        ex.Message.ShouldContain(nameof(BinarySubClass));
        ex.Message.ShouldContain(nameof(IBinaryDocument));
    }

    [Fact]
    public async Task the_column_is_added_to_an_existing_table_by_a_migration()
    {
        // The same table, pc_doc_storedfile, before its document type implemented IBinaryDocument
        ConfigureStore(opts => opts.Schema.For<BeforeBinary.StoredFile>());
        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        var existingId = Guid.NewGuid();
        await using (var session = theStore.LightweightSession())
        {
            session.Store(new BeforeBinary.StoredFile { Id = existingId, FileName = "old.txt" });
            await session.SaveChangesAsync(Ct);
        }

        var table = theStore.GetProvider(typeof(BeforeBinary.StoredFile)).Mapping;
        table.StoresBinaryData.ShouldBeFalse();

        theStore.Dispose();
        ConfigureStore(opts => opts.Schema.For<StoredFile>());

        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
        await theStore.Database.AssertDatabaseMatchesConfigurationAsync(Ct);

        await using (var conn = new SqlConnection(ConnectionSource.ConnectionString))
        {
            await conn.OpenAsync(Ct);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "select data_type + '(' + CAST(character_maximum_length AS varchar(10)) + ')' " +
                              "from information_schema.columns where table_schema = @schema and table_name = @table and column_name = 'binary_data'";
            cmd.Parameters.AddWithValue("schema", table.DatabaseSchemaName);
            cmd.Parameters.AddWithValue("table", table.TableName);
            (await cmd.ExecuteScalarAsync(Ct)).ShouldBe("varbinary(-1)");
        }

        await using (var session = theStore.LightweightSession())
        {
            var existing = await session.LoadAsync<StoredFile>(existingId, Ct);
            existing!.FileName.ShouldBe("old.txt");
            existing.BinaryData.ShouldBeNull();

            existing.BinaryData = bytes("added later");
            session.Store(existing);
            await session.SaveChangesAsync(Ct);
        }

        await using (var query = theStore.QuerySession())
        {
            (await query.LoadAsync<StoredFile>(existingId, Ct))!.BinaryData.ShouldBe(bytes("added later"));
        }
    }

    [Fact]
    public void the_mapping_has_the_column_only_for_a_binary_document()
    {
        ConfigureStore(_ => { });

        var binary = theStore.GetProvider(typeof(StoredFile)).Mapping;
        binary.StoresBinaryData.ShouldBeTrue();
        new Polecat.Storage.DocumentTable(binary).HasColumn("binary_data").ShouldBeTrue();

        var plain = theStore.GetProvider(typeof(FileReference)).Mapping;
        plain.StoresBinaryData.ShouldBeFalse();
        new Polecat.Storage.DocumentTable(plain).HasColumn("binary_data").ShouldBeFalse();
    }
}

public record FileSummary(Guid Id, string FileName);

[JsonSerializable(typeof(StoredFile))]
internal partial class BinaryDocumentsJsonContext : JsonSerializerContext;

public class RevisionedFile : IBinaryDocument, IRevisioned
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public byte[]? BinaryData { get; set; }
    public int Version { get; set; }
}

public class VersionedFile : IBinaryDocument, IVersioned
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public byte[]? BinaryData { get; set; }
    public Guid Version { get; set; }
}

public class NamedBlob : IBinaryDocument
{
    public string Id { get; set; } = "";
    public byte[]? BinaryData { get; set; }
}

public class Attachment : IBinaryDocument
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public byte[]? BinaryData { get; set; }
}

public class ImageAttachment : Attachment
{
    public int Width { get; set; }
}

public class PlainRoot
{
    public Guid Id { get; set; }
}

public class BinarySubClass : PlainRoot, IBinaryDocument
{
    public byte[]? BinaryData { get; set; }
}

public class FileReference
{
    public Guid Id { get; set; }
    public Guid FileId { get; set; }
}

public static class BeforeBinary
{
    /// <summary>
    ///     The same table name as <see cref="BinaryDocuments.StoredFile" />, before it implemented
    ///     <see cref="IBinaryDocument" />
    /// </summary>
    public class StoredFile
    {
        public Guid Id { get; set; }
        public string FileName { get; set; } = "";
    }
}
