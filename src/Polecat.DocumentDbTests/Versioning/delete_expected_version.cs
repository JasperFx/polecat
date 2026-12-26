using JasperFx;
using Polecat.Attributes;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Versioning;

public class StringVersionedDeleteDoc : IVersioned
{
    public string Id { get; set; } = "";
    public string Name { get; set; } = "";
    public Guid Version { get; set; }
}

public class LongVersionedDeleteDoc : IVersioned
{
    public long Id { get; set; }
    public string Name { get; set; } = "";
    public Guid Version { get; set; }
}

[SoftDeleted]
public class SoftRevisionedDeleteDoc : IRevisioned
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public int Version { get; set; }
}

public class SearchableVersionedDeleteDoc : IVersioned
{
    public Guid Id { get; set; }
    public string Body { get; set; } = "";
    public Guid Version { get; set; }
}

/// <summary>
///     #1273 (port of marten#6285): DeleteExpectedVersion / DeleteExpectedRevision delete a document only while it is
///     still at the expected Guid version or numeric revision, on Weasel's version-checked delete (weasel#962). Ported
///     from Marten's <c>delete_expected_version</c> and <c>delete_expected_version_api_tests</c>.
/// </summary>
[Collection("integration")]
public class delete_expected_version : IntegrationContext
{
    public delete_expected_version(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "delete_expected_version";
            opts.Schema.For<ConjoinedVersionedDoc>().MultiTenanted();
            opts.Schema.For<SearchableVersionedDeleteDoc>().FullTextIndex(x => x.Body);
        });
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private async Task<Guid> versionOf<T>(T document) where T : notnull
    {
        await using var query = theStore.QuerySession();
        return (await query.MetadataForAsync(document, Token)).ShouldNotBeNull().GuidVersion!.Value;
    }

    private async Task persist(params object[] documents)
    {
        await using var session = theStore.LightweightSession();
        session.StoreObjects(documents);
        await session.SaveChangesAsync(Token);
    }

    [Fact]
    public void the_new_interface_members_have_default_bodies()
    {
        // Added to a public interface in a minor release, so an implementation outside Polecat must still compile
        var methods = typeof(IDocumentOperations).GetMethods()
            .Where(m => m.Name is nameof(IDocumentOperations.DeleteExpectedVersion)
                or nameof(IDocumentOperations.DeleteExpectedRevision))
            .ToArray();

        methods.Length.ShouldBe(12);
        foreach (var method in methods)
        {
            method.IsAbstract.ShouldBeFalse(method.ToString());
            method.IsGenericMethod.ShouldBeTrue(method.ToString());
        }
    }

    [Fact]
    public async Task delete_expected_version_on_a_type_without_concurrency_throws()
    {
        await using var session = theStore.LightweightSession();
        var ex = Should.Throw<InvalidOperationException>(() =>
            session.DeleteExpectedVersion(new UnversionedAssertionDoc { Id = Guid.NewGuid() }, Guid.NewGuid()));
        ex.Message.ShouldContain("DeleteExpectedVersion");
    }

    [Fact]
    public async Task delete_expected_revision_on_a_guid_versioned_type_throws()
    {
        await using var session = theStore.LightweightSession();
        var ex = Should.Throw<InvalidOperationException>(() =>
            session.DeleteExpectedRevision(new VersionedDoc { Id = Guid.NewGuid() }, 1));
        ex.Message.ShouldContain("DeleteExpectedRevision");
    }

    [Fact]
    public async Task matching_version_deletes_the_document()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "keep-until-delete" };
        await persist(doc);
        var version = await versionOf(doc);

        #region sample_polecat_delete_expected_version
        await using (var session = theStore.LightweightSession())
        {
            // Deletes the document only if it is still at the version that was read. Otherwise the
            // whole save fails with a ConcurrencyException and nothing is deleted
            session.DeleteExpectedVersion<VersionedDoc>(doc.Id, version);

            await session.SaveChangesAsync(Token);
        }
        #endregion

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task stale_version_throws_and_leaves_the_document()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "original" };
        await persist(doc);
        var version = await versionOf(doc);

        await using (var session = theStore.LightweightSession())
        {
            var loaded = (await session.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull();
            loaded.Name = "changed";
            session.Store(loaded);
            await session.SaveChangesAsync(Token);
        }

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedVersion<VersionedDoc>(doc.Id, version);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull().Name.ShouldBe("changed");
    }

    [Fact]
    public async Task ordinary_delete_still_succeeds_after_a_concurrent_update()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "original" };
        await persist(doc);

        await using var session1 = theStore.LightweightSession();
        var loaded = (await session1.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull();

        await using (var session2 = theStore.LightweightSession())
        {
            var other = (await session2.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull();
            other.Name = "from-other";
            session2.Store(other);
            await session2.SaveChangesAsync(Token);
        }

        session1.Delete(loaded);
        await session1.SaveChangesAsync(Token);

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task missing_document_throws_concurrency_exception()
    {
        await using var session = theStore.LightweightSession();
        session.DeleteExpectedVersion<VersionedDoc>(Guid.NewGuid(), Guid.NewGuid());
        await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
    }

    [Fact]
    public async Task entity_overload_deletes_when_the_version_matches()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "by-entity" };
        await persist(doc);

        await using (var session = theStore.LightweightSession())
        {
            var loaded = (await session.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull();
            session.DeleteExpectedVersion(loaded, loaded.Version);
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task matching_revision_deletes_the_document()
    {
        var doc = new RevisionedDoc { Id = Guid.NewGuid(), Name = "rev" };
        await persist(doc);
        doc.Version.ShouldBe(1);

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedRevision<RevisionedDoc>(doc.Id, 1);
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<RevisionedDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task stale_revision_throws_and_leaves_the_document()
    {
        var doc = new RevisionedDoc { Id = Guid.NewGuid(), Name = "rev" };
        await persist(doc);

        await using (var session = theStore.LightweightSession())
        {
            var loaded = (await session.LoadAsync<RevisionedDoc>(doc.Id, Token)).ShouldNotBeNull();
            loaded.Name = "next";
            session.UpdateRevision(loaded, 2);
            await session.SaveChangesAsync(Token);
        }

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedRevision<RevisionedDoc>(doc.Id, 1);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<RevisionedDoc>(doc.Id, Token)).ShouldNotBeNull().Name.ShouldBe("next");
    }

    [Fact]
    public async Task soft_delete_with_matching_version_marks_the_row_deleted_without_changing_version()
    {
        var doc = new SoftVersionedDoc { Id = Guid.NewGuid(), Name = "soft" };
        await persist(doc);
        var version = await versionOf(doc);

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedVersion<SoftVersionedDoc>(doc.Id, version);
            await session.SaveChangesAsync(Token);
        }

        await using (var query = theStore.QuerySession())
        {
            (await query.Query<SoftVersionedDoc>().AnyAsync(x => x.Id == doc.Id, Token)).ShouldBeFalse();
            var metadata = (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull();
            metadata.Deleted.ShouldBeTrue();
            metadata.DeletedAt.ShouldNotBeNull();
            metadata.GuidVersion.ShouldBe(version);
        }

        // Soft deleting it again is a failure, the same as a stale version
        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedVersion<SoftVersionedDoc>(doc.Id, version);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }
    }

    [Fact]
    public async Task the_entity_overload_marks_a_soft_deleted_document_in_memory()
    {
        var doc = new SoftRevisionedDeleteDoc { Id = Guid.NewGuid(), Name = "soft" };
        await persist(doc);

        await using var session = theStore.LightweightSession();
        var loaded = (await session.LoadAsync<SoftRevisionedDeleteDoc>(doc.Id, Token)).ShouldNotBeNull();
        session.DeleteExpectedRevision(loaded, 1);
        await session.SaveChangesAsync(Token);

        await using var query = theStore.QuerySession();
        (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull().Deleted.ShouldBeTrue();
    }

    [Fact]
    public async Task mixed_batch_with_a_revisioned_upsert_keeps_result_sets_aligned()
    {
        var versioned = new VersionedDoc { Id = Guid.NewGuid(), Name = "gone" };
        var revisioned = new RevisionedDoc { Id = Guid.NewGuid(), Name = "one" };
        await persist(versioned, revisioned);
        var version = await versionOf(versioned);

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedVersion<VersionedDoc>(versioned.Id, version);
            revisioned.Name = "two";
            session.UpdateRevision(revisioned, 2);
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(versioned.Id, Token)).ShouldBeNull();
        (await query.LoadAsync<RevisionedDoc>(revisioned.Id, Token)).ShouldNotBeNull().Name.ShouldBe("two");
        (await query.MetadataForAsync(revisioned, Token)).ShouldNotBeNull().Version.ShouldBe(2);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(0)]
    public async Task a_revision_is_matched_on_equality(long expected)
    {
        var doc = new RevisionedDoc { Id = Guid.NewGuid(), Name = "rev" };
        await persist(doc);

        // Stored at revision 1: neither a later nor an earlier expected revision matches
        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedRevision<RevisionedDoc>(doc.Id, expected);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<RevisionedDoc>(doc.Id, Token)).ShouldNotBeNull();
    }

    [Fact]
    public async Task a_soft_deleted_row_is_refused_by_the_revision_check_too()
    {
        var doc = new SoftRevisionedDeleteDoc { Id = Guid.NewGuid(), Name = "rev" };
        await persist(doc);

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedRevision<SoftRevisionedDeleteDoc>(doc.Id, 1);
            await session.SaveChangesAsync(Token);
        }

        await using (var query = theStore.QuerySession())
        {
            var metadata = (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull();
            metadata.Deleted.ShouldBeTrue();
            metadata.Version.ShouldBe(1);
        }

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedRevision<SoftRevisionedDeleteDoc>(doc.Id, 1);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }
    }

    [Fact]
    public async Task a_failed_check_rolls_back_the_rest_of_the_unit_of_work()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "original" };
        await persist(doc);

        var bystander = new VersionedDoc { Id = Guid.NewGuid(), Name = "bystander" };
        await using (var session = theStore.LightweightSession())
        {
            session.Store(bystander);
            session.DeleteExpectedVersion<VersionedDoc>(doc.Id, Guid.NewGuid());
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull();
        (await query.LoadAsync<VersionedDoc>(bystander.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task the_check_is_scoped_to_the_tenant_on_a_conjoined_table()
    {
        var id = Guid.NewGuid();
        foreach (var tenant in new[] { "red", "blue" })
        {
            await using var session = theStore.LightweightSession(tenant);
            session.Store(new ConjoinedVersionedDoc { Id = id, Name = tenant });
            await session.SaveChangesAsync(Token);
        }

        Guid redVersion, blueVersion;
        await using (var red = theStore.QuerySession("red"))
        {
            redVersion = (await red.LoadAsync<ConjoinedVersionedDoc>(id, Token)).ShouldNotBeNull().Version;
        }

        await using (var blue = theStore.QuerySession("blue"))
        {
            blueVersion = (await blue.LoadAsync<ConjoinedVersionedDoc>(id, Token)).ShouldNotBeNull().Version;
        }

        redVersion.ShouldNotBe(blueVersion);

        // blue's version does not match red's row
        await using (var session = theStore.LightweightSession("red"))
        {
            session.DeleteExpectedVersion<ConjoinedVersionedDoc>(id, blueVersion);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        // red's own version deletes red's row only, here through a tenant scope of another tenant's session
        await using (var session = theStore.LightweightSession("blue"))
        {
            session.ForTenant("red").DeleteExpectedVersion<ConjoinedVersionedDoc>(id, redVersion);
            await session.SaveChangesAsync(Token);
        }

        await using (var red = theStore.QuerySession("red"))
        {
            (await red.LoadAsync<ConjoinedVersionedDoc>(id, Token)).ShouldBeNull();
        }

        await using var stillBlue = theStore.QuerySession("blue");
        (await stillBlue.LoadAsync<ConjoinedVersionedDoc>(id, Token)).ShouldNotBeNull().Name.ShouldBe("blue");
    }

    [Fact]
    public async Task object_string_and_long_id_overloads()
    {
        var guidDoc = new VersionedDoc { Id = Guid.NewGuid(), Name = "guid" };
        var stringDoc = new StringVersionedDeleteDoc { Id = "s-" + Guid.NewGuid(), Name = "string" };
        var longDoc = new LongVersionedDeleteDoc { Name = "long" };
        var intDoc = new LongVersionedDeleteDoc { Name = "int" };
        await persist(guidDoc, stringDoc, longDoc, intDoc);
        intDoc.Id.ShouldBeLessThan(int.MaxValue);

        var guidVersion = await versionOf(guidDoc);
        var stringVersion = await versionOf(stringDoc);
        var longVersion = await versionOf(longDoc);
        var intVersion = await versionOf(intDoc);

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedVersion<VersionedDoc>((object)guidDoc.Id, guidVersion);
            session.DeleteExpectedVersion<StringVersionedDeleteDoc>(stringDoc.Id, stringVersion);
            session.DeleteExpectedVersion<LongVersionedDeleteDoc>(longDoc.Id, longVersion);

            // As Delete<T>(int) does, an int id is accepted for a long-keyed document
            session.DeleteExpectedVersion<LongVersionedDeleteDoc>((int)intDoc.Id, intVersion);
            await session.SaveChangesAsync(Token);
        }

        await using var after = theStore.QuerySession();
        (await after.LoadAsync<VersionedDoc>(guidDoc.Id, Token)).ShouldBeNull();
        (await after.LoadAsync<StringVersionedDeleteDoc>(stringDoc.Id, Token)).ShouldBeNull();
        (await after.LoadAsync<LongVersionedDeleteDoc>(longDoc.Id, Token)).ShouldBeNull();
        (await after.LoadAsync<LongVersionedDeleteDoc>(intDoc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task a_full_text_indexed_type_is_deleted_through_its_trigger()
    {
        // The full-text trigger forbids a bare OUTPUT, so the id comes back through a table variable
        var doc = new SearchableVersionedDeleteDoc { Id = Guid.NewGuid(), Body = "alpha beta" };
        var other = new SearchableVersionedDeleteDoc { Id = Guid.NewGuid(), Body = "gamma delta" };
        await persist(doc, other);

        await using (var session = theStore.LightweightSession())
        {
            session.DeleteExpectedVersion<SearchableVersionedDeleteDoc>(other.Id, Guid.NewGuid());
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        await using (var session = theStore.LightweightSession())
        {
            // Two in one save: each declares its table variable in its own batch command
            session.DeleteExpectedVersion<SearchableVersionedDeleteDoc>(doc.Id, await versionOf(doc));
            session.DeleteExpectedVersion<SearchableVersionedDeleteDoc>(other.Id, await versionOf(other));
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<SearchableVersionedDeleteDoc>(doc.Id, Token)).ShouldBeNull();
        (await query.LoadAsync<SearchableVersionedDeleteDoc>(other.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task pending_changes_report_the_version_checked_delete()
    {
        await using var session = theStore.LightweightSession();

        var doc = new VersionedDoc { Id = Guid.NewGuid() };
        session.DeleteExpectedVersion(doc, Guid.NewGuid());

        var deletion = session.PendingChanges.Deleted.ShouldHaveSingleItem();
        deletion.Id.ShouldBe(doc.Id);
        deletion.DocumentType.ShouldBe(typeof(VersionedDoc));
    }

    [Fact]
    public async Task an_identity_map_session_forgets_the_deleted_document()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "tracked" };
        await persist(doc);

        await using var tracked = theStore.IdentitySession();
        var loaded = (await tracked.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull();

        tracked.DeleteExpectedVersion(loaded, loaded.Version);
        await tracked.SaveChangesAsync(Token);

        (await tracked.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldBeNull();
    }
}
