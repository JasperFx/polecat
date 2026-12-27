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
/// <remarks>
///     #1283 (jasperfx#1503): the contract (the write only at the expected version, refusals, rollback, soft deletes,
///     revisions on equality, tenant scope, a revisioned write beside it) is <c>GuidOptimisticConcurrencyCompliance</c>'s and
///     <c>NumericRevisionCompliance</c>'s now. What stays here is Polecat's own: the overloads by identity type, the default
///     interface bodies, the full-text trigger, pending changes and the identity map.
/// </remarks>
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

    // The documented usage (sample_polecat_delete_expected_version)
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
    public async Task delete_expected_revision_on_a_guid_versioned_type_throws()
    {
        await using var session = theStore.LightweightSession();
        var ex = Should.Throw<InvalidOperationException>(() =>
            session.DeleteExpectedRevision(new VersionedDoc { Id = Guid.NewGuid() }, 1));
        ex.Message.ShouldContain("DeleteExpectedRevision");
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
