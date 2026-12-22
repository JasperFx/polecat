using JasperFx;
using Polecat.Attributes;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Versioning;

[SoftDeleted]
public class SoftVersionedDoc : IVersioned
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public Guid Version { get; set; }
}

public class UnversionedAssertionDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
}

public class ConjoinedVersionedDoc : IVersioned
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public Guid Version { get; set; }
}

/// <summary>
///     #1252 (port of marten#6379, marten#6093): AssertExpectedVersion / AssertExpectedRevision check a document at
///     commit without writing it, and throw <see cref="ConcurrencyException" /> on a mismatch.
/// </summary>
[Collection("integration")]
public class assert_expected_version : IntegrationContext
{
    public assert_expected_version(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "assert_expected_version";
            opts.Schema.For<ConjoinedVersionedDoc>().MultiTenanted();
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
    public async Task a_type_without_guid_concurrency_is_refused()
    {
        await using var session = theStore.LightweightSession();

        var ex = Should.Throw<InvalidOperationException>(() =>
            session.AssertExpectedVersion(new UnversionedAssertionDoc { Id = Guid.NewGuid() }, Guid.NewGuid()));
        ex.Message.ShouldContain("AssertExpectedVersion");
    }

    [Fact]
    public async Task a_type_without_numeric_revisions_is_refused()
    {
        await using var session = theStore.LightweightSession();

        var ex = Should.Throw<InvalidOperationException>(() =>
            session.AssertExpectedRevision<VersionedDoc>(Guid.NewGuid(), 1));
        ex.Message.ShouldContain("AssertExpectedRevision");
    }

    [Fact]
    public async Task a_matching_version_succeeds_without_changing_the_document()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "stable" };
        await persist(doc);

        DateTimeOffset lastModified;
        Guid version;
        await using (var query = theStore.QuerySession())
        {
            var metadata = (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull();
            version = metadata.GuidVersion!.Value;
            lastModified = metadata.LastModified;
        }

        #region sample_polecat_assert_expected_version
        await using (var session = theStore.LightweightSession())
        {
            // Fails the whole save with a ConcurrencyException if the document has moved on since
            // it was read at this version, and writes nothing to it either way
            session.AssertExpectedVersion<VersionedDoc>(doc.Id, version);

            await session.SaveChangesAsync(Token);
        }
        #endregion

        await using (var query = theStore.QuerySession())
        {
            (await query.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull().Name.ShouldBe("stable");
            var metadata = (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull();
            metadata.GuidVersion.ShouldBe(version);
            metadata.LastModified.ShouldBe(lastModified);
        }
    }

    [Fact]
    public async Task a_stale_version_throws_and_rolls_back_the_other_writes()
    {
        var guarded = new VersionedDoc { Id = Guid.NewGuid(), Name = "guarded" };
        var other = new VersionedDoc { Id = Guid.NewGuid(), Name = "other" };
        await persist(guarded, other);

        var version = await versionOf(guarded);

        await using (var session = theStore.LightweightSession())
        {
            var loaded = (await session.LoadAsync<VersionedDoc>(guarded.Id, Token)).ShouldNotBeNull();
            loaded.Name = "changed";
            session.Store(loaded);
            await session.SaveChangesAsync(Token);
        }

        await using (var session = theStore.LightweightSession())
        {
            var otherLoaded = (await session.LoadAsync<VersionedDoc>(other.Id, Token)).ShouldNotBeNull();
            session.AssertExpectedVersion<VersionedDoc>(guarded.Id, version);
            otherLoaded.Name = "should-not-stick";
            session.Store(otherLoaded);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(guarded.Id, Token)).ShouldNotBeNull().Name.ShouldBe("changed");
        (await query.LoadAsync<VersionedDoc>(other.Id, Token)).ShouldNotBeNull().Name.ShouldBe("other");
    }

    [Fact]
    public async Task a_missing_document_throws()
    {
        await using var session = theStore.LightweightSession();
        session.AssertExpectedVersion<VersionedDoc>(Guid.NewGuid(), Guid.NewGuid());
        await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
    }

    [Fact]
    public async Task the_entity_overload_checks_the_loaded_version()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "entity" };
        await persist(doc);

        await using (var session = theStore.LightweightSession())
        {
            var loaded = (await session.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull();
            session.AssertExpectedVersion(loaded, loaded.Version);
            await session.SaveChangesAsync(Token);
        }

        await using (var session = theStore.LightweightSession())
        {
            session.AssertExpectedVersion(doc, Guid.NewGuid());
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }
    }

    [Fact]
    public async Task a_matching_revision_succeeds_without_changing_the_revision()
    {
        var doc = new RevisionedDoc { Id = Guid.NewGuid(), Name = "rev" };
        await persist(doc);

        await using (var session = theStore.LightweightSession())
        {
            session.AssertExpectedRevision<RevisionedDoc>(doc.Id, 1);
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<RevisionedDoc>(doc.Id, Token)).ShouldNotBeNull().Version.ShouldBe(1);
        (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull().Version.ShouldBe(1);
    }

    [Fact]
    public async Task a_stale_revision_throws()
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
            session.AssertExpectedRevision<RevisionedDoc>(doc.Id, 1);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<RevisionedDoc>(doc.Id, Token)).ShouldNotBeNull().Name.ShouldBe("next");
    }

    [Fact]
    public async Task a_soft_deleted_document_fails_the_assertion()
    {
        var doc = new SoftVersionedDoc { Id = Guid.NewGuid(), Name = "soft" };
        await persist(doc);
        var version = await versionOf(doc);

        await using (var session = theStore.LightweightSession())
        {
            session.Delete(doc);
            await session.SaveChangesAsync(Token);
        }

        await using (var session = theStore.LightweightSession())
        {
            session.AssertExpectedVersion<SoftVersionedDoc>(doc.Id, version);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }
    }

    [Fact]
    public async Task the_check_is_scoped_to_the_tenant_under_conjoined_tenancy()
    {
        var doc = new ConjoinedVersionedDoc { Id = Guid.NewGuid(), Name = "red's" };
        await using (var session = theStore.LightweightSession("red"))
        {
            session.Store(doc);
            await session.SaveChangesAsync(Token);
        }

        Guid version;
        await using (var query = theStore.QuerySession("red"))
        {
            version = (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull().GuidVersion!.Value;
        }

        await using (var session = theStore.LightweightSession("red"))
        {
            session.AssertExpectedVersion<ConjoinedVersionedDoc>(doc.Id, version);
            await session.SaveChangesAsync(Token);
        }

        // The same id and version, asked of another tenant, names no row
        await using (var session = theStore.LightweightSession("blue"))
        {
            session.AssertExpectedVersion<ConjoinedVersionedDoc>(doc.Id, version);
            await Should.ThrowAsync<ConcurrencyException>(() => session.SaveChangesAsync(Token));
        }

        // And through a ForTenant scope, under that scope's tenant
        await using (var session = theStore.LightweightSession("blue"))
        {
            session.ForTenant("red").AssertExpectedVersion<ConjoinedVersionedDoc>(doc.Id, version);
            await session.SaveChangesAsync(Token);
        }
    }

    [Fact]
    public async Task a_batch_mixing_the_assertion_with_a_revisioned_upsert_keeps_its_result_sets_aligned()
    {
        var versioned = new VersionedDoc { Id = Guid.NewGuid(), Name = "guarded" };
        var revisioned = new RevisionedDoc { Id = Guid.NewGuid(), Name = "one" };
        await persist(versioned, revisioned);

        var version = await versionOf(versioned);

        await using (var session = theStore.LightweightSession())
        {
            session.AssertExpectedVersion<VersionedDoc>(versioned.Id, version);
            revisioned.Name = "two";
            session.UpdateRevision(revisioned, 2);
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<VersionedDoc>(versioned.Id, Token)).ShouldNotBeNull().Name.ShouldBe("guarded");
        (await query.MetadataForAsync(versioned, Token)).ShouldNotBeNull().GuidVersion.ShouldBe(version);
        (await query.LoadAsync<RevisionedDoc>(revisioned.Id, Token)).ShouldNotBeNull().Name.ShouldBe("two");
        (await query.MetadataForAsync(revisioned, Token)).ShouldNotBeNull().Version.ShouldBe(2);
    }
}
