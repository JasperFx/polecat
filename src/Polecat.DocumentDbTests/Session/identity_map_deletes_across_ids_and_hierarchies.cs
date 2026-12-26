using JasperFx;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Session;

public record struct EjectedInvoiceId(Guid Value);

public class EjectedInvoice
{
    public EjectedInvoiceId Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

public class EjectedPlace
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

public class EjectedMuseum : EjectedPlace
{
    public string Curator { get; set; } = string.Empty;
}

/// <summary>
///     The corners of an identity-map session forgetting a document it deletes that
///     <c>identity_map_forgets_deleted_documents</c> leaves open: a document of a hierarchy, loaded as both
///     the root and the sub-class it is; <c>Eject</c> of a strong-typed id; a new document stored under a
///     deleted id; and a save that fails, which behaves as Marten's does. Run against a single-tenanted
///     store, where a tenant view shares its parent's identity map, and a conjoined one, where it keeps its own.
/// </summary>
public abstract class identity_map_deletes_across_ids_and_hierarchies : OneOffConfigurationsContext
{
    protected const string Tenant = "red";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>
    ///     The tenant the identity session is opened for, in the facts that do not go through a tenant view
    ///     (those seed under <see cref="Tenant" /> and open the session for the default tenant).
    /// </summary>
    protected abstract string SeedTenant { get; }

    private async Task<VersionedDoc> SeedAsync(string tenantId)
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "tracked" };
        await using var session = theStore.LightweightSession(tenantId);
        session.Store(doc);
        await session.SaveChangesAsync(Ct);
        return doc;
    }

    private async Task<EjectedInvoice> SeedInvoiceAsync(string tenantId)
    {
        var invoice = new EjectedInvoice { Id = new EjectedInvoiceId(Guid.NewGuid()), Name = "tracked" };
        await using var session = theStore.LightweightSession(tenantId);
        session.Store(invoice);
        await session.SaveChangesAsync(Ct);
        return invoice;
    }

    public static TheoryData<string> Deletions => new()
    {
        "Delete(document)", "Delete(id)", "HardDelete(document)", "HardDelete(id)"
    };

    private static void Remove<T>(IDocumentOperations operations, string deletion, T document, Guid id)
        where T : notnull
    {
        switch (deletion)
        {
            case "Delete(document)": operations.Delete(document); break;
            case "Delete(id)": operations.Delete<T>(id); break;
            case "HardDelete(document)": operations.HardDelete(document); break;
            case "HardDelete(id)": operations.HardDelete<T>(id); break;
            default: throw new ArgumentOutOfRangeException(nameof(deletion), deletion, null);
        }
    }

    [Theory]
    [MemberData(nameof(Deletions))]
    public async Task a_tenant_view_can_store_a_new_document_under_an_id_it_deleted(string deletion)
    {
        var doc = await SeedAsync(Tenant);

        await using var tracked = theStore.IdentitySession();
        var tenant = tracked.ForTenant(Tenant);
        var loaded = await tenant.LoadAsync<VersionedDoc>(doc.Id, Ct);
        loaded.ShouldNotBeNull();

        Remove(tenant, deletion, loaded, loaded.Id);
        await tracked.SaveChangesAsync(Ct);

        tenant.Store(new VersionedDoc { Id = doc.Id, Name = "reborn" });
        await tracked.SaveChangesAsync(Ct);

        await using var query = theStore.QuerySession(Tenant);
        (await query.LoadAsync<VersionedDoc>(doc.Id, Ct))!.Name.ShouldBe("reborn");
    }

    public static TheoryData<string, bool> HierarchyDeletions()
    {
        var data = new TheoryData<string, bool>();
        foreach (var deletion in Deletions)
        {
            data.Add((string)deletion.Data, false);
            data.Add((string)deletion.Data, true);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(HierarchyDeletions))]
    public async Task a_sub_class_document_is_ejected_under_every_type_of_its_hierarchy(string deletion,
        bool throughSubClass)
    {
        var museum = new EjectedMuseum { Id = Guid.NewGuid(), Name = "tracked", Curator = "c" };
        await using (var session = theStore.LightweightSession(SeedTenant))
        {
            session.Store(museum);
            await session.SaveChangesAsync(Ct);
        }

        await using var tracked = theStore.IdentitySession(new SessionOptions { TenantId = SeedTenant });
        var asPlace = await tracked.LoadAsync<EjectedPlace>(museum.Id, Ct);
        var asMuseum = await tracked.LoadAsync<EjectedMuseum>(museum.Id, Ct);
        asPlace.ShouldBeOfType<EjectedMuseum>();
        asMuseum.ShouldNotBeNull();

        if (throughSubClass) Remove(tracked, deletion, asMuseum, museum.Id);
        else Remove(tracked, deletion, asPlace, museum.Id);

        await tracked.SaveChangesAsync(Ct);

        (await tracked.LoadAsync<EjectedPlace>(museum.Id, Ct)).ShouldBeNull();
        (await tracked.LoadAsync<EjectedMuseum>(museum.Id, Ct)).ShouldBeNull();
    }

    [Fact]
    public async Task eject_of_a_loaded_strong_typed_document_drops_it_from_the_identity_map()
    {
        var invoice = await SeedInvoiceAsync(SeedTenant);

        await using var tracked = theStore.IdentitySession(new SessionOptions { TenantId = SeedTenant });
        var loaded = await tracked.LoadAsync<EjectedInvoice>(invoice.Id.Value, Ct);
        loaded.ShouldNotBeNull();

        tracked.Eject(loaded);

        var reread = await tracked.LoadAsync<EjectedInvoice>(invoice.Id.Value, Ct);
        reread.ShouldNotBeNull();
        reread.ShouldNotBeSameAs(loaded);
    }

    [Theory]
    [MemberData(nameof(Deletions))]
    public async Task the_deleted_ids_tracked_version_does_not_guard_a_new_document_under_that_id(string deletion)
    {
        var doc = await SeedAsync(SeedTenant);

        await using var tracked = theStore.IdentitySession(new SessionOptions { TenantId = SeedTenant });
        var loaded = await tracked.LoadAsync<VersionedDoc>(doc.Id, Ct);
        loaded.ShouldNotBeNull();

        Remove(tracked, deletion, loaded, loaded.Id);
        await tracked.SaveChangesAsync(Ct);

        // The version the session tracked for the old row must not be expected of a row that is gone.
        tracked.Store(new VersionedDoc { Id = doc.Id, Name = "reborn" });
        await tracked.SaveChangesAsync(Ct);

        await using var query = theStore.QuerySession(SeedTenant);
        (await query.LoadAsync<VersionedDoc>(doc.Id, Ct))!.Name.ShouldBe("reborn");
    }

    /// <summary>
    ///     Marten ejects when the deletion is queued and resets its unit of work only after a commit, so a save
    ///     that fails leaves the document ejected and the deletion queued: the next load reads the row the
    ///     rollback kept, and a later successful save carries the deletion out.
    /// </summary>
    [Theory]
    [MemberData(nameof(Deletions))]
    public async Task a_failed_save_leaves_the_document_ejected_and_the_deletion_queued(string deletion)
    {
        var doc = await SeedAsync(SeedTenant);
        var other = await SeedAsync(SeedTenant);

        await using var tracked = theStore.IdentitySession(new SessionOptions { TenantId = SeedTenant });
        var loaded = await tracked.LoadAsync<VersionedDoc>(doc.Id, Ct);
        loaded.ShouldNotBeNull();

        Remove(tracked, deletion, loaded, loaded.Id);

        var stale = new VersionedDoc { Id = other.Id, Name = "stale" };
        tracked.UpdateExpectedVersion(stale, Guid.NewGuid());

        await Should.ThrowAsync<ConcurrencyException>(() => tracked.SaveChangesAsync(Ct));

        tracked.PendingChanges.Deleted.Select(x => x.Id).ShouldContain(doc.Id);

        // The rollback kept the row; the session reads it rather than answering with the deleted instance.
        await using (var query = theStore.QuerySession(SeedTenant))
        {
            (await query.LoadAsync<VersionedDoc>(doc.Id, Ct)).ShouldNotBeNull();
        }

        tracked.Eject(stale);
        await tracked.SaveChangesAsync(Ct);

        (await tracked.LoadAsync<VersionedDoc>(doc.Id, Ct)).ShouldBeNull();
    }

    [Theory]
    [MemberData(nameof(Deletions))]
    public async Task after_a_failed_save_the_session_rereads_the_row_the_rollback_kept(string deletion)
    {
        var doc = await SeedAsync(SeedTenant);
        var other = await SeedAsync(SeedTenant);

        await using var tracked = theStore.IdentitySession(new SessionOptions { TenantId = SeedTenant });
        var loaded = await tracked.LoadAsync<VersionedDoc>(doc.Id, Ct);
        loaded.ShouldNotBeNull();

        Remove(tracked, deletion, loaded, loaded.Id);
        tracked.UpdateExpectedVersion(new VersionedDoc { Id = other.Id, Name = "stale" }, Guid.NewGuid());

        await Should.ThrowAsync<ConcurrencyException>(() => tracked.SaveChangesAsync(Ct));

        var reread = await tracked.LoadAsync<VersionedDoc>(doc.Id, Ct);
        reread.ShouldNotBeNull();
        reread.ShouldNotBeSameAs(loaded);
    }
}

public class identity_map_deletes_across_ids_and_hierarchies_single_tenanted : identity_map_deletes_across_ids_and_hierarchies
{
    public identity_map_deletes_across_ids_and_hierarchies_single_tenanted()
    {
        ConfigureStore(opts => opts.Schema.For<EjectedPlace>().AddSubClass<EjectedMuseum>());
    }

    protected override string SeedTenant => StorageConstants.DefaultTenantId;
}

public class identity_map_deletes_across_ids_and_hierarchies_conjoined : identity_map_deletes_across_ids_and_hierarchies
{
    public identity_map_deletes_across_ids_and_hierarchies_conjoined()
    {
        ConfigureStore(opts =>
        {
            opts.Policies.AllDocumentsAreMultiTenanted();
            opts.Schema.For<EjectedPlace>().AddSubClass<EjectedMuseum>();
        });
    }

    protected override string SeedTenant => Tenant;
}
