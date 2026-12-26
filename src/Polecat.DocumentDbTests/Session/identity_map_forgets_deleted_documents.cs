using Polecat.Attributes;
using Polecat.Tests.Harness;
using Polecat.Tests.StrongTypedId;
using Polecat.Tests.Versioning;

namespace Polecat.Tests.Session;

public class IdentityDeleteGuidDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
}

public class IdentityDeleteStringDoc
{
    public string Id { get; set; } = "";
    public string Name { get; set; } = "";
}

public class IdentityDeleteIntDoc
{
    public int Id { get; set; }
    public string Name { get; set; } = "";
}

public class IdentityDeleteLongDoc
{
    public long Id { get; set; }
    public string Name { get; set; } = "";
}

[SoftDeleted]
public class IdentityDeleteSoftDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
}

public class IdentityDeleteConjoinedDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
}

/// <summary>
///     An identity-map session forgets a document it deletes, as Marten's does (its <c>Delete</c> ejects the document)
///     and as Polecat's own <c>DeleteExpectedVersion</c> already did. Before, <c>Delete</c> and <c>HardDelete</c> left
///     the instance in the identity map, so a <c>LoadAsync</c> after the delete was saved still handed back the deleted
///     document from memory. Fisher has the same question open as fisher#809.
/// </summary>
[Collection("integration")]
public class identity_map_forgets_deleted_documents : IntegrationContext
{
    public identity_map_forgets_deleted_documents(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "identity_map_deletes";
            opts.Schema.For<IdentityDeleteConjoinedDoc>().MultiTenanted();
            opts.Schema.For<ConjoinedVersionedDoc>().MultiTenanted();
        });
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private async Task persist(params object[] documents)
    {
        await using var session = theStore.LightweightSession();
        session.StoreObjects(documents);
        await session.SaveChangesAsync(Token);
    }

    private async Task persistFor(string tenantId, params object[] documents)
    {
        await using var session = theStore.LightweightSession(tenantId);
        session.StoreObjects(documents);
        await session.SaveChangesAsync(Token);
    }

    [Fact]
    public async Task delete_by_document()
    {
        var doc = new IdentityDeleteGuidDoc { Id = Guid.NewGuid(), Name = "by document" };
        await persist(doc);

        await using var session = theStore.IdentitySession();
        var loaded = (await session.LoadAsync<IdentityDeleteGuidDoc>(doc.Id, Token)).ShouldNotBeNull();

        session.Delete(loaded);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteGuidDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task delete_by_guid_id()
    {
        var doc = new IdentityDeleteGuidDoc { Id = Guid.NewGuid(), Name = "by guid" };
        await persist(doc);

        await using var session = theStore.IdentitySession();
        (await session.LoadAsync<IdentityDeleteGuidDoc>(doc.Id, Token)).ShouldNotBeNull();

        session.Delete<IdentityDeleteGuidDoc>(doc.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteGuidDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task delete_by_string_id()
    {
        var doc = new IdentityDeleteStringDoc { Id = "string-" + Guid.NewGuid(), Name = "by string" };
        await persist(doc);

        await using var session = theStore.IdentitySession();
        (await session.LoadAsync<IdentityDeleteStringDoc>(doc.Id, Token)).ShouldNotBeNull();

        session.Delete<IdentityDeleteStringDoc>(doc.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteStringDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task delete_by_int_id()
    {
        var doc = new IdentityDeleteIntDoc { Id = Random.Shared.Next(1, int.MaxValue), Name = "by int" };
        await persist(doc);

        await using var session = theStore.IdentitySession();
        (await session.LoadAsync<IdentityDeleteIntDoc>(doc.Id, Token)).ShouldNotBeNull();

        session.Delete<IdentityDeleteIntDoc>(doc.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteIntDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task delete_by_long_id()
    {
        var doc = new IdentityDeleteLongDoc { Id = Random.Shared.NextInt64(1, long.MaxValue), Name = "by long" };
        await persist(doc);

        await using var session = theStore.IdentitySession();
        (await session.LoadAsync<IdentityDeleteLongDoc>(doc.Id, Token)).ShouldNotBeNull();

        session.Delete<IdentityDeleteLongDoc>(doc.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteLongDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task delete_a_long_keyed_document_by_an_int_id()
    {
        var doc = new IdentityDeleteLongDoc { Id = Random.Shared.Next(1, int.MaxValue), Name = "long by int" };
        await persist(doc);

        await using var session = theStore.IdentitySession();
        (await session.LoadAsync<IdentityDeleteLongDoc>(doc.Id, Token)).ShouldNotBeNull();

        session.Delete<IdentityDeleteLongDoc>((int)doc.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteLongDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task soft_delete_by_document_and_by_id()
    {
        var first = new IdentityDeleteSoftDoc { Id = Guid.NewGuid(), Name = "soft by document" };
        var second = new IdentityDeleteSoftDoc { Id = Guid.NewGuid(), Name = "soft by id" };
        await persist(first, second);

        await using var session = theStore.IdentitySession();
        var loaded = (await session.LoadAsync<IdentityDeleteSoftDoc>(first.Id, Token)).ShouldNotBeNull();
        (await session.LoadAsync<IdentityDeleteSoftDoc>(second.Id, Token)).ShouldNotBeNull();

        session.Delete(loaded);
        session.Delete<IdentityDeleteSoftDoc>(second.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteSoftDoc>(first.Id, Token)).ShouldBeNull();
        (await session.LoadAsync<IdentityDeleteSoftDoc>(second.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task hard_delete_by_document_and_by_id()
    {
        var first = new IdentityDeleteSoftDoc { Id = Guid.NewGuid(), Name = "hard by document" };
        var second = new IdentityDeleteSoftDoc { Id = Guid.NewGuid(), Name = "hard by id" };
        await persist(first, second);

        await using var session = theStore.IdentitySession();
        var loaded = (await session.LoadAsync<IdentityDeleteSoftDoc>(first.Id, Token)).ShouldNotBeNull();
        (await session.LoadAsync<IdentityDeleteSoftDoc>(second.Id, Token)).ShouldNotBeNull();

        session.HardDelete(loaded);
        session.HardDelete<IdentityDeleteSoftDoc>(second.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteSoftDoc>(first.Id, Token)).ShouldBeNull();
        (await session.LoadAsync<IdentityDeleteSoftDoc>(second.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task a_strong_typed_id_by_document_and_by_its_inner_value()
    {
        var first = new Ticket { Id = new TicketId(Guid.NewGuid()), Name = "wrapped by document" };
        var second = new Ticket { Id = new TicketId(Guid.NewGuid()), Name = "wrapped by inner value" };
        await persist(first, second);

        await using var session = theStore.IdentitySession();
        var loaded = (await session.LoadAsync<Ticket>(first.Id, Token)).ShouldNotBeNull();
        (await session.LoadAsync<Ticket>(second.Id, Token)).ShouldNotBeNull();

        session.Delete(loaded);
        session.Delete<Ticket>(second.Id.Value);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<Ticket>(first.Id, Token)).ShouldBeNull();
        (await session.LoadAsync<Ticket>(second.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task a_tenant_view_of_a_conjoined_type_by_document_and_by_id()
    {
        var first = new IdentityDeleteConjoinedDoc { Id = Guid.NewGuid(), Name = "red by document" };
        var second = new IdentityDeleteConjoinedDoc { Id = Guid.NewGuid(), Name = "red by id" };
        await persistFor("red", first, second);

        await using var session = theStore.IdentitySession();
        var red = session.ForTenant("red");
        var loaded = (await red.LoadAsync<IdentityDeleteConjoinedDoc>(first.Id, Token)).ShouldNotBeNull();
        (await red.LoadAsync<IdentityDeleteConjoinedDoc>(second.Id, Token)).ShouldNotBeNull();

        red.Delete(loaded);
        red.Delete<IdentityDeleteConjoinedDoc>(second.Id);
        await session.SaveChangesAsync(Token);

        (await red.LoadAsync<IdentityDeleteConjoinedDoc>(first.Id, Token)).ShouldBeNull();
        (await red.LoadAsync<IdentityDeleteConjoinedDoc>(second.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task a_tenant_view_of_a_conjoined_type_by_expected_version()
    {
        var doc = new ConjoinedVersionedDoc { Id = Guid.NewGuid(), Name = "red at a version" };
        await persistFor("red", doc);

        await using var session = theStore.IdentitySession();
        var red = session.ForTenant("red");
        var loaded = (await red.LoadAsync<ConjoinedVersionedDoc>(doc.Id, Token)).ShouldNotBeNull();

        red.DeleteExpectedVersion(loaded, loaded.Version);
        await session.SaveChangesAsync(Token);

        (await red.LoadAsync<ConjoinedVersionedDoc>(doc.Id, Token)).ShouldBeNull();
    }

    [Fact]
    public async Task a_tenant_view_delete_leaves_another_tenants_document_with_the_same_id_alone()
    {
        var id = Guid.NewGuid();
        await persistFor("red", new IdentityDeleteConjoinedDoc { Id = id, Name = "red" });
        await persistFor("blue", new IdentityDeleteConjoinedDoc { Id = id, Name = "blue" });

        await using var session = theStore.IdentitySession();
        var red = session.ForTenant("red");
        var blue = session.ForTenant("blue");
        (await red.LoadAsync<IdentityDeleteConjoinedDoc>(id, Token)).ShouldNotBeNull();
        var blueDoc = (await blue.LoadAsync<IdentityDeleteConjoinedDoc>(id, Token)).ShouldNotBeNull();

        red.Delete<IdentityDeleteConjoinedDoc>(id);
        await session.SaveChangesAsync(Token);

        (await red.LoadAsync<IdentityDeleteConjoinedDoc>(id, Token)).ShouldBeNull();
        (await blue.LoadAsync<IdentityDeleteConjoinedDoc>(id, Token)).ShouldBeSameAs(blueDoc);
    }
}

/// <summary>
///     With no conjoined type in the store, a <c>ForTenant</c> view shares the parent session's identity state, so a
///     delete through the view has to evict the document the parent holds as well.
/// </summary>
[Collection("integration")]
public class identity_map_forgets_documents_deleted_through_a_shared_tenant_view : IntegrationContext
{
    public identity_map_forgets_documents_deleted_through_a_shared_tenant_view(DefaultStoreFixture fixture)
        : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "identity_map_shared_view_deletes"; });
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task the_parent_session_forgets_what_the_view_deleted()
    {
        var first = new IdentityDeleteGuidDoc { Id = Guid.NewGuid(), Name = "view by document" };
        var second = new IdentityDeleteGuidDoc { Id = Guid.NewGuid(), Name = "view by id" };
        await using (var writer = theStore.LightweightSession())
        {
            writer.Store(first, second);
            await writer.SaveChangesAsync(Token);
        }

        await using var session = theStore.IdentitySession();
        var loaded = (await session.LoadAsync<IdentityDeleteGuidDoc>(first.Id, Token)).ShouldNotBeNull();
        (await session.LoadAsync<IdentityDeleteGuidDoc>(second.Id, Token)).ShouldNotBeNull();

        var view = session.ForTenant("red");
        view.Delete(loaded);
        view.Delete<IdentityDeleteGuidDoc>(second.Id);
        await session.SaveChangesAsync(Token);

        (await session.LoadAsync<IdentityDeleteGuidDoc>(first.Id, Token)).ShouldBeNull();
        (await session.LoadAsync<IdentityDeleteGuidDoc>(second.Id, Token)).ShouldBeNull();
    }
}
