using Polecat.Tests.Harness;

namespace Polecat.Tests.Metadata;

/// <summary>
///     #1274 (parity with marten#6417): on a conjoined table two tenants can hold the same id, so
///     <c>MetadataForAsync</c> has to read the row of the session's own tenant — or, through a
///     <c>ForTenant()</c> view, the view's tenant (#548) — and never the other tenant's. Marten
///     selected by id alone and could return the wrong tenant's version and tenant id. Polecat
///     already filters on <c>tenant_id</c>; nothing pinned it until now.
/// </summary>
public class metadata_for_async_conjoined_tenant_tests : OneOffConfigurationsContext
{
    public class TenantedDoc
    {
        public Guid Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    /// <summary>One id under tenants "a" (version 1) and "b" (version 2), so the rows differ.</summary>
    private async Task<TenantedDoc> StoreOneIdUnderTwoTenantsAsync()
    {
        ConfigureStore(opts => opts.Schema.For<TenantedDoc>().MultiTenanted());

        var id = Guid.NewGuid();
        var docA = new TenantedDoc { Id = id, Name = "from-a" };
        var docB = new TenantedDoc { Id = id, Name = "from-b" };

        await using (var sessionA = theStore.LightweightSession("a"))
        {
            sessionA.Store(docA);
            await sessionA.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var sessionB = theStore.LightweightSession("b"))
        {
            sessionB.Store(docB);
            await sessionB.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // Move tenant b's copy on, so the two rows cannot share a version.
        await using (var sessionB = theStore.LightweightSession("b"))
        {
            docB.Name = "from-b-updated";
            sessionB.Store(docB);
            await sessionB.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        return docA;
    }

    [Fact]
    public async Task metadata_for_async_returns_the_sessions_own_tenant_row()
    {
        var doc = await StoreOneIdUnderTwoTenantsAsync();

        await using (var queryA = theStore.QuerySession("a"))
        {
            var byDocument = await queryA.MetadataForAsync(doc, TestContext.Current.CancellationToken);
            byDocument.ShouldNotBeNull();
            byDocument.TenantId.ShouldBe("a");
            byDocument.Version.ShouldBe(1);

            var byId = await queryA.MetadataForAsync<TenantedDoc>(doc.Id, TestContext.Current.CancellationToken);
            byId.ShouldNotBeNull();
            byId.TenantId.ShouldBe("a");
            byId.Version.ShouldBe(1);
        }

        await using (var queryB = theStore.QuerySession("b"))
        {
            var byDocument = await queryB.MetadataForAsync(doc, TestContext.Current.CancellationToken);
            byDocument.ShouldNotBeNull();
            byDocument.TenantId.ShouldBe("b");
            byDocument.Version.ShouldBe(2);

            var byId = await queryB.MetadataForAsync<TenantedDoc>(doc.Id, TestContext.Current.CancellationToken);
            byId.ShouldNotBeNull();
            byId.TenantId.ShouldBe("b");
            byId.Version.ShouldBe(2);
        }
    }

    [Fact]
    public async Task metadata_for_async_through_for_tenant_returns_the_views_tenant_row()
    {
        var doc = await StoreOneIdUnderTwoTenantsAsync();

        // A session opened for tenant "a", reading each tenant's row through a ForTenant() view.
        await using var session = theStore.LightweightSession("a");

        var viaB = await session.ForTenant("b").MetadataForAsync(doc, TestContext.Current.CancellationToken);
        viaB.ShouldNotBeNull();
        viaB.TenantId.ShouldBe("b");
        viaB.Version.ShouldBe(2);

        var viaBById = await session.ForTenant("b")
            .MetadataForAsync<TenantedDoc>(doc.Id, TestContext.Current.CancellationToken);
        viaBById.ShouldNotBeNull();
        viaBById.TenantId.ShouldBe("b");
        viaBById.Version.ShouldBe(2);

        var viaA = await session.ForTenant("a").MetadataForAsync(doc, TestContext.Current.CancellationToken);
        viaA.ShouldNotBeNull();
        viaA.TenantId.ShouldBe("a");
        viaA.Version.ShouldBe(1);

        // And the session's own read is still its own tenant after the view read.
        var own = await session.MetadataForAsync(doc, TestContext.Current.CancellationToken);
        own.ShouldNotBeNull();
        own.TenantId.ShouldBe("a");
        own.Version.ShouldBe(1);
    }

    [Fact]
    public async Task metadata_for_async_in_a_tenant_without_the_row_returns_null()
    {
        var doc = await StoreOneIdUnderTwoTenantsAsync();

        await using var queryC = theStore.QuerySession("c");
        (await queryC.MetadataForAsync(doc, TestContext.Current.CancellationToken)).ShouldBeNull();
    }
}
