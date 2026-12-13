using JasperFx;
using Polecat.Storage;
using Polecat.TestUtils;

namespace Polecat.Tests.MultiTenancy;

public class ExistingTableTenantDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

public class ExistingTableTenantDatabases() : ForTenantDatabases("etf");

/// <summary>
///     #1204: under a database per tenant, <see cref="PolecatDatabase.ExistingTableForAsync" /> answers for the tenant
///     database it is asked on, reached through the tenancy as Marten's <c>store.Storage.FindOrCreateDatabase(tenantId)</c>
///     reaches it, and never creates the table in a database that does not have it.
/// </summary>
public class existing_table_for_tenant_databases_tests(ExistingTableTenantDatabases databases)
    : IClassFixture<ExistingTableTenantDatabases>
{
    private const string TenantA = "etf_tenant_a";
    private const string TenantB = "etf_tenant_b";
    private const string Schema = "existing_table_for";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task each_tenant_database_answers_for_its_own_table()
    {
        await using var store = DocumentStore.For(opts =>
        {
            opts.DatabaseSchemaName = Schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.MultiTenantedDatabases(tenancy =>
            {
                tenancy.AddTenant(TenantA, ConnectionSource.ConnectionStringFor(databases.DbA));
                tenancy.AddTenant(TenantB, ConnectionSource.ConnectionStringFor(databases.DbB));
            });
        });

        // Only tenant A ever writes one, so only its database gets the table
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = TenantA }))
        {
            session.Store(new ExistingTableTenantDoc { Id = Guid.NewGuid(), Name = "a" });
            await session.SaveChangesAsync(Ct);
        }

        var databaseA = await store.Options.Tenancy!.FindDatabaseAsync(TenantA, Ct);
        var databaseB = await store.Options.Tenancy!.FindDatabaseAsync(TenantB, Ct);
        databaseA.ShouldNotBeNull();
        databaseB.ShouldNotBeNull();

        var tableA = await databaseA.ExistingTableForAsync(typeof(ExistingTableTenantDoc), Ct);
        tableA.ShouldNotBeNull();
        tableA.Schema.ShouldBe(Schema);
        tableA.Name.ShouldBe("pc_doc_existingtabletenantdoc");

        (await databaseB.ExistingTableForAsync(typeof(ExistingTableTenantDoc), Ct)).ShouldBeNull();

        // Asking tenant B's database did not create the table there
        (await store.Options.Tenancy.GetDatabase(TenantB)
            .ExistingTableForAsync(typeof(ExistingTableTenantDoc), Ct)).ShouldBeNull();
    }
}
