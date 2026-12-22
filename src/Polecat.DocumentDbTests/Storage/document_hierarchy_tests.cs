using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Storage;

// Hierarchy types
public abstract class User
{
    public Guid Id { get; set; }
    public string UserName { get; set; } = string.Empty;
}

public class AdminUser : User
{
    public string Region { get; set; } = string.Empty;
}

public class SuperUser : User
{
    public string Role { get; set; } = string.Empty;
}

[Collection("integration")]
public class document_hierarchy_tests : IntegrationContext
{
    public document_hierarchy_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    [Fact]
    public async Task sanity_check_store_without_hierarchy()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "hierarchy_sanity";
        });

        var admin = new AdminUser { Id = Guid.NewGuid(), UserName = "sanity", Region = "US" };
        theSession.Store(admin);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<AdminUser>(admin.Id, TestContext.Current.CancellationToken);
        loaded.ShouldNotBeNull();
        loaded.UserName.ShouldBe("sanity");
    }

    [Fact]
    public async Task custom_alias()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "hierarchy_alias";
            opts.Schema.For<User>()
                .AddSubClass<AdminUser>("admin")
                .AddSubClass<SuperUser>("super");
        });

        var admin = new AdminUser { Id = Guid.NewGuid(), UserName = "admin6", Region = "UK" };
        theSession.Store(admin);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<User>(admin.Id, TestContext.Current.CancellationToken);

        loaded.ShouldNotBeNull();
        loaded.ShouldBeOfType<AdminUser>();
    }

    [Fact]
    public async Task add_sub_class_hierarchy_auto_discovery()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "hierarchy_auto";
            opts.Schema.For<User>()
                .AddSubClassHierarchy();
        });

        // Clean up leftover data from previous runs
        await using (var conn = await OpenConnectionAsync())
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "IF OBJECT_ID('[hierarchy_auto].[pc_doc_user]', 'U') IS NOT NULL DELETE FROM [hierarchy_auto].[pc_doc_user]";
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var admin = new AdminUser { Id = Guid.NewGuid(), UserName = "admin7", Region = "DE" };
        var super = new SuperUser { Id = Guid.NewGuid(), UserName = "super7", Role = "Mgr" };
        theSession.Store(admin);
        theSession.Store(super);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var all = await query.Query<User>().ToListAsync(TestContext.Current.CancellationToken);

        all.Count.ShouldBe(2);
        all.ShouldContain(u => u is AdminUser);
        all.ShouldContain(u => u is SuperUser && u.Id == super.Id);
    }

}
