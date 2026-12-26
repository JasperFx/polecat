using Polecat.Tests.Harness;
using Shouldly;
using Weasel.Core;

namespace Polecat.Tests.BulkInsert;

/// <summary>
///     marten#6441: Marten grouped a mixed bulk insert by runtime type and created one temporary table per
///     group, named for the hierarchy's table, so two sub-classes of one hierarchy collided in every mode but
///     <see cref="BulkInsertMode.InsertsOnly" />. Polecat writes a MERGE per document and has no temporary
///     table; this pins a mixed list in each mode.
/// </summary>
[Collection("integration")]
public class bulk_insert_sub_classes_of_one_hierarchy_in_every_mode : IntegrationContext
{
    public bulk_insert_sub_classes_of_one_hierarchy_in_every_mode(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "bulk_mixed_sub_classes";
            opts.Schema.For<BulkPerson>()
                .AddSubClass<BulkEmployee>()
                .AddSubClass<BulkContractor>();
        });
    }

    [Theory]
    [InlineData(BulkInsertMode.InsertsOnly)]
    [InlineData(BulkInsertMode.IgnoreDuplicates)]
    [InlineData(BulkInsertMode.OverwriteExisting)]
    public async Task both_sub_classes_are_stored(BulkInsertMode mode)
    {
        var employee = new BulkEmployee { Id = Guid.NewGuid(), Name = "Emp", Department = "Eng" };
        var contractor = new BulkContractor { Id = Guid.NewGuid(), Name = "Con", Agency = "Acme" };

        await theStore.Advanced.BulkInsertAsync(new BulkPerson[] { employee, contractor }, mode,
            token: TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<BulkEmployee>(employee.Id, TestContext.Current.CancellationToken))!.Department
            .ShouldBe("Eng");
        (await query.LoadAsync<BulkContractor>(contractor.Id, TestContext.Current.CancellationToken))!.Agency
            .ShouldBe("Acme");
    }

    [Fact]
    public async Task both_sub_classes_are_stored_through_the_version_checked_overwrite()
    {
        var employee = new BulkEmployee { Id = Guid.NewGuid(), Name = "Emp", Department = "Eng" };
        var contractor = new BulkContractor { Id = Guid.NewGuid(), Name = "Con", Agency = "Acme" };

        await theStore.Advanced.BulkInsertWithVersionAsync(
            new (BulkPerson, long)[] { (employee, 0L), (contractor, 0L) }, TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<BulkEmployee>(employee.Id, TestContext.Current.CancellationToken)).ShouldNotBeNull();
        (await query.LoadAsync<BulkContractor>(contractor.Id, TestContext.Current.CancellationToken)).ShouldNotBeNull();
    }
}
