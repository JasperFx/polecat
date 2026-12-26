using Polecat.Tests.Harness;
using Shouldly;
using Weasel.Core;

namespace Polecat.Tests.BulkInsert;

/// <summary>
///     marten#6440: a bulk overwrite of a revisioned document must take the stored revision plus one, as a
///     <c>Store</c> with no revision given does, never go back to revision 1. A row that is new starts at 1.
/// </summary>
[Collection("integration")]
public class bulk_insert_overwrite_moves_the_revision_on : IntegrationContext
{
    public bulk_insert_overwrite_moves_the_revision_on(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => opts.DatabaseSchemaName = "bulk_revision_overwrite");
    }

    private async Task<Guid> storeThreeTimesAsync()
    {
        var id = Guid.NewGuid();
        for (var i = 1; i <= 3; i++)
        {
            await using var session = theStore.LightweightSession();
            session.Store(new RevisionedDoc { Id = id, Name = $"v{i}" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<RevisionedDoc>(id, TestContext.Current.CancellationToken))!.Version.ShouldBe(3);
        return id;
    }

    [Fact]
    public async Task overwrite_existing_takes_the_stored_revision_plus_one()
    {
        var id = await storeThreeTimesAsync();
        var fresh = new RevisionedDoc { Id = Guid.NewGuid(), Name = "new" };

        await theStore.Advanced.BulkInsertAsync(new[] { new RevisionedDoc { Id = id, Name = "bulk" }, fresh },
            BulkInsertMode.OverwriteExisting, token: TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<RevisionedDoc>(id, TestContext.Current.CancellationToken);
        loaded!.Name.ShouldBe("bulk");
        loaded.Version.ShouldBe(4);

        (await query.LoadAsync<RevisionedDoc>(fresh.Id, TestContext.Current.CancellationToken))!.Version.ShouldBe(1);
    }

    [Fact]
    public async Task a_matching_version_checked_overwrite_takes_the_stored_revision_plus_one()
    {
        var id = await storeThreeTimesAsync();

        await theStore.Advanced.BulkInsertWithVersionAsync(new[] { (new RevisionedDoc { Id = id, Name = "bulk" }, 3L) },
            TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<RevisionedDoc>(id, TestContext.Current.CancellationToken);
        loaded!.Name.ShouldBe("bulk");
        loaded.Version.ShouldBe(4);
    }
}
