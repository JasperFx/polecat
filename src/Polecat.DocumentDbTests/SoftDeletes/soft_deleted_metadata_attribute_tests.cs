using Polecat.Attributes;
using Polecat.Linq;
using Polecat.Linq.SoftDeletes;
using Polecat.Storage;
using Polecat.Tests.Harness;

namespace Polecat.Tests.SoftDeletes;

[SoftDeleted]
public class SoftDeletedMetadataDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;

    // #1193: the name Marten 10 gave this attribute (marten#6194)
    [SoftDeletedMetadata] public bool Removed { get; set; }
}

[SoftDeleted]
public class IsSoftDeletedMetadataDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;

    // The older name, which still works
    [IsSoftDeletedMetadata] public bool Removed { get; set; }
}

[SoftDeleted]
public class SoftDeletedMetadataFieldDoc
{
    public Guid Id { get; set; }
    public string Name = string.Empty;

    [SoftDeletedMetadata] public bool Removed;
}

/// <summary>
///     #1193: <c>[SoftDeletedMetadata]</c> and <c>[IsSoftDeletedMetadata]</c> are one attribute under two names.
///     Both map the <c>is_deleted</c> flag onto the member they mark, on a property or a field.
/// </summary>
[Collection("integration")]
public class soft_deleted_metadata_attribute_tests : IntegrationContext
{
    public soft_deleted_metadata_attribute_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "soft_deleted_metadata_attr";
            opts.Schema.For<SoftDeletedMetadataDoc>();
            opts.Schema.For<IsSoftDeletedMetadataDoc>();
            opts.Schema.For<SoftDeletedMetadataFieldDoc>();
        });
    }

    [Theory]
    [InlineData(typeof(SoftDeletedMetadataDoc))]
    [InlineData(typeof(IsSoftDeletedMetadataDoc))]
    [InlineData(typeof(SoftDeletedMetadataFieldDoc))]
    public void either_attribute_maps_the_is_deleted_column_onto_the_member(Type documentType)
    {
        var mapping = new DocumentMapping(documentType, new StoreOptions());

        mapping.Metadata.IsSoftDeleted.Member.ShouldNotBeNull().Name.ShouldBe("Removed");
        mapping.Metadata.IsSoftDeleted.Enabled.ShouldBeTrue();
    }

    [Fact]
    public async Task soft_deleted_metadata_reads_the_flag_back()
    {
        var live = new SoftDeletedMetadataDoc { Id = Guid.NewGuid(), Name = "live" };
        var gone = new SoftDeletedMetadataDoc { Id = Guid.NewGuid(), Name = "gone" };

        var loaded = await storeDeleteAndReadBack(live, gone, x => x.Id);

        loaded[live.Id].Removed.ShouldBeFalse();
        loaded[gone.Id].Removed.ShouldBeTrue();
    }

    [Fact]
    public async Task is_soft_deleted_metadata_still_reads_the_flag_back()
    {
        var live = new IsSoftDeletedMetadataDoc { Id = Guid.NewGuid(), Name = "live" };
        var gone = new IsSoftDeletedMetadataDoc { Id = Guid.NewGuid(), Name = "gone" };

        var loaded = await storeDeleteAndReadBack(live, gone, x => x.Id);

        loaded[live.Id].Removed.ShouldBeFalse();
        loaded[gone.Id].Removed.ShouldBeTrue();
    }

    [Fact]
    public async Task soft_deleted_metadata_reads_the_flag_back_into_a_field()
    {
        var live = new SoftDeletedMetadataFieldDoc { Id = Guid.NewGuid(), Name = "live" };
        var gone = new SoftDeletedMetadataFieldDoc { Id = Guid.NewGuid(), Name = "gone" };

        var loaded = await storeDeleteAndReadBack(live, gone, x => x.Id);

        loaded[live.Id].Removed.ShouldBeFalse();
        loaded[gone.Id].Removed.ShouldBeTrue();
    }

    private async Task<Dictionary<Guid, T>> storeDeleteAndReadBack<T>(T live, T gone, Func<T, Guid> id)
        where T : notnull
    {
        var ct = TestContext.Current.CancellationToken;

        await using (var session = theStore.LightweightSession())
        {
            session.Store(live);
            session.Store(gone);
            await session.SaveChangesAsync(ct);
        }

        await using (var session = theStore.LightweightSession())
        {
            session.Delete(gone);
            await session.SaveChangesAsync(ct);
        }

        // A soft-deleted document is hidden from ordinary queries, so MaybeDeleted() is where its flag shows
        await using var query = theStore.QuerySession();
        var all = await query.Query<T>().MaybeDeleted().ToListAsync(ct);
        return all.ToDictionary(id);
    }
}
