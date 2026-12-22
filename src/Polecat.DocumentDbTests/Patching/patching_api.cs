using Polecat.Patching;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.Patching;

[Collection("integration")]
public class patching_api : IntegrationContext
{
    public patching_api(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "patching"; });
    }

    // ---- Set operations ----

    // ---- Duplicate operations ----

    [Fact]
    public async Task duplicate_complex_element_to_multiple_fields()
    {
        var target = Target.Random(withChildren: true);
        target.Inner2 = null; // Inner3 is not null, so we can verify both are updated
        theSession.Store(target);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        theSession.Patch<Target>(target.Id)
            .Duplicate(t => t.Inner, t => t.Inner2, t => t.Inner3);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var result = await query.LoadAsync<Target>(target.Id, TestContext.Current.CancellationToken);
        result!.Inner.ShouldBeEquivalentTo(target.Inner);
        result.Inner2.ShouldBeEquivalentTo(target.Inner);
        result.Inner3.ShouldBeEquivalentTo(target.Inner);
    }

    // ---- Increment operations ----

    // ---- Append operations ----

    // ---- Insert operations ----

    // ---- Rename operations ----

    // ---- Remove operations ----

    // ---- Delete operations ----

    // ---- Chaining operations ----

    // ---- Patch and Load ----

}
