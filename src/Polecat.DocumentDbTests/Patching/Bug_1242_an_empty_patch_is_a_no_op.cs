using Polecat.Patching;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Patching;

public class Bug1242Target
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public int Count { get; set; }
}

/// <summary>
///     #1242: <c>Patch&lt;T&gt;(id)</c> queues its operation when it is called, before any action is added to it. A
///     patch that never got one went to SQL Server with no text, and the save failed with "ExecuteNonQuery:
///     CommandText property has not been initialized". An empty patch now writes nothing, as it does in Marten, and
///     the rest of the save goes ahead.
/// </summary>
public class Bug_1242_an_empty_patch_is_a_no_op : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task<Bug1242Target> storeAsync()
    {
        var target = new Bug1242Target { Id = Guid.NewGuid(), Name = "original", Count = 1 };

        await using var session = theStore.LightweightSession();
        session.Store(target);
        await session.SaveChangesAsync(Ct);

        return target;
    }

    [Fact]
    public async Task an_empty_patch_by_id_alone_saves_nothing()
    {
        var target = await storeAsync();

        await using (var session = theStore.LightweightSession())
        {
            session.Patch<Bug1242Target>(target.Id);
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<Bug1242Target>(target.Id, Ct);
        loaded!.Name.ShouldBe("original");
        loaded.Count.ShouldBe(1);
    }

    [Fact]
    public async Task an_empty_patch_by_filter_alone_saves_nothing()
    {
        var target = await storeAsync();

        await using (var session = theStore.LightweightSession())
        {
            session.Patch<Bug1242Target>(x => x.Name == "original");
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<Bug1242Target>(target.Id, Ct))!.Name.ShouldBe("original");
    }

    [Fact]
    public async Task an_empty_patch_beside_other_work_leaves_that_work_to_save()
    {
        var target = await storeAsync();
        var other = new Bug1242Target { Id = Guid.NewGuid(), Name = "other" };

        await using (var session = theStore.LightweightSession())
        {
            session.Patch<Bug1242Target>(target.Id);
            session.Store(other);
            session.Patch<Bug1242Target>(target.Id).Set(x => x.Count, 5);
            session.Patch<Bug1242Target>(Guid.NewGuid());
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<Bug1242Target>(target.Id, Ct))!.Count.ShouldBe(5);
        (await query.LoadAsync<Bug1242Target>(other.Id, Ct))!.Name.ShouldBe("other");
    }
}
