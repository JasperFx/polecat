using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class ordering_and_paging : OneOffConfigurationsContext
{
    private async Task StoreSeedDataAsync()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Charlie", Age = 30, Score = 7.0 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Alice", Age = 25, Score = 9.0 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Bob", Age = 35, Score = 8.0 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Diana", Age = 28, Score = 9.0 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Eve", Age = 22, Score = 6.0 });
        await session.SaveChangesAsync();
    }

    [Fact]
    public async Task skip()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .OrderBy(x => x.Name)
            .Skip(2)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);
        results[0].Name.ShouldBe("Charlie");
        results[1].Name.ShouldBe("Diana");
        results[2].Name.ShouldBe("Eve");
    }

}
