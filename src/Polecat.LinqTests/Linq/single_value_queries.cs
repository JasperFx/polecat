using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class single_value_queries : OneOffConfigurationsContext
{
    private async Task StoreSeedDataAsync()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Alice", Age = 25, Score = 9.0, BigNumber = 100 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Bob", Age = 35, Score = 8.0, BigNumber = 200 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Charlie", Age = 30, Score = 7.0, BigNumber = 300 });
        await session.SaveChangesAsync();
    }

    [Fact]
    public async Task sum_async_long()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var result = await query.Query<LinqTarget>()
            .SumAsync(x => x.BigNumber, TestContext.Current.CancellationToken);

        result.ShouldBe(600L); // 100 + 200 + 300
    }

}
