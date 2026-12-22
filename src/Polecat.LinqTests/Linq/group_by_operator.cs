using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class group_by_operator : OneOffConfigurationsContext
{
    private async Task StoreSeedDataAsync()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Alpha", Age = 10, Color = TargetColor.Blue, Score = 1.5 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Alpha", Age = 20, Color = TargetColor.Blue, Score = 2.5 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Beta", Age = 30, Color = TargetColor.Green, Score = 3.5 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Beta", Age = 40, Color = TargetColor.Green, Score = 4.5 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Gamma", Age = 50, Color = TargetColor.Green, Score = 5.5 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Gamma", Age = 60, Color = TargetColor.Red, Score = 6.5 });
        await session.SaveChangesAsync();
    }

    #region sample_polecat_group_by_simple_key_with_count

    [Fact]
    public async Task group_by_simple_key_with_count()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .GroupBy(x => x.Color)
            .Select(g => new { Color = g.Key, Count = g.Count() })
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);
        results.Single(x => x.Color == TargetColor.Blue).Count.ShouldBe(2);
        results.Single(x => x.Color == TargetColor.Green).Count.ShouldBe(3);
        results.Single(x => x.Color == TargetColor.Red).Count.ShouldBe(1);
    }

    #endregion
}
