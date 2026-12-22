using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class basic_where_queries : OneOffConfigurationsContext
{
    private async Task StoreSeedDataAsync()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Han", Age = 35, IsActive = true,
            Color = TargetColor.Red, Price = 100.50m, Score = 9.5, BigNumber = 1_000_000,
            Address = new Address { Street = "123 Main", City = "Coruscant", State = "Core" }
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Luke", Age = 25, IsActive = true,
            Color = TargetColor.Green, Price = 200.75m, Score = 8.0, BigNumber = 2_000_000,
            Address = new Address { Street = "456 Farm", City = "Tatooine", State = "Outer Rim" }
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Leia", Age = 25, IsActive = false,
            Color = TargetColor.Blue, Price = 300.00m, Score = 9.0, BigNumber = 3_000_000,
            Address = new Address { Street = "789 Palace", City = "Alderaan", State = "Core" }
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = null, Age = 900, IsActive = true,
            Color = TargetColor.Green, Price = 0m, Score = 10.0, BigNumber = 900_000_000
        });
        await session.SaveChangesAsync();
    }

    [Fact]
    public async Task where_string_not_equals()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.Name != "Han")
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(2); // Luke and Leia (null name excluded by JSON_VALUE != comparison)
    }

    [Fact]
    public async Task where_boolean_false()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => !x.IsActive)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(1); // Leia
        results[0].Name.ShouldBe("Leia");
    }

    [Fact]
    public async Task where_boolean_equals_true()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.IsActive == true)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);
    }

    [Fact]
    public async Task where_boolean_equals_false()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.IsActive == false)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(1);
        results[0].Name.ShouldBe("Leia");
    }

    [Fact]
    public async Task where_null_check()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.Name == null)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(1);
        results[0].Age.ShouldBe(900);
    }

    [Fact]
    public async Task where_not_null_check()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.Name != null)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);
    }

    [Fact]
    public async Task where_by_guid_id()
    {
        ConfigureStore(_ => { });

        var id = Guid.NewGuid();
        await using var session = theStore.LightweightSession();
        session.Store(new LinqTarget { Id = id, Name = "Specific", Age = 42 });
        session.Store(new LinqTarget { Id = Guid.NewGuid(), Name = "Other", Age = 10 });
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.Id == id)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(1);
        results[0].Name.ShouldBe("Specific");
    }

    [Fact]
    public async Task query_with_no_where_returns_all()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>().ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(4);
    }

}
