using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class collection_querying : OneOffConfigurationsContext
{
    private async Task StoreSeedDataAsync()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Alice",
            Tags = ["csharp", "dotnet", "sql"],
            Numbers = [1, 2, 3]
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Bob",
            Tags = ["python", "sql"],
            Numbers = [4, 5]
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Charlie",
            Tags = [],
            Numbers = []
        });
        await session.SaveChangesAsync();
    }

    [Fact]
    public async Task list_contains_member()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var names = new List<string> { "Alice", "Charlie" };
        var results = await query.Query<LinqTarget>()
            .Where(x => names.Contains(x.Name!))
            .OrderBy(x => x.Name)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(2);
        results[0].Name.ShouldBe("Alice");
        results[1].Name.ShouldBe("Charlie");
    }

    [Fact]
    public async Task enumerable_contains_member()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var names = new[] { "Bob" };
        var results = await query.Query<LinqTarget>()
            .Where(x => names.Contains(x.Name!))
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(1);
        results[0].Name.ShouldBe("Bob");
    }

    [Fact]
    public async Task is_empty_collection()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.Tags.IsEmpty())
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(1);
        results[0].Name.ShouldBe("Charlie");
    }

    // marten#6382: a captured set is as ordinary a source as a list; HashSet<T>.Contains used to be refused
    [Fact]
    public async Task set_contains_member()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var names = new HashSet<string> { "Alice", "Charlie" };
        ISet<string> asSet = names;
        IReadOnlySet<string> asReadOnlySet = names;

        (await query.Query<LinqTarget>().Where(x => names.Contains(x.Name!)).OrderBy(x => x.Name)
            .Select(x => x.Name).ToListAsync(TestContext.Current.CancellationToken)).ShouldBe(["Alice", "Charlie"]);
        (await query.Query<LinqTarget>().Where(x => asSet.Contains(x.Name!))
            .CountAsync(TestContext.Current.CancellationToken)).ShouldBe(2);
        (await query.Query<LinqTarget>().Where(x => !asReadOnlySet.Contains(x.Name!)).Select(x => x.Name)
            .ToListAsync(TestContext.Current.CancellationToken)).ShouldBe(["Bob"]);
    }

    public class SetMemberDoc
    {
        public Guid Id { get; set; }
        public HashSet<string> Tags { get; set; } = new();
    }

    // A set the document holds is stored as a JSON array, so its Contains reads the array like a list's
    [Fact]
    public async Task set_member_contains_value()
    {
        ConfigureStore(_ => { });
        var match = new SetMemberDoc { Id = Guid.NewGuid(), Tags = ["a", "b"] };
        await using (var session = theStore.LightweightSession())
        {
            session.Store(match, new SetMemberDoc { Id = Guid.NewGuid(), Tags = ["c"] });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using var query = theStore.QuerySession();
        (await query.Query<SetMemberDoc>().Where(x => x.Tags.Contains("b"))
            .ToListAsync(TestContext.Current.CancellationToken)).Select(x => x.Id).ShouldBe([match.Id]);
    }
}
