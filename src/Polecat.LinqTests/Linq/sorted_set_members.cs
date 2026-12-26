using System.Collections.Immutable;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class SortedSetMembersDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public SortedSet<string> Tags { get; set; } = new();
    public ImmutableSortedSet<string> Labels { get; set; } = ImmutableSortedSet<string>.Empty;
    public SortedSet<int> Numbers { get; set; } = new();
    public ImmutableSortedSet<int> Scores { get; set; } = ImmutableSortedSet<int>.Empty;
    public SortedSet<string>? MaybeTags { get; set; }
}

/// <summary>
///     A <c>SortedSet&lt;T&gt;</c> or <c>ImmutableSortedSet&lt;T&gt;</c> member is stored as a JSON array, like a list,
///     so the child-collection questions are asked of it the same way: <c>Contains()</c>, <c>Count</c>,
///     <c>IsEmpty()</c>, null, an index into an <c>ImmutableSortedSet&lt;T&gt;</c> and <c>SelectMany()</c>. The comparer
///     checks for captured sets don't apply to a member: the server reads the stored array, whatever comparer the
///     instance was built with.
/// </summary>
[Collection("integration")]
public class sorted_set_members : IntegrationContext
{
    public sorted_set_members(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "sorted_set_members"; });

        await using var session = theStore.LightweightSession();
        session.Store(
            new SortedSetMembersDoc
            {
                Id = Guid.NewGuid(), Name = "one",
                Tags = new SortedSet<string> { "c", "a" },
                Labels = ImmutableSortedSet.Create("z", "x"),
                Numbers = new SortedSet<int> { 3, 1 },
                Scores = ImmutableSortedSet.Create(30, 10),
                MaybeTags = new SortedSet<string> { "m" }
            },
            new SortedSetMembersDoc
            {
                Id = Guid.NewGuid(), Name = "two",
                Tags = new SortedSet<string> { "b" },
                Labels = ImmutableSortedSet.Create("y"),
                Numbers = new SortedSet<int> { 2 },
                Scores = ImmutableSortedSet.Create(20)
            },
            new SortedSetMembersDoc { Id = Guid.NewGuid(), Name = "empty" });
        await session.SaveChangesAsync(Token);
    }

    private async Task<string[]> names(System.Linq.Expressions.Expression<Func<SortedSetMembersDoc, bool>> predicate)
    {
        await using var query = theStore.QuerySession();
        var found = await query.Query<SortedSetMembersDoc>().Where(predicate).ToListAsync(Token);
        return found.Select(x => x.Name).OrderBy(x => x).ToArray();
    }

    [Fact]
    public async Task the_members_round_trip_in_their_sorted_order()
    {
        await using var query = theStore.QuerySession();
        var one = (await query.Query<SortedSetMembersDoc>().Where(x => x.Name == "one").ToListAsync(Token)).Single();

        one.Tags.ShouldBe(["a", "c"]);
        one.Labels.ShouldBe(["x", "z"]);
        one.Numbers.ShouldBe([1, 3]);
        one.Scores.ShouldBe([10, 30]);
    }

    [Fact]
    public async Task contains()
    {
        (await names(x => x.Tags.Contains("a"))).ShouldBe(["one"]);
        (await names(x => x.Labels.Contains("y"))).ShouldBe(["two"]);
        (await names(x => x.Numbers.Contains(2))).ShouldBe(["two"]);
        (await names(x => x.Scores.Contains(30))).ShouldBe(["one"]);
    }

    [Fact]
    public async Task contains_through_enumerable()
    {
        (await names(x => Enumerable.Contains(x.Tags, "b"))).ShouldBe(["two"]);
        (await names(x => Enumerable.Contains(x.Labels, "z"))).ShouldBe(["one"]);
    }

    [Fact]
    public async Task does_not_contain()
    {
        (await names(x => !x.Tags.Contains("a"))).ShouldBe(["empty", "two"]);
        (await names(x => !x.Scores.Contains(20))).ShouldBe(["empty", "one"]);
    }

    [Fact]
    public async Task count()
    {
        (await names(x => x.Tags.Count == 2)).ShouldBe(["one"]);
        (await names(x => x.Labels.Count == 1)).ShouldBe(["two"]);
        (await names(x => x.Numbers.Count > 0)).ShouldBe(["one", "two"]);
        (await names(x => x.Scores.Count == 0)).ShouldBe(["empty"]);
    }

    [Fact]
    public async Task is_empty()
    {
        (await names(x => x.Tags.IsEmpty())).ShouldBe(["empty"]);
        (await names(x => !x.Labels.IsEmpty())).ShouldBe(["one", "two"]);
    }

    [Fact]
    public async Task null_or_not()
    {
        (await names(x => x.MaybeTags == null)).ShouldBe(["empty", "two"]);
        (await names(x => x.MaybeTags != null)).ShouldBe(["one"]);
    }

    [Fact]
    public async Task an_index_into_an_immutable_sorted_set_reads_the_sorted_order()
    {
        (await names(x => x.Labels[0] == "x")).ShouldBe(["one"]);
        (await names(x => x.Scores[1] == 30)).ShouldBe(["one"]);
    }

    [Fact]
    public async Task select_many()
    {
        await using var query = theStore.QuerySession();

        var tags = await query.Query<SortedSetMembersDoc>().SelectMany(x => x.Tags).ToListAsync(Token);
        tags.OrderBy(x => x).ShouldBe(["a", "b", "c"]);

        var scores = await query.Query<SortedSetMembersDoc>().SelectMany(x => x.Scores).ToListAsync(Token);
        scores.OrderBy(x => x).ShouldBe([10, 20, 30]);
    }
}
