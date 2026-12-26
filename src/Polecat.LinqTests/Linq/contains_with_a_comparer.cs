using System.Collections.Frozen;
using System.Collections.Immutable;
using JasperFx;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class ComparerContainsDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public List<string> TagList { get; set; } = [];
    public string[] TagArray { get; set; } = [];
}

/// <summary>
///     <c>Contains(value, comparer)</c> used to translate with the comparer silently dropped, so
///     <c>names.Contains(x.Name, StringComparer.Ordinal)</c> matched by the column's collation, which is
///     case-insensitive by default. A .NET comparer cannot run in SQL Server, so the overload is refused, as an
///     <c>OrderBy</c> comparer (gh-1011) and a join comparer (gh-1015) already are. A null comparer, which is
///     what .NET 10's optional parameter carries, still translates.
/// </summary>
[Collection("integration")]
public class contains_with_a_comparer : IntegrationContext
{
    public contains_with_a_comparer(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "contains_with_a_comparer"; });

        await using var session = theStore.LightweightSession();
        session.Store(
            new ComparerContainsDoc { Id = Guid.NewGuid(), Name = "Red", TagList = ["a"], TagArray = ["a"] },
            new ComparerContainsDoc { Id = Guid.NewGuid(), Name = "red", TagList = ["A"], TagArray = ["A"] },
            new ComparerContainsDoc { Id = Guid.NewGuid(), Name = "Blue", TagList = ["b"], TagArray = ["b"] });
        await session.SaveChangesAsync(Token);
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private async Task assertRefused(System.Linq.Expressions.Expression<Func<ComparerContainsDoc, bool>> predicate)
    {
        await using var query = theStore.QuerySession();
        var ex = await Should.ThrowAsync<BadLinqExpressionException>(
            () => query.Query<ComparerContainsDoc>().Where(predicate).ToListAsync(Token));
        ex.Message.ShouldContain("IEqualityComparer");
    }

    [Fact]
    public async Task a_list_of_values_with_a_comparer_is_refused()
    {
        var names = new List<string> { "Red" };
        await assertRefused(x => names.Contains(x.Name, StringComparer.Ordinal));
    }

    [Fact]
    public async Task an_array_of_values_with_a_comparer_is_refused()
    {
        var names = new[] { "Red" };
        await assertRefused(x => names.Contains(x.Name, StringComparer.Ordinal));
    }

    [Fact]
    public async Task a_negated_contains_with_a_comparer_is_refused()
    {
        var names = new List<string> { "Red" };
        await assertRefused(x => !names.Contains(x.Name, StringComparer.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task the_default_comparer_passed_explicitly_is_refused_too()
    {
        var names = new List<string> { "Red" };
        await assertRefused(x => names.Contains(x.Name, EqualityComparer<string>.Default));
    }

    [Fact]
    public async Task a_list_member_with_a_comparer_is_refused_by_name()
    {
        await assertRefused(x => x.TagList.Contains("a", StringComparer.Ordinal));
    }

    [Fact]
    public async Task an_array_member_with_a_comparer_is_refused_by_name()
    {
        await assertRefused(x => x.TagArray.Contains("a", StringComparer.Ordinal));
    }

    [Fact]
    public async Task a_set_with_a_comparer_of_its_own_is_refused()
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "Red" };
        await assertRefused(x => names.Contains(x.Name));
    }

    [Fact]
    public async Task a_set_with_a_comparer_of_its_own_is_refused_through_enumerable_contains()
    {
        var names = new HashSet<string>(StringComparer.Ordinal) { "Red" };
        await assertRefused(x => Enumerable.Contains(names, x.Name));
    }

    [Fact]
    public async Task a_set_with_a_comparer_of_its_own_is_refused_behind_a_set_interface()
    {
        ISet<string> names = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "Red" };
        IReadOnlySet<string> readOnly = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "Red" };

        await assertRefused(x => names.Contains(x.Name));
        await assertRefused(x => readOnly.Contains(x.Name));
    }

    [Fact]
    public async Task a_set_with_the_default_comparer_still_translates()
    {
        var plain = new HashSet<string> { "Blue" };
        var explicitDefault = new HashSet<string>(EqualityComparer<string>.Default) { "Blue" };

        await using var query = theStore.QuerySession();
        (await query.Query<ComparerContainsDoc>().Where(x => plain.Contains(x.Name)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
        (await query.Query<ComparerContainsDoc>().Where(x => explicitDefault.Contains(x.Name)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
    }

    [Fact]
    public async Task a_set_of_ids_with_the_default_comparer_still_translates()
    {
        await using var query = theStore.QuerySession();
        var blue = (await query.Query<ComparerContainsDoc>().Where(x => x.Name == "Blue").ToListAsync(Token)).Single();
        var ids = new HashSet<Guid> { blue.Id };

        (await query.Query<ComparerContainsDoc>().Where(x => ids.Contains(x.Id)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
    }

    [Fact]
    public async Task other_sets_with_a_comparer_of_their_own_are_refused()
    {
        var sorted = new SortedSet<string>(StringComparer.OrdinalIgnoreCase) { "Red" };
        var frozen = new[] { "Red" }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);
        var immutable = ImmutableHashSet.Create(StringComparer.OrdinalIgnoreCase, "Red");
        var immutableSorted = ImmutableSortedSet.Create(StringComparer.OrdinalIgnoreCase, "Red");

        await assertRefused(x => sorted.Contains(x.Name));
        await assertRefused(x => frozen.Contains(x.Name));
        await assertRefused(x => immutable.Contains(x.Name));
        await assertRefused(x => immutableSorted.Contains(x.Name));
    }

    [Fact]
    public async Task other_sets_with_a_comparer_of_their_own_are_refused_behind_an_interface()
    {
        IReadOnlySet<string> sorted = new SortedSet<string>(StringComparer.OrdinalIgnoreCase) { "Red" };
        IReadOnlySet<string> frozen = new[] { "Red" }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);
        ISet<string> immutable = ImmutableHashSet.Create(StringComparer.OrdinalIgnoreCase, "Red");
        IEnumerable<string> immutableSorted = ImmutableSortedSet.Create(StringComparer.OrdinalIgnoreCase, "Red");

        await assertRefused(x => sorted.Contains(x.Name));
        await assertRefused(x => frozen.Contains(x.Name));
        await assertRefused(x => immutable.Contains(x.Name));
        await assertRefused(x => immutableSorted.Contains(x.Name));
    }

    [Fact]
    public async Task other_sets_with_the_default_comparer_translate()
    {
        var sorted = new SortedSet<string> { "Blue" };
        var frozen = new[] { "Blue" }.ToFrozenSet();
        var immutable = ImmutableHashSet.Create("Blue");
        var immutableSorted = ImmutableSortedSet.Create("Blue");

        await using var query = theStore.QuerySession();
        (await query.Query<ComparerContainsDoc>().Where(x => sorted.Contains(x.Name)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
        (await query.Query<ComparerContainsDoc>().Where(x => frozen.Contains(x.Name)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
        (await query.Query<ComparerContainsDoc>().Where(x => immutable.Contains(x.Name)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
        (await query.Query<ComparerContainsDoc>().Where(x => immutableSorted.Contains(x.Name)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
    }

    [Fact]
    public async Task other_sets_of_ids_with_the_default_comparer_translate()
    {
        await using var query = theStore.QuerySession();
        var blue = (await query.Query<ComparerContainsDoc>().Where(x => x.Name == "Blue").ToListAsync(Token)).Single();
        var frozen = new[] { blue.Id }.ToFrozenSet();
        var sorted = new SortedSet<Guid> { blue.Id };

        (await query.Query<ComparerContainsDoc>().Where(x => frozen.Contains(x.Id)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
        (await query.Query<ComparerContainsDoc>().Where(x => sorted.Contains(x.Id)).ToListAsync(Token))
            .Select(x => x.Name).ShouldBe(["Blue"]);
    }

    [Fact]
    public async Task a_null_comparer_still_translates()
    {
        var names = new List<string> { "Blue" };

        await using var query = theStore.QuerySession();
        var found = await query.Query<ComparerContainsDoc>()
            .Where(x => names.Contains(x.Name, null))
            .ToListAsync(Token);

        found.Select(x => x.Name).ShouldBe(["Blue"]);
    }

    [Fact]
    public async Task a_null_comparer_on_a_list_member_still_translates()
    {
        await using var query = theStore.QuerySession();
        var found = await query.Query<ComparerContainsDoc>()
            .Where(x => x.TagList.Contains("b", null))
            .ToListAsync(Token);

        found.Select(x => x.Name).ShouldBe(["Blue"]);
    }
}
