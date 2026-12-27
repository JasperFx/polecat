using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class MissingElementDoc
{
    public Guid Id { get; set; }
    public int Number { get; set; }
    public int[] Values { get; set; } = [];
    public List<string> Names { get; set; } = [];
}

/// <summary>
///     The fixture's <c>MissingArrayElementsSort = First</c> (jasperfx#1523) was worked out from SQL Server's NULL
///     ordering and not checked against a server. An index past the end of an array reads as SQL NULL, and SQL Server
///     sorts NULL below every value: first ascending, last descending. These facts order documents whose arrays are
///     too short among documents that have the element, both ways, for a number array and a string list.
/// </summary>
public class missing_array_element_sort_order : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Numbers 1 and 2 have no element at index 1
    private static readonly MissingElementDoc[] Docs =
    [
        new() { Id = Guid.NewGuid(), Number = 1, Values = [10], Names = ["a"] },
        new() { Id = Guid.NewGuid(), Number = 2, Values = [], Names = [] },
        new() { Id = Guid.NewGuid(), Number = 3, Values = [10, 30], Names = ["a", "c"] },
        new() { Id = Guid.NewGuid(), Number = 4, Values = [10, 20], Names = ["a", "b"] },
        new() { Id = Guid.NewGuid(), Number = 5, Values = [10, 40], Names = ["a", "d"] }
    ];

    private async Task<IQuerySession> seedAsync()
    {
        await using (var session = theStore.LightweightSession())
        {
            session.Store(Docs);
            await session.SaveChangesAsync(Ct);
        }

        return theStore.QuerySession();
    }

    [Fact]
    public async Task ascending_puts_a_missing_number_element_first()
    {
        await using var query = await seedAsync();

        (await query.Query<MissingElementDoc>().OrderBy(x => x.Values[1]).ThenBy(x => x.Number)
                .Select(x => x.Number).ToListAsync(Ct))
            .ShouldBe([1, 2, 4, 3, 5]);
    }

    [Fact]
    public async Task descending_puts_a_missing_number_element_last()
    {
        await using var query = await seedAsync();

        (await query.Query<MissingElementDoc>().OrderByDescending(x => x.Values[1]).ThenBy(x => x.Number)
                .Select(x => x.Number).ToListAsync(Ct))
            .ShouldBe([5, 3, 4, 1, 2]);
    }

    [Fact]
    public async Task ascending_puts_a_missing_string_element_first()
    {
        await using var query = await seedAsync();

        (await query.Query<MissingElementDoc>().OrderBy(x => x.Names[1]).ThenBy(x => x.Number)
                .Select(x => x.Number).ToListAsync(Ct))
            .ShouldBe([1, 2, 4, 3, 5]);
    }

    [Fact]
    public async Task descending_puts_a_missing_string_element_last()
    {
        await using var query = await seedAsync();

        (await query.Query<MissingElementDoc>().OrderByDescending(x => x.Names[1]).ThenBy(x => x.Number)
                .Select(x => x.Number).ToListAsync(Ct))
            .ShouldBe([5, 3, 4, 1, 2]);
    }
}
