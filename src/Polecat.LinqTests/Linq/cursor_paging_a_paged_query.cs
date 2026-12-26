using JasperFx;
using System.Text.Json;
using Polecat.Linq.CursorPaging;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

/// <summary>
///     The cursor sibling of marten#6405 (fixed for <c>StreamPagedJsonArray</c> in this PR). <c>ToJsonPageByCursorAsync</c>
///     wrote its own <c>TOP(pageSize + 1)</c> over a query's own <c>Take()</c> and kept its <c>Skip()</c> on every page.
///     So <c>Take(5)</c> paged through the whole table, and <c>Skip(2)</c> skipped two more rows past each cursor. The
///     cursor now pages the rows the query returns: the query's own page is a derived table, and the seek predicate and
///     the page size apply to its rows.
/// </summary>
[Collection("integration")]
public class cursor_paging_a_paged_query : IntegrationContext
{
    public cursor_paging_a_paged_query(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private async Task<string> SeedNumberedAsync(int count)
    {
        var color = $"PagedCursor_{Guid.NewGuid():N}";
        await using var session = theStore.LightweightSession();
        for (var i = 0; i < count; i++)
        {
            session.Store(new Target { Id = Guid.NewGuid(), Color = color, Number = i });
        }

        await session.SaveChangesAsync(Token);
        return color;
    }

    private static int[] Numbers(CursorPageResult page) =>
        JsonDocument.Parse(page.ItemsJson).RootElement.EnumerateArray()
            .Select(x => x.GetProperty("number").GetInt32())
            .ToArray();

    /// <summary>Pages through the query until the cursor runs out, returning each page's numbers.</summary>
    private async Task<List<int[]>> PagesAsync(Func<IQueryable<Target>, IQueryable<Target>> query, int pageSize)
    {
        var pages = new List<int[]>();
        string? cursor = null;
        while (true)
        {
            await using var session = theStore.QuerySession();
            var page = await query(session.Query<Target>()).ToJsonPageByCursorAsync(cursor, pageSize, Token);
            pages.Add(Numbers(page));
            page.Count.ShouldBe(pages[^1].Length);

            if (page.NextCursor is null) return pages;
            cursor = page.NextCursor;

            if (pages.Count > 100) throw new InvalidOperationException("cursor pagination did not terminate");
        }
    }

    [Fact]
    public async Task a_take_bounds_the_rows_paged_through()
    {
        var color = await SeedNumberedAsync(10);

        var pages = await PagesAsync(q => q.Where(t => t.Color == color)
            .OrderBy(t => t.Number).ThenBy(t => t.Id).Take(5), 3);

        pages.ShouldBe([[0, 1, 2], [3, 4]]);
    }

    [Fact]
    public async Task a_page_larger_than_the_take_is_the_whole_take()
    {
        var color = await SeedNumberedAsync(10);

        var pages = await PagesAsync(q => q.Where(t => t.Color == color)
            .OrderBy(t => t.Number).ThenBy(t => t.Id).Take(5), 10);

        pages.ShouldBe([[0, 1, 2, 3, 4]]);
    }

    [Fact]
    public async Task a_take_that_is_a_multiple_of_the_page_ends_without_an_empty_page()
    {
        var color = await SeedNumberedAsync(10);

        var pages = await PagesAsync(q => q.Where(t => t.Color == color)
            .OrderBy(t => t.Number).ThenBy(t => t.Id).Take(6), 3);

        pages.ShouldBe([[0, 1, 2], [3, 4, 5]]);
    }

    [Fact]
    public async Task a_skip_and_take_is_applied_once_not_past_every_cursor()
    {
        var color = await SeedNumberedAsync(10);

        var pages = await PagesAsync(q => q.Where(t => t.Color == color)
            .OrderBy(t => t.Number).ThenBy(t => t.Id).Skip(2).Take(5), 3);

        pages.ShouldBe([[2, 3, 4], [5, 6]]);
    }

    [Fact]
    public async Task a_skip_alone_is_applied_once()
    {
        var color = await SeedNumberedAsync(10);

        var pages = await PagesAsync(q => q.Where(t => t.Color == color)
            .OrderBy(t => t.Number).ThenBy(t => t.Id).Skip(5), 2);

        pages.ShouldBe([[5, 6], [7, 8], [9]]);
    }

    [Fact]
    public async Task a_descending_take()
    {
        var color = await SeedNumberedAsync(10);

        var pages = await PagesAsync(q => q.Where(t => t.Color == color)
            .OrderByDescending(t => t.Number).ThenBy(t => t.Id).Take(4), 3);

        pages.ShouldBe([[9, 8, 7], [6]]);
    }

    [Fact]
    public async Task a_take_counts_only_the_rows_that_are_not_soft_deleted()
    {
        var name = $"PagedCursorSoft_{Guid.NewGuid():N}";
        var docs = Enumerable.Range(0, 8)
            .Select(i => new SoftDeletedDoc { Id = Guid.NewGuid(), Name = name, Number = i }).ToArray();
        await using (var session = theStore.LightweightSession())
        {
            session.Store(docs);
            await session.SaveChangesAsync(Token);
            session.Delete(docs[1]);
            session.Delete(docs[3]);
            await session.SaveChangesAsync(Token);
        }

        var seen = new List<int[]>();
        string? cursor = null;
        do
        {
            await using var query = theStore.QuerySession();
            var page = await query.Query<SoftDeletedDoc>().Where(x => x.Name == name)
                .OrderBy(x => x.Number).ThenBy(x => x.Id).Take(4)
                .ToJsonPageByCursorAsync(cursor, 3, Token);
            seen.Add(JsonDocument.Parse(page.ItemsJson).RootElement.EnumerateArray()
                .Select(x => x.GetProperty("number").GetInt32()).ToArray());
            cursor = page.NextCursor;
        } while (cursor != null && seen.Count < 10);

        seen.ShouldBe([[0, 2, 4], [5]]);
    }

    [Fact]
    public async Task a_query_that_reorders_its_page_is_still_refused()
    {
        var color = await SeedNumberedAsync(3);

        await using var session = theStore.QuerySession();
        await Should.ThrowAsync<BadLinqExpressionException>(() => session.Query<Target>()
            .Where(t => t.Color == color)
            .OrderBy(t => t.Number).Take(2).OrderByDescending(t => t.Number).ThenBy(t => t.Id)
            .ToJsonPageByCursorAsync(null, 2, Token));
    }
}
