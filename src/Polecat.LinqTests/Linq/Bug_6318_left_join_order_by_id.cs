using System.Data.SqlTypes;
using JasperFx;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public sealed class Bug6318Item
{
    public Guid Id { get; set; }
    public string Code { get; set; } = "";
    public Guid? ParentId { get; set; }
}

public sealed record Bug6318Row(Bug6318Item Item, string? ParentCode);

public sealed record Bug6318ChildRow(string Code, Guid? ChildId);

/// <summary>
///     marten#6318 (chrisbbe's marten#6324): ordering joined rows by a side's Id referenced a column that side's CTE
///     did not select. Polecat joins aliased derived tables rather than CTE field lists, so it never had the bug; these
///     pin that. Guids are compared in SQL Server's own uniqueidentifier order, and the result selectors guard the
///     missing side, as every Polecat left join does: the selector runs over the materialized documents.
/// </summary>
public class Bug_6318_left_join_order_by_id : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private Bug6318Item[] _items = null!;

    private static SqlGuid sqlOrder(Guid id) => new(id);

    private async Task<IQuerySession> seedAsync()
    {
        var parent = new Bug6318Item { Id = Guid.NewGuid(), Code = "17" };
        _items =
        [
            parent,
            new Bug6318Item { Id = Guid.NewGuid(), Code = "1700", ParentId = parent.Id },
            new Bug6318Item { Id = Guid.NewGuid(), Code = "17", ParentId = parent.Id },
            new Bug6318Item { Id = Guid.NewGuid(), Code = "19" }
        ];

        await using (var session = theStore.LightweightSession())
        {
            session.Store(_items);
            await session.SaveChangesAsync(Ct);
        }

        return theStore.QuerySession();
    }

    [Fact]
    public async Task order_by_outer_id_after_left_join()
    {
        await using var query = await seedAsync();

        var rows = await query.Query<Bug6318Item>()
            .LeftJoin(query.Query<Bug6318Item>(), c => c.ParentId, p => (Guid?)p.Id,
                (c, p) => new Bug6318Row(c, p == null ? null : p.Code))
            .OrderBy(r => r.Item.Id)
            .ToListAsync(Ct);

        rows.Select(r => r.Item.Id).ShouldBe(_items.Select(x => x.Id).OrderBy(sqlOrder));
    }

    [Fact]
    public async Task then_by_outer_id_descending_with_paging_after_left_join()
    {
        await using var query = await seedAsync();

        var rows = await query.Query<Bug6318Item>()
            .LeftJoin(query.Query<Bug6318Item>(), c => c.ParentId, p => (Guid?)p.Id,
                (c, p) => new Bug6318Row(c, p == null ? null : p.Code))
            .OrderBy(r => r.Item.Code).ThenByDescending(r => r.Item.Id)
            .Skip(1).Take(2)
            .ToListAsync(Ct);

        var expected = _items.OrderBy(x => x.Code, StringComparer.Ordinal).ThenByDescending(x => sqlOrder(x.Id))
            .Skip(1).Take(2).Select(x => x.Id);
        rows.Select(r => r.Item.Id).ShouldBe(expected);
    }

    [Fact]
    public async Task order_by_inner_id_when_the_inner_key_is_not_id()
    {
        await using var query = await seedAsync();

        var rows = await query.Query<Bug6318Item>()
            .LeftJoin(query.Query<Bug6318Item>(), p => (Guid?)p.Id, c => c.ParentId,
                (p, c) => new Bug6318ChildRow(p.Code, c == null ? null : c.Id))
            .OrderBy(r => r.ChildId)
            .ToListAsync(Ct);

        rows.Where(r => r.ChildId != null).Select(r => r.ChildId)
            .ShouldBe(_items.Where(x => x.ParentId != null).OrderBy(x => sqlOrder(x.Id)).Select(x => (Guid?)x.Id));
    }
}
