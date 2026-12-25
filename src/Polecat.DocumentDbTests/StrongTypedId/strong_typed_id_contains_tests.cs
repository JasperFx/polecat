using Polecat.Linq;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.StrongTypedId;

/// <summary>
///     marten#6382: <c>ids.Contains(x.Id)</c> over a captured collection of int- or string-backed strong-typed ids threw
///     in Marten, because the wrapped values were bound as a PostgreSQL array of the wrapper. Polecat binds one
///     parameter per unwrapped value. The shared <c>StrongTypedDocumentIdCompliance</c> covers arrays of int- and
///     string-backed ids; this pins arrays, lists and sets of all three backings, and the negation.
/// </summary>
public class strong_typed_id_contains_tests : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task int_backed_ids()
    {
        var items = Enumerable.Range(0, 4).Select(i => new OrderItem { Name = "I" + i }).ToArray();
        await using (var session = theStore.LightweightSession())
        {
            session.Store(items);
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();

        var array = new[] { items[0].Id, items[2].Id };
        (await query.Query<OrderItem>().Where(x => array.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).OrderBy(x => x).ShouldBe(["I0", "I2"]);

        var list = new List<OrderItemId> { items[1].Id, items[3].Id };
        (await query.Query<OrderItem>().Where(x => list.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).OrderBy(x => x).ShouldBe(["I1", "I3"]);

        var set = new HashSet<OrderItemId> { items[3].Id };
        (await query.Query<OrderItem>().Where(x => set.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).ShouldBe(["I3"]);

        (await query.Query<OrderItem>().Where(x => !array.Contains(x.Id)).CountAsync(Ct)).ShouldBe(2);
    }

    [Fact]
    public async Task long_backed_ids()
    {
        var issues = Enumerable.Range(0, 4).Select(i => new Issue { Name = "I" + i }).ToArray();
        await using (var session = theStore.LightweightSession())
        {
            session.Store(issues);
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();

        var array = new[] { issues[0].Id, issues[2].Id };
        (await query.Query<Issue>().Where(x => array.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).OrderBy(x => x).ShouldBe(["I0", "I2"]);

        var list = new List<IssueId> { issues[1].Id, issues[3].Id };
        (await query.Query<Issue>().Where(x => list.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).OrderBy(x => x).ShouldBe(["I1", "I3"]);

        var set = new HashSet<IssueId> { issues[3].Id };
        (await query.Query<Issue>().Where(x => set.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).ShouldBe(["I3"]);

        (await query.Query<Issue>().Where(x => !array.Contains(x.Id)).CountAsync(Ct)).ShouldBe(2);
    }

    [Fact]
    public async Task string_backed_ids()
    {
        var teams = Enumerable.Range(0, 4)
            .Select(i => new Team { Id = new TeamId("team-" + i), Name = "T" + i }).ToArray();
        await using (var session = theStore.LightweightSession())
        {
            session.Store(teams);
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();

        var array = new[] { teams[0].Id, teams[2].Id };
        (await query.Query<Team>().Where(x => array.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).OrderBy(x => x).ShouldBe(["T0", "T2"]);

        var list = new List<TeamId> { teams[1].Id, teams[3].Id };
        (await query.Query<Team>().Where(x => list.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).OrderBy(x => x).ShouldBe(["T1", "T3"]);

        var set = new HashSet<TeamId> { teams[3].Id };
        (await query.Query<Team>().Where(x => set.Contains(x.Id)).ToListAsync(Ct))
            .Select(x => x.Name).ShouldBe(["T3"]);

        (await query.Query<Team>().Where(x => !array.Contains(x.Id)).CountAsync(Ct)).ShouldBe(2);
    }
}
