using Polecat.Linq;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.StrongTypedId;

public record struct TeamId(string Value);

public class Team
{
    public TeamId Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

// #1280: store, insert, update, load, delete by document and Where are StrongTypedDocumentIdCompliance's. What stays is what that suite leaves to the stores:
// the identity map, delete by id, IsOneOf, bulk insert and Polecat's own CheckExistsAsync query.
[Collection("integration")]
public class string_based_document_operations : IntegrationContext
{
    public string_based_document_operations(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "strong_string"; });
    }

    [Fact]
    public async Task use_within_identity_map()
    {
        var team = new Team { Id = new TeamId("team-idmap-" + Guid.NewGuid()), Name = "Identity" };
        await using var session = theStore.IdentitySession();
        session.Store(team);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        var first = await session.LoadAsync<Team>(team.Id.Value, TestContext.Current.CancellationToken);
        var second = await session.LoadAsync<Team>(team.Id.Value, TestContext.Current.CancellationToken);

        first.ShouldNotBeNull();
        ReferenceEquals(first, second).ShouldBeTrue();
    }

    [Fact]
    public async Task delete_by_id()
    {
        var team = new Team { Id = new TeamId("team-del-" + Guid.NewGuid()), Name = "Delete" };
        await using var session = theStore.LightweightSession();
        session.Store(team);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var session2 = theStore.LightweightSession();
        session2.Delete<Team>(team.Id.Value);
        await session2.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<Team>(team.Id.Value, TestContext.Current.CancellationToken);
        loaded.ShouldBeNull();
    }

    [Fact]
    public async Task use_in_LINQ_order_clause()
    {
        await using var session = theStore.LightweightSession();
        session.Store(new Team { Id = new TeamId("team-a-" + Guid.NewGuid()), Name = "A" });
        session.Store(new Team { Id = new TeamId("team-b-" + Guid.NewGuid()), Name = "B" });
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var results = await query.Query<Team>()
            .OrderBy(x => x.Id)
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task use_in_LINQ_is_one_of()
    {
        var t1 = new Team { Id = new TeamId("team-one-" + Guid.NewGuid()), Name = "One" };
        var t2 = new Team { Id = new TeamId("team-two-" + Guid.NewGuid()), Name = "Two" };
        var t3 = new Team { Id = new TeamId("team-three-" + Guid.NewGuid()), Name = "Three" };

        await using var session = theStore.LightweightSession();
        session.Store(t1);
        session.Store(t2);
        session.Store(t3);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var results = await query.Query<Team>()
            .Where(x => x.Id.IsOneOf(t1.Id, t2.Id, t3.Id))
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);
    }

    [Fact]
    public async Task bulk_insert()
    {
        var teams = Enumerable.Range(0, 5)
            .Select(i => new Team { Id = new TeamId($"team-bulk-{i}-{Guid.NewGuid()}"), Name = $"Bulk {i}" })
            .ToList();

        await theStore.Advanced.BulkInsertAsync(teams, TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        foreach (var team in teams)
        {
            var loaded = await query.LoadAsync<Team>(team.Id.Value, TestContext.Current.CancellationToken);
            loaded.ShouldNotBeNull();
        }
    }

    [Fact]
    public async Task check_exists_with_wrapper_id()
    {
        var team = new Team { Id = new TeamId("team-exists-" + Guid.NewGuid()), Name = "Exists" };
        await using var session = theStore.LightweightSession();
        session.Store(team);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        (await query.CheckExistsAsync<Team>(team.Id.Value, TestContext.Current.CancellationToken)).ShouldBeTrue();
        (await query.CheckExistsAsync<Team>("nonexistent-" + Guid.NewGuid(), TestContext.Current.CancellationToken)).ShouldBeFalse();
    }
}
