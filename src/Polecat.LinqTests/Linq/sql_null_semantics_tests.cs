using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

/// <summary>
///     marten#6391: Polecat, like Marten, keeps SQL's null semantics in LINQ. A comparison with a member that is null is
///     unknown, so a negated comparison does not match a document whose member is null. Pins what
///     docs/documents/querying/linq/operators.md says.
/// </summary>
public class sql_null_semantics_tests : OneOffConfigurationsContext
{
    public class NullableNameDoc
    {
        public Guid Id { get; set; }
        public string? Name { get; set; }
        public int? Rank { get; set; }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task seedAsync()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();
        session.Store(
            new NullableNameDoc { Id = Guid.NewGuid(), Name = null, Rank = null },
            new NullableNameDoc { Id = Guid.NewGuid(), Name = "a", Rank = 1 },
            new NullableNameDoc { Id = Guid.NewGuid(), Name = "b", Rank = 2 });
        await session.SaveChangesAsync(Ct);
    }

    [Fact]
    public async Task a_negated_comparison_does_not_match_a_null_member()
    {
        await seedAsync();
        await using var query = theStore.QuerySession();

        (await query.Query<NullableNameDoc>().Where(x => x.Name != "a").Select(x => x.Name).ToListAsync(Ct))
            .ShouldBe(["b"]);

        (await query.Query<NullableNameDoc>().Where(x => x.Rank != 1).Select(x => x.Rank).ToListAsync(Ct))
            .ShouldBe([2]);
    }

    [Fact]
    public async Task an_explicit_null_check_includes_the_null_member()
    {
        await seedAsync();
        await using var query = theStore.QuerySession();

        (await query.Query<NullableNameDoc>().Where(x => x.Name == null || x.Name != "a").CountAsync(Ct))
            .ShouldBe(2);

        (await query.Query<NullableNameDoc>().Where(x => x.Rank == null || x.Rank != 1).CountAsync(Ct))
            .ShouldBe(2);
    }
}
