using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class KindDoc
{
    public Guid Id { get; set; }
    public string Group { get; set; } = "";
    public DateTime CreatedAt { get; set; }
}

/// <summary>
///     #1211, decided to match Marten: a <see cref="DateTime" /> read as a scalar goes through its typed locator, a
///     <c>datetime2</c>, and SqlClient gives that back as <see cref="DateTimeKind.Unspecified" />. Deserializing the
///     document keeps the stored kind. These facts pin both halves of what docs/documents/querying/linq/operators.md
///     (#datetime-kind) says, so a change to either is a decision rather than an accident.
/// </summary>
public class datetime_kind_on_scalar_reads_1211 : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly DateTime Early = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Late = new(2026, 2, 1, 0, 0, 0, DateTimeKind.Utc);

    private async Task<Guid> seedAsync()
    {
        ConfigureStore(_ => { });

        var id = Guid.NewGuid();
        await using var session = theStore.LightweightSession();
        session.Store(new KindDoc { Id = id, Group = "a", CreatedAt = Early });
        session.Store(new KindDoc { Id = Guid.NewGuid(), Group = "a", CreatedAt = Late });
        await session.SaveChangesAsync(Ct);
        return id;
    }

    [Fact]
    public async Task deserialized_reads_keep_the_stored_kind()
    {
        var id = await seedAsync();
        await using var query = theStore.QuerySession();

        var loaded = await query.LoadAsync<KindDoc>(id, Ct);
        loaded!.CreatedAt.Kind.ShouldBe(DateTimeKind.Utc);

        var projected = await query.Query<KindDoc>().Where(x => x.Id == id)
            .Select(x => new { x.CreatedAt }).ToListAsync(Ct);
        projected.Single().CreatedAt.Kind.ShouldBe(DateTimeKind.Utc);
    }

    [Fact]
    public async Task scalar_reads_come_back_unspecified_with_the_right_value()
    {
        var id = await seedAsync();
        await using var query = theStore.QuerySession();

        var selected = await query.Query<KindDoc>().Where(x => x.Id == id).Select(x => x.CreatedAt).SingleAsync(Ct);
        selected.Kind.ShouldBe(DateTimeKind.Unspecified);
        selected.ShouldBe(DateTime.SpecifyKind(Early, DateTimeKind.Unspecified));

        var max = await query.Query<KindDoc>().MaxAsync(x => x.CreatedAt, Ct);
        max.Kind.ShouldBe(DateTimeKind.Unspecified);
        max.Ticks.ShouldBe(Late.Ticks);

        var min = await query.Query<KindDoc>().MinAsync(x => x.CreatedAt, Ct);
        min.Kind.ShouldBe(DateTimeKind.Unspecified);
        min.Ticks.ShouldBe(Early.Ticks);
    }

    [Fact]
    public async Task an_aggregate_inside_a_group_by_comes_back_unspecified()
    {
        await seedAsync();
        await using var query = theStore.QuerySession();

        var groups = await query.Query<KindDoc>()
            .GroupBy(x => x.Group)
            .Select(g => new { g.Key, Latest = g.Max(x => x.CreatedAt) })
            .ToListAsync(Ct);

        var latest = groups.Single().Latest;
        latest.Kind.ShouldBe(DateTimeKind.Unspecified);
        latest.Ticks.ShouldBe(Late.Ticks);
    }
}
