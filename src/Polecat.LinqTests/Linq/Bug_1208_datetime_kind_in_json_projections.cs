using System.Text.Json;
using Polecat.Linq;
using Polecat.Tests.Harness;
using Polecat.TestUtils;

namespace Polecat.Tests.Linq;

public class Bug1208Doc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public DateTime CreatedAt { get; set; }
    public DateTime? ClosedAt { get; set; }
    public DateTime? ReopenedAt { get; set; }
    public Bug1208Child Child { get; set; } = new();
}

public class Bug1208Child
{
    public DateTime SeenAt { get; set; }
}

public class Bug1208View
{
    public string Name { get; set; } = "";
    public DateTime CreatedAt { get; set; }
    public DateTime? ClosedAt { get; set; }
    public DateTime? ReopenedAt { get; set; }
    public DateTime SeenAt { get; set; }
}

/// <summary>
///     #1208, the Polecat twin of marten#6165. Loading a document gives a stored UTC <see cref="DateTime" />
///     back as <see cref="DateTimeKind.Utc" />, and so does a <c>Select</c> materialized in memory. A projection
///     Polecat builds as JSON in SQL read the member through its typed locator, a <c>datetime2</c>, which
///     <c>JSON_OBJECT</c> and <c>CONVERT(..., 126)</c> render without the <c>Z</c>, so the projected value came
///     back <see cref="DateTimeKind.Unspecified" />. That is the JSON-streaming path (<c>ToJsonArrayAsync</c>),
///     <c>Select(...).Distinct()</c> and a <c>GroupBy</c> key.
/// </summary>
public class Bug_1208_datetime_kind_in_json_projections : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly DateTime CreatedAt = new(2026, 11, 23, 10, 0, 0, DateTimeKind.Utc);

    // Ticks to the last digit datetime2 and .NET share, so nothing but the Kind can be lost
    private static readonly DateTime ClosedAt =
        new DateTime(2026, 11, 24, 8, 30, 15, DateTimeKind.Utc).AddTicks(1234567);

    private static readonly DateTime SeenAt = new(2026, 11, 25, 7, 0, 0, DateTimeKind.Utc);

    private async Task<Bug1208Doc> storeOneAsync(string name = "one", DateTime? createdAt = null)
    {
        var doc = new Bug1208Doc
        {
            Id = Guid.NewGuid(),
            Name = name,
            CreatedAt = createdAt ?? CreatedAt,
            ClosedAt = ClosedAt,
            Child = new Bug1208Child { SeenAt = SeenAt }
        };

        await using var session = theStore.LightweightSession();
        session.Store(doc);
        await session.SaveChangesAsync(Ct);

        return doc;
    }

    private static void shouldBeUtc(DateTime value, DateTime expected)
    {
        value.Kind.ShouldBe(DateTimeKind.Utc);
        value.Ticks.ShouldBe(expected.Ticks);
    }

    [Fact]
    public async Task the_loaded_document_and_an_in_memory_select_are_utc()
    {
        var doc = await storeOneAsync();

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<Bug1208Doc>(doc.Id, Ct);
        shouldBeUtc(loaded!.CreatedAt, CreatedAt);

        var projected = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id)
            .Select(x => new { x.CreatedAt })
            .SingleAsync(Ct);

        shouldBeUtc(projected.CreatedAt, CreatedAt);
    }

    [Fact]
    public async Task a_streamed_json_projection_keeps_the_kind()
    {
        Assert.SkipUnless(ConnectionSource.SupportsNativeJson,
            "Streaming a Select as JSON needs SQL Server 2025 native JSON.");

        var doc = await storeOneAsync();

        await using var query = theStore.QuerySession();
        var json = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id)
            .Select(x => new { x.Name, x.CreatedAt, x.ClosedAt, x.ReopenedAt, x.Child.SeenAt })
            .ToJsonArrayAsync(Ct);

        var row = JsonDocument.Parse(json).RootElement.EnumerateArray().Single();

        shouldBeUtc(row.GetProperty("createdAt").GetDateTime(), CreatedAt);
        shouldBeUtc(row.GetProperty("closedAt").GetDateTime(), ClosedAt);
        row.GetProperty("reopenedAt").ValueKind.ShouldBe(JsonValueKind.Null);
        shouldBeUtc(row.GetProperty("seenAt").GetDateTime(), SeenAt);

        var view = JsonSerializer.Deserialize<Bug1208View[]>(json,
            new JsonSerializerOptions(JsonSerializerDefaults.Web))!.Single();
        shouldBeUtc(view.CreatedAt, CreatedAt);
        shouldBeUtc(view.ClosedAt!.Value, ClosedAt);
        view.ReopenedAt.ShouldBeNull();
        shouldBeUtc(view.SeenAt, SeenAt);
    }

    [Fact]
    public async Task a_distinct_anonymous_projection_keeps_the_kind()
    {
        var doc = await storeOneAsync();

        await using var query = theStore.QuerySession();
        var projected = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id)
            .Select(x => new { x.Name, x.CreatedAt, x.ClosedAt, x.ReopenedAt, x.Child.SeenAt })
            .Distinct()
            .SingleAsync(Ct);

        shouldBeUtc(projected.CreatedAt, CreatedAt);
        shouldBeUtc(projected.ClosedAt!.Value, ClosedAt);
        projected.ReopenedAt.ShouldBeNull();
        shouldBeUtc(projected.SeenAt, SeenAt);
    }

    [Fact]
    public async Task a_distinct_dto_projection_keeps_the_kind()
    {
        var doc = await storeOneAsync();

        await using var query = theStore.QuerySession();
        var projected = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id)
            .Select(x => new Bug1208View
            {
                Name = x.Name,
                CreatedAt = x.CreatedAt,
                ClosedAt = x.ClosedAt,
                ReopenedAt = x.ReopenedAt,
                SeenAt = x.Child.SeenAt
            })
            .Distinct()
            .SingleAsync(Ct);

        shouldBeUtc(projected.CreatedAt, CreatedAt);
        shouldBeUtc(projected.ClosedAt!.Value, ClosedAt);
        projected.ReopenedAt.ShouldBeNull();
        shouldBeUtc(projected.SeenAt, SeenAt);
    }

    /// <summary>
    ///     The distinct rows now carry the stored text, which does not sort as the dates do: <c>10:00:00Z</c>
    ///     comes after <c>10:00:00.5Z</c>, because <c>.</c> sorts before <c>Z</c>. An ordering on the member
    ///     still has to be chronological.
    /// </summary>
    [Fact]
    public async Task a_distinct_projection_still_orders_by_the_date()
    {
        var name = "ordered-" + Guid.NewGuid().ToString("N")[..8];
        var whole = new DateTime(2026, 11, 23, 10, 0, 0, DateTimeKind.Utc);
        var half = whole.AddMilliseconds(500);
        var later = whole.AddSeconds(1);

        await storeOneAsync(name, later);
        await storeOneAsync(name, whole);
        await storeOneAsync(name, half);
        await storeOneAsync(name, whole);

        await using var query = theStore.QuerySession();

        var ascending = await query.Query<Bug1208Doc>()
            .Where(x => x.Name == name)
            .OrderBy(x => x.CreatedAt)
            .Select(x => new { x.Name, x.CreatedAt })
            .Distinct()
            .ToListAsync(Ct);

        ascending.Select(x => x.CreatedAt).ShouldBe([whole, half, later]);
        ascending.ShouldAllBe(x => x.CreatedAt.Kind == DateTimeKind.Utc);

        var descending = await query.Query<Bug1208Doc>()
            .Where(x => x.Name == name)
            .Select(x => new { x.Name, x.CreatedAt })
            .Distinct()
            .OrderByDescending(x => x.CreatedAt)
            .ToListAsync(Ct);

        descending.Select(x => x.CreatedAt).ShouldBe([later, half, whole]);
        descending.ShouldAllBe(x => x.CreatedAt.Kind == DateTimeKind.Utc);

        (await query.Query<Bug1208Doc>()
            .Where(x => x.Name == name)
            .OrderBy(x => x.CreatedAt)
            .Select(x => new { x.Name, x.CreatedAt })
            .Distinct()
            .CountAsync(Ct)).ShouldBe(3);
    }

    [Fact]
    public async Task a_group_by_key_keeps_the_kind()
    {
        var doc = await storeOneAsync();

        await using var query = theStore.QuerySession();
        var simple = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id)
            .GroupBy(x => x.CreatedAt)
            .Select(g => new { g.Key, Count = g.Count() })
            .SingleAsync(Ct);

        shouldBeUtc(simple.Key, CreatedAt);
        simple.Count.ShouldBe(1);

        var composite = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id)
            .GroupBy(x => new { x.CreatedAt, x.ClosedAt, x.ReopenedAt, x.Child.SeenAt })
            .Select(g => new { g.Key.CreatedAt, g.Key.ClosedAt, g.Key.ReopenedAt, g.Key.SeenAt, Count = g.Count() })
            .SingleAsync(Ct);

        shouldBeUtc(composite.CreatedAt, CreatedAt);
        shouldBeUtc(composite.ClosedAt!.Value, ClosedAt);
        composite.ReopenedAt.ShouldBeNull();
        shouldBeUtc(composite.SeenAt, SeenAt);
    }

    [Fact]
    public async Task a_group_by_still_groups_and_orders_by_the_date()
    {
        var name = "grouped-" + Guid.NewGuid().ToString("N")[..8];
        var whole = new DateTime(2026, 11, 23, 10, 0, 0, DateTimeKind.Utc);
        var half = whole.AddMilliseconds(500);

        await storeOneAsync(name, half);
        await storeOneAsync(name, whole);
        await storeOneAsync(name, whole);

        await using var query = theStore.QuerySession();
        var groups = await query.Query<Bug1208Doc>()
            .Where(x => x.Name == name)
            .GroupBy(x => x.CreatedAt)
            .OrderBy(g => g.Key)
            .Select(g => new { g.Key, Count = g.Count() })
            .ToListAsync(Ct);

        groups.Select(x => (x.Key, x.Count)).ShouldBe([(whole, 2), (half, 1)]);
        groups.ShouldAllBe(x => x.Key.Kind == DateTimeKind.Utc);
    }

    [Fact]
    public async Task a_streamed_group_by_keeps_the_kind()
    {
        var doc = await storeOneAsync();

        await using var query = theStore.QuerySession();
        var json = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id)
            .GroupBy(x => x.CreatedAt)
            .Select(g => new { g.Key, Count = g.Count() })
            .ToJsonArrayAsync(Ct);

        var row = JsonDocument.Parse(json).RootElement.EnumerateArray().Single();
        shouldBeUtc(row.GetProperty("key").GetDateTime(), CreatedAt);
    }

    [Fact]
    public async Task filtering_and_ordering_on_the_member_still_work_next_to_a_streamed_projection()
    {
        Assert.SkipUnless(ConnectionSource.SupportsNativeJson,
            "Streaming a Select as JSON needs SQL Server 2025 native JSON.");

        var doc = await storeOneAsync();

        await using var query = theStore.QuerySession();
        var json = await query.Query<Bug1208Doc>()
            .Where(x => x.Id == doc.Id && x.CreatedAt >= CreatedAt.AddHours(-1) && x.CreatedAt < CreatedAt.AddHours(1))
            .OrderBy(x => x.CreatedAt)
            .Select(x => new { x.Name, x.CreatedAt })
            .ToJsonArrayAsync(Ct);

        var row = JsonDocument.Parse(json).RootElement.EnumerateArray().Single();
        row.GetProperty("name").GetString().ShouldBe(doc.Name);
        shouldBeUtc(row.GetProperty("createdAt").GetDateTime(), CreatedAt);
    }
}
