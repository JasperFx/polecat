using System.Linq.Expressions;
using JasperFx;
using Polecat.Linq;
using Polecat.Tests.Harness;
using Vogen;

namespace Polecat.Tests.Linq;

[ValueObject<int>]
public readonly partial struct CompareRank;

[ValueObject<string>]
public readonly partial struct CompareCode;

[ValueObject<Guid>]
public readonly partial struct CompareDocId;

public class CompareToDoc
{
    public Guid Id { get; set; }
    public int Number { get; set; }
    public long Long { get; set; }
    public double Double { get; set; }
    public decimal Decimal { get; set; }
    public float Float { get; set; }
    public string Name { get; set; } = "";
    public DateTime Date { get; set; }
    public DateTimeOffset Stamp { get; set; }
    public DateOnly Day { get; set; }
    public Guid Other { get; set; }
    public CompareRank Rank { get; set; }
    public CompareCode Code { get; set; }
}

public class StrongIdCompareDoc
{
    public CompareDocId Id { get; set; }
    public int Position { get; set; }
}

/// <summary>
///     #1192, parity with Marten 10 (marten#4920, marten#5816): <c>a.CompareTo(b) op 0</c> translates to
///     <c>a op b</c> on any member SQL can compare, with the call on either side of the operator and the document
///     on either side of the call, and is refused against anything but the constant 0.
/// </summary>
public class compare_to_operator_tests : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Sorted the same way by .NET's Guid.CompareTo and by SQL Server's uniqueidentifier order: they differ
    // only in the last byte, which both compare (SQL Server compares the last six bytes first).
    private static Guid OrderedGuid(int i) => new(0, 0, 0, [0, 0, 0, 0, 0, 0, 0, (byte)i]);

    private CompareToDoc[] _docs = [];

    private async Task<IQuerySession> seedAsync()
    {
        ConfigureStore(_ => { });

        _docs = Enumerable.Range(1, 20).Select(i => new CompareToDoc
        {
            Id = Guid.NewGuid(),
            Number = i,
            Long = i * 1000L,
            Double = i * 1.5,
            Decimal = i * 2.5m,
            Float = i * 0.5f,
            Name = $"name-{i:D2}",
            Date = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddDays(i),
            Stamp = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).AddDays(i),
            Day = new DateOnly(2026, 1, 1).AddDays(i),
            Other = OrderedGuid(i),
            Rank = CompareRank.From(i),
            Code = CompareCode.From($"code-{i:D2}")
        }).ToArray();

        await using (var session = theStore.LightweightSession())
        {
            session.Store(_docs);
            await session.SaveChangesAsync(Ct);
        }

        var query = theStore.QuerySession();
        AsyncDisposables.Add(query);
        return query;
    }

    private async Task assertMatches(IQuerySession query, Expression<Func<CompareToDoc, bool>> filter)
    {
        var expected = _docs.Where(filter.Compile()).Select(x => x.Id).OrderBy(x => x).ToList();
        expected.ShouldNotBeEmpty();
        expected.Count.ShouldBeLessThan(_docs.Length);

        var actual = await query.Query<CompareToDoc>().Where(filter).Select(x => x.Id).ToListAsync(Ct);
        actual.OrderBy(x => x).ShouldBe(expected);
    }

    [Fact]
    public async Task int_compare_to_with_every_operator()
    {
        var query = await seedAsync();

        await assertMatches(query, x => x.Number.CompareTo(10) > 0);
        await assertMatches(query, x => x.Number.CompareTo(10) >= 0);
        await assertMatches(query, x => x.Number.CompareTo(10) < 0);
        await assertMatches(query, x => x.Number.CompareTo(10) <= 0);
        await assertMatches(query, x => x.Number.CompareTo(10) == 0);
        await assertMatches(query, x => x.Number.CompareTo(10) != 0);
    }

    [Fact]
    public async Task the_other_primitives()
    {
        var query = await seedAsync();
        var date = new DateTime(2026, 1, 11, 0, 0, 0, DateTimeKind.Utc);
        var stamp = new DateTimeOffset(2026, 1, 11, 0, 0, 0, TimeSpan.Zero);

        await assertMatches(query, x => x.Long.CompareTo(7000L) >= 0);
        await assertMatches(query, x => x.Double.CompareTo(15.0) < 0);
        await assertMatches(query, x => x.Decimal.CompareTo(25.0m) > 0);
        await assertMatches(query, x => x.Float.CompareTo(5.0f) < 0);
        await assertMatches(query, x => x.Date.CompareTo(date) > 0);
        await assertMatches(query, x => x.Stamp.CompareTo(stamp) <= 0);
        await assertMatches(query, x => x.Day.CompareTo(new DateOnly(2026, 1, 8)) < 0);
    }

    [Fact]
    public async Task string_compare_to()
    {
        var query = await seedAsync();

        await assertMatches(query, x => x.Name.CompareTo("name-10") > 0);
        await assertMatches(query, x => x.Name.CompareTo("name-10") <= 0);
        await assertMatches(query, x => x.Name.CompareTo("name-10") == 0);
    }

    [Fact]
    public async Task guid_compare_to()
    {
        var query = await seedAsync();

        await assertMatches(query, x => x.Other.CompareTo(OrderedGuid(15)) < 0);
        await assertMatches(query, x => x.Other.CompareTo(OrderedGuid(15)) >= 0);
    }

    [Fact]
    public async Task the_call_can_sit_on_either_side_of_the_operator()
    {
        var query = await seedAsync();

        await assertMatches(query, x => 0 < x.Number.CompareTo(10));
        await assertMatches(query, x => 0 >= x.Number.CompareTo(10));
        await assertMatches(query, x => 0 == x.Name.CompareTo("name-04"));
    }

    [Fact]
    public async Task the_document_can_sit_on_either_side_of_the_call()
    {
        var query = await seedAsync();

        await assertMatches(query, x => 10.CompareTo(x.Number) > 0);
        await assertMatches(query, x => "name-10".CompareTo(x.Name) <= 0);
        await assertMatches(query, x => OrderedGuid(15).CompareTo(x.Other) > 0);
        await assertMatches(query, x => 0 > 10.CompareTo(x.Number));
    }

    [Fact]
    public async Task compare_to_composes_with_other_predicates()
    {
        var query = await seedAsync();

        await assertMatches(query, x => x.Number.CompareTo(5) > 0 && x.Number.CompareTo(15) < 0);
        await assertMatches(query, x => !(x.Number.CompareTo(5) > 0) || x.Name.CompareTo("name-19") >= 0);
    }

    [Fact]
    public async Task value_type_members()
    {
        var query = await seedAsync();
        var rank = CompareRank.From(12);
        var code = CompareCode.From("code-07");

        await assertMatches(query, x => x.Rank.CompareTo(rank) > 0);
        await assertMatches(query, x => rank.CompareTo(x.Rank) > 0);
        await assertMatches(query, x => x.Code.CompareTo(code) <= 0);

        // Through the inner value, as Marten 10 takes it. Vogen's own CompareTo(object) throws on that one, so
        // these have no in-memory twin to check against.
        (await query.Query<CompareToDoc>().Where(x => x.Rank.CompareTo((object)12) < 0).CountAsync(Ct)).ShouldBe(11);
        (await query.Query<CompareToDoc>().Where(x => x.Code.CompareTo((object)"code-07") > 0).CountAsync(Ct))
            .ShouldBe(13);
    }

    [Fact]
    public async Task strong_typed_id_keyset_paging()
    {
        ConfigureStore(_ => { });

        var ids = Enumerable.Range(1, 7).Select(i => CompareDocId.From(OrderedGuid(i))).ToArray();
        await using (var session = theStore.LightweightSession())
        {
            session.Store(ids.Select((id, i) => new StrongIdCompareDoc { Id = id, Position = i }).ToArray());
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();

        var all = await query.Query<StrongIdCompareDoc>().OrderBy(x => x.Id).Select(x => x.Id).ToListAsync(Ct);

        var paged = new List<CompareDocId>();
        CompareDocId? cursor = null;
        while (true)
        {
            var source = query.Query<StrongIdCompareDoc>();
            var page = cursor is { } after
                ? await source.Where(x => x.Id.CompareTo(after) > 0).OrderBy(x => x.Id).Take(3).ToListAsync(Ct)
                : await source.OrderBy(x => x.Id).Take(3).ToListAsync(Ct);

            if (page.Count == 0) break;

            paged.AddRange(page.Select(x => x.Id));
            cursor = page[^1].Id;
        }

        paged.ShouldBe(all);
        paged.Count.ShouldBe(ids.Length);

        var pivot = ids[3];
        (await query.Query<StrongIdCompareDoc>().Where(x => x.Id.CompareTo(pivot) < 0).CountAsync(Ct)).ShouldBe(3);
        (await query.Query<StrongIdCompareDoc>().Where(x => pivot.CompareTo(x.Id) < 0).CountAsync(Ct)).ShouldBe(3);
        (await query.Query<StrongIdCompareDoc>().Where(x => x.Id.CompareTo(pivot) == 0).CountAsync(Ct)).ShouldBe(1);

        // The inner value is taken too
        object inner = pivot.Value;
        (await query.Query<StrongIdCompareDoc>().Where(x => x.Id.CompareTo(inner) <= 0).CountAsync(Ct)).ShouldBe(4);
    }

    [Fact]
    public async Task compare_to_against_anything_but_zero_is_refused()
    {
        var query = await seedAsync();
        var one = 1;

        await Should.ThrowAsync<BadLinqExpressionException>(() =>
            query.Query<CompareToDoc>().Where(x => x.Number.CompareTo(10) > 1).ToListAsync(Ct));
        await Should.ThrowAsync<BadLinqExpressionException>(() =>
            query.Query<CompareToDoc>().Where(x => x.Number.CompareTo(10) == -1).ToListAsync(Ct));
        await Should.ThrowAsync<BadLinqExpressionException>(() =>
            query.Query<CompareToDoc>().Where(x => one < x.Number.CompareTo(10)).ToListAsync(Ct));

        // Compared with another value of the row
        await Should.ThrowAsync<BadLinqExpressionException>(() =>
            query.Query<CompareToDoc>().Where(x => x.Number.CompareTo(10) > x.Long).ToListAsync(Ct));
    }

    [Fact]
    public async Task compare_to_used_as_a_value_is_refused()
    {
        var query = await seedAsync();

        // Not compared at all: the result of CompareTo() has no SQL form
        await Should.ThrowAsync<BadLinqExpressionException>(() =>
            query.Query<CompareToDoc>().Where(x => x.Number.CompareTo(10) + 1 > 0).ToListAsync(Ct));
        await Should.ThrowAsync<BadLinqExpressionException>(() =>
            query.Query<CompareToDoc>().OrderBy(x => x.Number.CompareTo(10)).ToListAsync(Ct));
    }
}
