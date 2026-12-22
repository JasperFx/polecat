using Polecat.Tests.Harness;

namespace Polecat.Tests.Batching;

public class DailyTally
{
    public DateOnly Id { get; set; }
    public int Count { get; set; }
}

public readonly record struct TallyDay(DateOnly Value);

public class WrappedDailyTally
{
    public TallyDay Id { get; set; }
    public int Count { get; set; }
}

/// <summary>
///     #1247 (wolverine#6747): a document keyed by a <see cref="DateOnly" />, raw or wrapped, can join a batched query
///     through <c>IBatchedQuery.Load&lt;T&gt;(DateOnly)</c> rather than being loaded on its own.
/// </summary>
[Collection("integration")]
public class batch_load_by_date_only_tests : IntegrationContext
{
    public batch_load_by_date_only_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    [Fact]
    public async Task a_raw_date_only_id_loads_in_a_batch()
    {
        var token = TestContext.Current.CancellationToken;
        var day = new DateOnly(2026, 12, 21);

        theSession.Store(new DailyTally { Id = day, Count = 3 });
        theSession.Store(new DailyTally { Id = day.AddDays(1), Count = 5 });
        await theSession.SaveChangesAsync(token);

        #region sample_polecat_batch_load_by_date_only
        await using var query = theStore.QuerySession();
        var batch = query.CreateBatchQuery();

        var tally = batch.Load<DailyTally>(new DateOnly(2026, 12, 21));
        var missing = batch.Load<DailyTally>(new DateOnly(2026, 1, 1));

        await batch.Execute(token);
        #endregion

        (await tally).ShouldNotBeNull().Count.ShouldBe(3);
        (await missing).ShouldBeNull();
    }

    [Fact]
    public async Task a_wrapped_date_only_id_loads_in_a_batch_by_its_date()
    {
        var token = TestContext.Current.CancellationToken;
        var day = new DateOnly(2026, 12, 22);

        theSession.Store(new WrappedDailyTally { Id = new TallyDay(day), Count = 7 });
        await theSession.SaveChangesAsync(token);

        await using var query = theStore.QuerySession();
        var batch = query.CreateBatchQuery();

        var tally = batch.Load<WrappedDailyTally>(day);

        await batch.Execute(token);

        var loaded = (await tally).ShouldNotBeNull();
        loaded.Id.ShouldBe(new TallyDay(day));
        loaded.Count.ShouldBe(7);
    }
}
