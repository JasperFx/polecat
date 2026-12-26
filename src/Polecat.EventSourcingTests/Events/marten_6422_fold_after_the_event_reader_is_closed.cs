using JasperFx.Events;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Polecat.Linq;
using Polecat.Projections;
using Polecat.Tests.Harness;
using Polecat.TestUtils;

namespace Polecat.Tests.Events;

public record Marten6422Counted;

public class Marten6422Reference
{
    public Guid Id { get; set; }
}

public class Marten6422Tally
{
    public Guid Id { get; set; }
    public int Counted { get; set; }
    public int References { get; set; }
}

/// <summary>
///     A fold that reads through the session it is given, as a projection that looks up reference data does
/// </summary>
public class Marten6422TallyProjection : SingleStreamProjection<Marten6422Tally, Guid>
{
    public override async ValueTask<Marten6422Tally?> EvolveAsync(Marten6422Tally? snapshot, Guid id,
        IQuerySession session, IEvent e, CancellationToken cancellation)
    {
        snapshot ??= new Marten6422Tally { Id = id };
        snapshot.Counted++;
        snapshot.References = await session.Query<Marten6422Reference>().CountAsync(cancellation);
        return snapshot;
    }
}

public enum Marten6422Fetch
{
    FetchForWriting,
    FetchForWritingWithExpectedVersion,
    FetchForExclusiveWriting,
    FetchLatest,
    AggregateStream
}

/// <summary>
///     marten#6422 parity: Marten folded a fetched stream while the reader that read its events was still open on
///     the session's connection, so a fold that queries the session needed a second pooled connection beside it, or,
///     inside a transaction, failed because the session's only connection was busy. One pooled connection and MARS off,
///     so a fold that ran with the reader still open could neither borrow a second connection nor share the first.
/// </summary>
public class marten_6422_fold_after_the_event_reader_is_closed : OneOffConfigurationsContext
{
    [Theory]
    [InlineData(ProjectionLifecycle.Live, Marten6422Fetch.FetchForWriting)]
    [InlineData(ProjectionLifecycle.Live, Marten6422Fetch.FetchForWritingWithExpectedVersion)]
    [InlineData(ProjectionLifecycle.Live, Marten6422Fetch.FetchForExclusiveWriting)]
    [InlineData(ProjectionLifecycle.Live, Marten6422Fetch.FetchLatest)]
    [InlineData(ProjectionLifecycle.Live, Marten6422Fetch.AggregateStream)]
    [InlineData(ProjectionLifecycle.Async, Marten6422Fetch.FetchForWriting)]
    [InlineData(ProjectionLifecycle.Async, Marten6422Fetch.FetchForWritingWithExpectedVersion)]
    [InlineData(ProjectionLifecycle.Async, Marten6422Fetch.FetchForExclusiveWriting)]
    [InlineData(ProjectionLifecycle.Async, Marten6422Fetch.FetchLatest)]
    public async Task a_fold_that_queries_the_session_needs_one_connection(ProjectionLifecycle lifecycle,
        Marten6422Fetch fetch)
    {
        var ct = TestContext.Current.CancellationToken;

        ConfigureStore(opts =>
        {
            opts.ConnectionString = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
            {
                MaxPoolSize = 1,
                ConnectTimeout = 3,
                MultipleActiveResultSets = false,
                ApplicationName = $"polecat-marten-6422-{Guid.NewGuid():N}"
            }.ConnectionString;
            opts.Projections.Add(new Marten6422TallyProjection(), lifecycle);
            opts.Schema.For<Marten6422Reference>();
        });

        var streamId = Guid.NewGuid();
        await using (var setup = theStore.LightweightSession())
        {
            setup.Store(new Marten6422Reference { Id = Guid.NewGuid() });
            setup.Store(new Marten6422Reference { Id = Guid.NewGuid() });
            setup.Events.StartStream<Marten6422Tally>(streamId, new Marten6422Counted(), new Marten6422Counted(),
                new Marten6422Counted());
            await setup.SaveChangesAsync(ct);
        }

        await using var session = theStore.LightweightSession();

        var tally = fetch switch
        {
            Marten6422Fetch.FetchForWriting =>
                (await session.Events.FetchForWriting<Marten6422Tally>(streamId, ct)).Aggregate,
            Marten6422Fetch.FetchForWritingWithExpectedVersion =>
                (await session.Events.FetchForWriting<Marten6422Tally>(streamId, 3, ct)).Aggregate,
            Marten6422Fetch.FetchForExclusiveWriting =>
                (await session.Events.FetchForExclusiveWriting<Marten6422Tally>(streamId, ct)).Aggregate,
            Marten6422Fetch.FetchLatest => await session.Events.FetchLatest<Marten6422Tally>(streamId, ct),
            Marten6422Fetch.AggregateStream =>
                await session.Events.AggregateStreamAsync<Marten6422Tally>(streamId, token: ct),
            _ => throw new ArgumentOutOfRangeException(nameof(fetch))
        };

        tally.ShouldNotBeNull();
        tally.Counted.ShouldBe(3);
        tally.References.ShouldBe(2);
    }
}
