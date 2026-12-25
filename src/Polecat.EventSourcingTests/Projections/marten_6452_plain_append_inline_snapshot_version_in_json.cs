using JasperFx.Events.Projections;
using Polecat.Linq;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Projections;

public record Marten6452Started;

public record Marten6452Moved;

public class Marten6452Thing
{
    public Guid Id { get; set; }
    public int Moves { get; set; }
    public int Version { get; set; }

    public static Marten6452Thing Create(Marten6452Started _) => new();

    public void Apply(Marten6452Moved _) => Moves++;
}

/// <summary>
///     marten#6452 parity: under quick append (Polecat's only append mode) a plain <c>Events.Append(id, ...)</c>, with no <c>StartStream</c> and no
///     fetch for writing, left Marten's <c>Inline</c> snapshot's version at 0 in the stored JSON, while the version
///     column held the stream's version. Anything that reads the JSON rather than the column (a LINQ filter or a
///     <c>Select</c> of the member, raw JSON) saw 0. <c>Select</c> of the member reads it out of the JSON here too.
/// </summary>
public class marten_6452_plain_append_inline_snapshot_version_in_json : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task the_stored_json_carries_the_stream_version()
    {
        ConfigureStore(opts => opts.Projections.Snapshot<Marten6452Thing>(SnapshotLifecycle.Inline));

        var id = Guid.NewGuid();

        // a new stream, through a plain Append rather than StartStream
        await using (var session = theStore.LightweightSession())
        {
            session.Events.Append(id, new Marten6452Started(), new Marten6452Moved());
            await session.SaveChangesAsync(Ct);
        }

        (await versionInTheJson(id)).ShouldBe(2);

        // an existing stream
        await using (var session = theStore.LightweightSession())
        {
            session.Events.Append(id, new Marten6452Moved());
            await session.SaveChangesAsync(Ct);
        }

        (await versionInTheJson(id)).ShouldBe(3);

        await using var query = theStore.QuerySession();
        (await query.Query<Marten6452Thing>().Where(x => x.Id == id && x.Version == 3).CountAsync(Ct)).ShouldBe(1);
        (await query.LoadAsync<Marten6452Thing>(id, Ct)).ShouldNotBeNull().Version.ShouldBe(3);
    }

    private async Task<int> versionInTheJson(Guid id)
    {
        await using var query = theStore.QuerySession();
        return await query.Query<Marten6452Thing>().Where(x => x.Id == id).Select(x => x.Version).SingleAsync(Ct);
    }
}
