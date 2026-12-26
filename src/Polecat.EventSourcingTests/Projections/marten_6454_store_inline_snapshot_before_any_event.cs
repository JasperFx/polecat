using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Projections;

public class Marten6454Thing
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
    public int Version { get; set; }

    public static Marten6454Thing Create(Marten6452Started _) => new();
}

/// <summary>
///     marten#6454 parity: Marten's insert for an <c>Inline</c> single-stream snapshot type reads the stream's version
///     from the streams table, so storing a snapshot directly on an empty schema, before any event had been appended,
///     failed because nothing had created the event tables. Polecat's document write does not read the streams table;
///     this pins that a snapshot type can be stored, loaded and then projected onto on an empty schema.
/// </summary>
public class marten_6454_store_inline_snapshot_before_any_event : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task a_snapshot_type_can_be_stored_before_any_event_is_appended()
    {
        ConfigureStore(opts => opts.Projections.Snapshot<Marten6454Thing>(SnapshotLifecycle.Inline));

        var id = Guid.NewGuid();

        await using (var query = theStore.QuerySession())
        {
            (await query.LoadAsync<Marten6454Thing>(id, Ct)).ShouldBeNull();
        }

        await using (var session = theStore.LightweightSession())
        {
            session.Store(new Marten6454Thing { Id = id, Name = "seeded" });
            await session.SaveChangesAsync(Ct);
        }

        await using (var query = theStore.QuerySession())
        {
            (await query.LoadAsync<Marten6454Thing>(id, Ct)).ShouldNotBeNull().Name.ShouldBe("seeded");
        }

        // and the event store still comes up afterwards for the same type
        var streamId = Guid.NewGuid();
        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream<Marten6454Thing>(streamId, new Marten6452Started());
            await session.SaveChangesAsync(Ct);
        }

        await using (var query = theStore.QuerySession())
        {
            (await query.LoadAsync<Marten6454Thing>(streamId, Ct)).ShouldNotBeNull().Version.ShouldBe(1);
        }
    }
}
