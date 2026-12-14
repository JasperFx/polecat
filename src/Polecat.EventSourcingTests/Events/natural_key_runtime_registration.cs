#nullable enable
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events.NaturalKeyRuntime;

public sealed record LockerCode(string Value);

public sealed record LockerAssigned(Guid Id, string Code);

public sealed record LockerOpened;

public sealed record UnrelatedThingHappened(string Name);

public sealed class Locker
{
    public Guid Id { get; set; }

    [NaturalKey]
    public LockerCode Code { get; set; } = null!;

    public int Openings { get; set; }

    [NaturalKeySource]
    public void Apply(LockerAssigned e)
    {
        Id = e.Id;
        Code = new LockerCode(e.Code);
    }

    public void Apply(LockerOpened e) => Openings++;
}

/// <summary>
///     marten#6298 parity: the first fetch by an owned natural key registers an Inline snapshot after the store is built
///     (#1131), and after a save has already built the store's inline projections and ensured its event store schema.
///     The projection still runs inline on the next save, and its natural key table is still created. Polecat already
///     had both through #1131's schema forget and #1217's generation-checked inline set; this pins it.
/// </summary>
public class natural_key_runtime_registration : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task a_projection_registered_after_the_first_save_still_runs_inline_and_gets_its_table()
    {
        ConfigureStore(_ => { });

        // Builds the store's inline projections and its event store schema before the natural key projection exists
        await using (var first = theStore.LightweightSession())
        {
            first.Events.StartStream(Guid.NewGuid(), new UnrelatedThingHappened("first"));
            await first.SaveChangesAsync(Ct);
        }

        var code = new LockerCode("L-1");
        await using (var session = theStore.LightweightSession())
        {
            var stream = await session.Events.FetchForWriting<Locker, LockerCode>(code, Ct);
            stream.Aggregate.ShouldBeNull();
        }

        await using (var session = theStore.LightweightSession())
        {
            var id = Guid.NewGuid();
            session.Events.StartStream<Locker>(id, new LockerAssigned(id, code.Value), new LockerOpened());
            await session.SaveChangesAsync(Ct);
        }

        await using (var session = theStore.LightweightSession())
        {
            var latest = await session.Events.FetchLatest<Locker, LockerCode>(code, Ct);
            latest.ShouldNotBeNull().Openings.ShouldBe(1);

            // The inline snapshot ran too
            (await session.LoadAsync<Locker>(latest.Id, Ct)).ShouldNotBeNull().Openings.ShouldBe(1);
        }

        // The lookup table was created and written, even though the event store schema was ensured before the projection existed
        var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM [natural_key_runtime_registration].[pc_natural_key_locker]";
        ((int)(await cmd.ExecuteScalarAsync(Ct))!).ShouldBe(1);
    }
}
