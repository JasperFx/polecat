using System.Data;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Projections;

public record Bug1266Incremented(Guid Id);

public partial class Bug1266Aggregate
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public long Version { get; set; }

    public void Apply(Bug1266Incremented _)
    {
        Count++;
        Version++;
    }
}

/// <summary>
///     #1266, the port of marten#6411. With <c>UseIdentityMapForAggregates = false</c>, Marten's inline snapshot read
///     its baseline on a connection of its own, so inside a transaction that outlived <c>SaveChangesAsync()</c> the
///     second save could not see the snapshot the first one wrote and overwrote it with a stale count. Polecat has no
///     caller-owned transaction (<c>SessionOptions.ForTransaction</c> or an enlisted <c>TransactionScope</c>); the
///     nearest it has is a session above <c>ReadCommitted</c>, which holds a transaction across its commands. It reads a
///     projection's baseline through the session's own query-only storage, on the session's connection, so every
///     arrangement here is expected to pass: this pins it.
/// </summary>
public class Bug_1266_inline_snapshot_across_saves_in_one_session : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(DocumentTracking.None, IsolationLevel.ReadCommitted)]
    [InlineData(DocumentTracking.IdentityOnly, IsolationLevel.ReadCommitted)]
    [InlineData(DocumentTracking.None, IsolationLevel.Serializable)]
    [InlineData(DocumentTracking.IdentityOnly, IsolationLevel.Serializable)]
    public async Task inline_snapshot_sees_an_earlier_save_in_the_same_session(DocumentTracking tracking,
        IsolationLevel isolation)
    {
        ConfigureStore(opts =>
        {
            opts.Projections.UseIdentityMapForAggregates = false;
            opts.Projections.Snapshot<Bug1266Aggregate>(SnapshotLifecycle.Inline);
        });

        var id = Guid.NewGuid();
        await using (var seed = theStore.LightweightSession())
        {
            seed.Events.StartStream<Bug1266Aggregate>(id, new Bug1266Incremented(id));
            await seed.SaveChangesAsync(Ct);
        }

        await using (var session = theStore.OpenSession(new SessionOptions
                     {
                         Tracking = tracking, IsolationLevel = isolation
                     }))
        {
            var aggregate = await session.LoadAsync<Bug1266Aggregate>(id, Ct);
            aggregate.ShouldNotBeNull();
            aggregate.Count.ShouldBe(1);

            var first = new Bug1266Incremented(id);
            aggregate.Apply(first);
            session.Events.Append(id, aggregate.Version, first);
            await session.SaveChangesAsync(Ct);

            var second = new Bug1266Incremented(id);
            aggregate.Apply(second);
            session.Events.Append(id, aggregate.Version, second);
            await session.SaveChangesAsync(Ct);
        }

        await using var verify = theStore.QuerySession();
        var stored = await verify.LoadAsync<Bug1266Aggregate>(id, Ct);
        var rebuilt = await verify.Events.AggregateStreamAsync<Bug1266Aggregate>(id, token: Ct);

        rebuilt.ShouldNotBeNull().Count.ShouldBe(3);
        stored.ShouldNotBeNull().Count.ShouldBe(3);
    }
}
