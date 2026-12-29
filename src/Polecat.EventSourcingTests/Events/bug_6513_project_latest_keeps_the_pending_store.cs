using JasperFx.Events;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public record Bug6513Bumped;

public class Bug6513Counter
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public string Note { get; set; } = string.Empty;

    public void Apply(Bug6513Bumped _) => Count++;
}

/// <summary>
///     marten#6513: when <c>ProjectLatest</c> folds onto the document an identity session tracks for an Inline aggregate,
///     it lets go of that document in the identity map and the session's tracking only, as Marten's
///     <c>EjectFoldedInstance</c> does. A <c>Store()</c> of the document still pending in the session stays queued.
/// </summary>
/// <remarks>
///     The database outcome is pinned by the shared fact
///     <c>a_pending_store_of_the_inline_document_does_not_survive_project_latest_and_the_commit</c> (JasperFx 3.43.1):
///     the inline projection's write at <c>SaveChangesAsync()</c> lands after the <c>Store()</c>, so the
///     <c>Store()</c>'s changes are not committed. This pins the unit of work, which the shared fact cannot see.
/// </remarks>
public class bug_6513_project_latest_keeps_the_pending_store : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task<Guid> startCounterAsync()
    {
        ConfigureStore(opts => opts.Projections.Snapshot<Bug6513Counter>(SnapshotLifecycle.Inline));
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        var id = Guid.NewGuid();
        await using var start = theStore.LightweightSession();
        start.Events.StartStream<Bug6513Counter>(id, new Bug6513Bumped());
        await start.SaveChangesAsync(Ct);
        return id;
    }

    private static bool hasPendingStoreOfTheCounter(IDocumentSession session)
        => session.PendingChanges.Operations.Any(op => op.DocumentType == typeof(Bug6513Counter));

    [Fact]
    public async Task a_pending_store_of_the_loaded_document_stays_queued_after_project_latest()
    {
        var id = await startCounterAsync();

        await using (var session = theStore.IdentitySession())
        {
            var loaded = await session.LoadAsync<Bug6513Counter>(id, Ct);
            loaded!.Count = 10;
            session.Store(loaded);
            session.Events.Append(id, new Bug6513Bumped());

            hasPendingStoreOfTheCounter(session).ShouldBeTrue();

            var latest = await session.Events.ProjectLatest<Bug6513Counter>(id, Ct);
            latest!.Count.ShouldBe(11);
            latest.ShouldBeSameAs(loaded);

            hasPendingStoreOfTheCounter(session).ShouldBeTrue();

            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<Bug6513Counter>(id, Ct))!.Count.ShouldBe(2);
    }

    [Fact]
    public async Task a_pending_store_of_a_new_instance_stays_queued_after_project_latest()
    {
        var id = await startCounterAsync();

        await using (var session = theStore.IdentitySession())
        {
            session.Store(new Bug6513Counter { Id = id, Count = 10, Note = "stored" });
            session.Events.Append(id, new Bug6513Bumped());

            (await session.Events.ProjectLatest<Bug6513Counter>(id, Ct))!.Count.ShouldBe(11);

            hasPendingStoreOfTheCounter(session).ShouldBeTrue();

            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        var stored = await query.LoadAsync<Bug6513Counter>(id, Ct);
        stored!.Count.ShouldBe(2);
        stored.Note.ShouldBe(string.Empty);
    }
}
