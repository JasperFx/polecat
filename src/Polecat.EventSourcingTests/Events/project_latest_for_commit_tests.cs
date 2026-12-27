using JasperFx.Events;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

#region sample_polecat_project_latest_for_commit_aggregate

public record CommitShipmentStarted(string Origin);

public record CommitShipmentScanned(string Location);

// Copies the metadata of the last event it applied
public partial record CommitShipment
{
    public Guid Id { get; set; }
    public int Scans { get; set; }
    public Guid LastEventId { get; set; }
    public long LastEventVersion { get; set; }
    public DateTimeOffset LastModified { get; set; }
    public string? LastModifiedBy { get; set; }
    public string? CorrelationId { get; set; }
    public string? CausationId { get; set; }
    public string? TenantId { get; set; }

    public static CommitShipment Create(IEvent<CommitShipmentStarted> e) => new CommitShipment().track(e);

    public void Apply(IEvent<CommitShipmentScanned> e)
    {
        Scans++;
        track(e);
    }

    private CommitShipment track(IEvent e)
    {
        LastEventId = e.Id;
        LastEventVersion = e.Version;
        LastModified = e.Timestamp;
        LastModifiedBy = e.UserName;
        CorrelationId = e.CorrelationId;
        CausationId = e.CausationId;
        TenantId = e.TenantId;
        return this;
    }
}

#endregion

/// <summary>
///     #1145 (marten#6149): <c>ProjectLatestForCommit</c> returns the aggregate as <c>SaveChangesAsync()</c> will write
///     it, with the versions, ids, timestamps and metadata the commit gives the session's pending events, so it's
///     exactly what <c>FetchLatest</c> and live aggregation return once the session commits.
/// </summary>
public class project_latest_for_commit_tests : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private void configure(ProjectionLifecycle lifecycle, Action<StoreOptions>? also = null)
    {
        ConfigureStore(opts =>
        {
            opts.Events.EnableCorrelationId = true;
            opts.Events.EnableCausationId = true;
            opts.Events.EnableUserName = true;

            switch (lifecycle)
            {
                case ProjectionLifecycle.Inline:
                    opts.Projections.Snapshot<CommitShipment>(SnapshotLifecycle.Inline);
                    break;
                case ProjectionLifecycle.Async:
                    opts.Projections.Snapshot<CommitShipment>(SnapshotLifecycle.Async);
                    break;
            }

            also?.Invoke(opts);
        });
    }

    private static void stampMetadata(IDocumentSession session, string suffix)
    {
        session.LastModifiedBy = "user-" + suffix;
        session.CorrelationId = "correlation-" + suffix;
        session.CausationId = "causation-" + suffix;
    }

    private async Task<Guid> startShipmentAsync()
    {
        var id = Guid.NewGuid();
        await using var session = theStore.LightweightSession();
        stampMetadata(session, "seed");
        session.Events.StartStream<CommitShipment>(id, new CommitShipmentStarted("York"),
            new CommitShipmentScanned("Selby"));
        await session.SaveChangesAsync(Ct);
        return id;
    }

    // Long enough for the clock to move on, so a timestamp the commit stamped again would differ
    private static Task theClockMovesOn() => Task.Delay(50, Ct);

    /// <summary>
    ///     The documented usage. What the call and the commit agree on (versions, ids, timestamps, metadata, refusals,
    ///     ejecting) is <c>FetchLatestCompliance</c> since JasperFx 3.39 (#1283, jasperfx#1524).
    /// </summary>
    [Fact]
    public async Task the_documented_usage()
    {
        configure(ProjectionLifecycle.Live);
        var id = await startShipmentAsync();

        await using var session = theStore.LightweightSession();
        stampMetadata(session, "call");

        #region sample_polecat_project_latest_for_commit

        var stream = await session.Events.FetchForWriting<CommitShipment>(id);
        stream.AppendOne(new CommitShipmentScanned("Leeds"));

        // The aggregate as SaveChangesAsync() will write it, version, timestamps and metadata included
        var shipment = await session.Events.ProjectLatestForCommit<CommitShipment>(id);

        // ...store a response that carries it, in the same transaction

        await session.SaveChangesAsync();

        #endregion

        await using var query = theStore.LightweightSession();
        var stored = (await query.Events.FetchStreamAsync(id, token: Ct)).Last();

        shipment!.LastEventId.ShouldBe(stored.Id);
        shipment.LastEventVersion.ShouldBe(stored.Version);
        shipment.LastModifiedBy.ShouldBe("user-call");
    }

    [Fact]
    public async Task refuses_a_natural_key_without_touching_the_pending_events()
    {
        configure(ProjectionLifecycle.Live);
        var id = await startShipmentAsync();

        await using var session = theStore.LightweightSession();
        var stream = await session.Events.FetchForWriting<CommitShipment>(id, Ct);
        stream.AppendOne(new CommitShipmentScanned("Leeds"));

        var ex = await Should.ThrowAsync<InvalidOperationException>(async () =>
            await session.Events.ProjectLatestForCommit<CommitShipment>("SHIP-1", Ct));
        ex.Message.ShouldContain("natural key");

        session.PendingChanges.Streams.Single().Events.Single().Version.ShouldBe(0);
    }

    // Another writer commits an event, and the session then appends again with the expected version that accounts
    // for it. Without the pin the commit would succeed, writing the call's events one version later than the
    // aggregate it returned says.
    private async Task<IDocumentSession> appendAfterAnotherWriterAsync(Guid id, bool callAgain)
    {
        var session = theStore.LightweightSession();
        session.Events.Append(id, 3, new CommitShipmentScanned("Leeds"));
        await session.Events.ProjectLatestForCommit<CommitShipment>(id, Ct);

        await using (var other = theStore.LightweightSession())
        {
            other.Events.Append(id, new CommitShipmentScanned("Goole"));
            await other.SaveChangesAsync(Ct);
        }

        // Expecting the stream to be at 3 now: 5, less the two events this session has pending
        session.Events.Append(id, 5, new CommitShipmentScanned("Hull"));

        if (callAgain) await session.Events.ProjectLatestForCommit<CommitShipment>(id, Ct);

        return session;
    }

    [Fact]
    public async Task for_tenant_session_on_a_conjoined_store()
    {
        configure(ProjectionLifecycle.Inline, opts => opts.Events.TenancyStyle = TenancyStyle.Conjoined);

        var id = Guid.NewGuid();
        await using var session = theStore.LightweightSession(new SessionOptions { TenantId = "blue" });
        stampMetadata(session, "call");

        var red = session.ForTenant("red");
        red.Events.StartStream<CommitShipment>(id, new CommitShipmentStarted("York"),
            new CommitShipmentScanned("Leeds"));

        var returned = await red.Events.ProjectLatestForCommit<CommitShipment>(id, Ct);
        returned!.TenantId.ShouldBe("red");

        await theClockMovesOn();
        await session.SaveChangesAsync(Ct);

        await using var query = theStore.LightweightSession(new SessionOptions { TenantId = "red" });
        var latest = await query.Events.FetchLatest<CommitShipment>(id, Ct);
        returned.ShouldBe(latest);
    }
}
