#nullable enable
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

#region sample_polecat_identity_from_tag_events

// The tag type: a strong-typed identifier wrapping one value
public record MemberId(Guid Value);

// Every event that's about a library member says which one
public interface IMemberEvent
{
    Guid Member { get; }
}

// Each loan is its own stream
public record BookBorrowed(Guid Member, string Title) : IMemberEvent;
public record BookReturned(Guid Member, string Title) : IMemberEvent;

// And so is each fine
public record FineIssued(Guid Member, decimal Amount) : IMemberEvent;
public record FinePaid(Guid Member, decimal Amount) : IMemberEvent;

#endregion

#region sample_polecat_identity_from_tag_projection

public class MemberActivity
{
    public Guid Id { get; set; }
    public int BooksBorrowed { get; set; }
    public int BooksOut { get; set; }
    public decimal FinesOwed { get; set; }
}

public partial class MemberActivityProjection : MultiStreamProjection<MemberActivity, Guid>
{
    public MemberActivityProjection()
    {
        // Every event tagged with a MemberId goes to the member the tag names,
        // whichever stream it was appended to
        IdentityFromTag<MemberId>();
    }

    public void Apply(BookBorrowed e, MemberActivity activity)
    {
        activity.BooksBorrowed++;
        activity.BooksOut++;
    }

    public void Apply(BookReturned e, MemberActivity activity) => activity.BooksOut--;

    public void Apply(FineIssued e, MemberActivity activity) => activity.FinesOwed += e.Amount;

    public void Apply(FinePaid e, MemberActivity activity) => activity.FinesOwed -= e.Amount;
}

#endregion

/// <summary>
///     #1179: the executable source of the <c>IdentityFromTag&lt;TTag&gt;()</c> samples in <c>docs/events/dcb.md</c>,
///     inline, async and through a rebuild. The store-neutral behaviour is pinned by the shared
///     <c>DcbIdentityFromTagCompliance</c> suite.
/// </summary>
[Collection("integration")]
public class identity_from_tag_documentation_samples : IntegrationContext
{
    private const string Schema = "identity_from_tag_samples";

    private static readonly TimeSpan Generous = TimeSpan.FromSeconds(60);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private readonly Guid alice = Guid.NewGuid();
    private readonly Guid bob = Guid.NewGuid();

    public identity_from_tag_documentation_samples(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static void tagMembersWithARule(StoreOptions opts)
    {
        #region sample_polecat_identity_from_tag_with_a_tag_rule

        // One tag table, pc_event_tag_member
        opts.Events.RegisterTagType<MemberId>("member");

        // Tag every member event with its member when the event is built,
        // whatever stream it goes to
        opts.Events.TagWith<IMemberEvent>(e => new MemberId(e.Member));

        #endregion
    }

    private static void tagMembersWithTagEventsBy(StoreOptions opts)
    {
        #region sample_polecat_identity_from_tag_with_tag_events_by

        opts.Events.RegisterTagType<MemberId>("member");

        // The same tags, from one place that knows what every event is about
        opts.Events.TagEventsBy(data => data switch
        {
            IMemberEvent e => [new MemberId(e.Member)],
            _ => Array.Empty<object>()
        });

        #endregion
    }

    private async Task configureAsync(Action<StoreOptions> configure)
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = Schema;
            configure(opts);
        });

        // A rebuild replays every event in the schema, so start from none
        await theStore.Advanced.Clean.DeleteAllEventDataAsync(Token);
    }

    private async Task appendLibraryActivityAsync()
    {
        #region sample_polecat_identity_from_tag_appending_across_streams

        await using var session = theStore.LightweightSession();

        // Alice borrows two books and returns one. Every loan is a separate stream
        var dune = session.Events.StartStream(new BookBorrowed(alice, "Dune")).Id;
        session.Events.StartStream(new BookBorrowed(alice, "Emma"));
        session.Events.Append(dune, new BookReturned(alice, "Dune"));

        // Bob borrows one book, and runs up a fine that he pays half of
        session.Events.StartStream(new BookBorrowed(bob, "Ulysses"));
        var fine = session.Events.StartStream(new FineIssued(bob, 4m)).Id;
        session.Events.Append(fine, new FinePaid(bob, 2m));

        // No explicit WithTag() anywhere: the tag rule tagged every event
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        #endregion
    }

    private async Task<MemberActivity> activityAsync(Guid member)
    {
        await using var query = theStore.QuerySession();
        var activity = await query.LoadAsync<MemberActivity>(member, Token);
        return activity.ShouldNotBeNull();
    }

    private async Task theLibraryActivityShouldBeProjectedAsync()
    {
        var aliceActivity = await activityAsync(alice);
        aliceActivity.BooksBorrowed.ShouldBe(2);
        aliceActivity.BooksOut.ShouldBe(1);
        aliceActivity.FinesOwed.ShouldBe(0m);

        var bobActivity = await activityAsync(bob);
        bobActivity.BooksBorrowed.ShouldBe(1);
        bobActivity.BooksOut.ShouldBe(1);
        bobActivity.FinesOwed.ShouldBe(2m);
    }

    [Fact]
    public async Task inline_projection_groups_events_from_many_streams_by_their_tag()
    {
        await configureAsync(opts =>
        {
            tagMembersWithARule(opts);

            #region sample_polecat_registering_an_inline_identity_from_tag_projection

            // Updated in the same transaction as the events
            opts.Projections.Add(new MemberActivityProjection(), ProjectionLifecycle.Inline);

            #endregion
        });

        await appendLibraryActivityAsync();

        // Inline, so the documents are there as soon as SaveChangesAsync() returns
        await theLibraryActivityShouldBeProjectedAsync();

        // Throw the documents away, and the rebuild brings them back from the tags stored with the events
        await theStore.Advanced.Clean.DeleteAllDocumentsAsync(Token);

        using var daemon = (IProjectionDaemon)await theStore.BuildProjectionDaemonAsync();
        await daemon.RebuildProjectionAsync<MemberActivityProjection>(Token);

        await theLibraryActivityShouldBeProjectedAsync();
    }

    [Fact]
    public async Task async_projection_groups_by_tag_and_rebuilds_from_the_stored_tags()
    {
        await configureAsync(opts =>
        {
            tagMembersWithARule(opts);
            opts.Projections.Add(new MemberActivityProjection(), ProjectionLifecycle.Async);
        });

        await appendLibraryActivityAsync();

        using var daemon = (IProjectionDaemon)await theStore.BuildProjectionDaemonAsync();
        await daemon.StartAllAsync();
        await daemon.WaitForNonStaleData(Generous);

        await theLibraryActivityShouldBeProjectedAsync();

        await daemon.StopAllAsync();

        #region sample_polecat_rebuilding_an_identity_from_tag_projection

        // The daemon reads each event's stored tags back from the tag tables,
        // and groups the events again by member
        await daemon.RebuildProjectionAsync<MemberActivityProjection>(TestContext.Current.CancellationToken);

        #endregion

        await theLibraryActivityShouldBeProjectedAsync();
    }

    [Fact]
    public async Task tag_events_by_feeds_the_same_projection()
    {
        await configureAsync(opts =>
        {
            tagMembersWithTagEventsBy(opts);
            opts.Projections.Add(new MemberActivityProjection(), ProjectionLifecycle.Inline);
        });

        await appendLibraryActivityAsync();

        await theLibraryActivityShouldBeProjectedAsync();

        using var daemon = (IProjectionDaemon)await theStore.BuildProjectionDaemonAsync();
        await daemon.RebuildProjectionAsync<MemberActivityProjection>(Token);

        await theLibraryActivityShouldBeProjectedAsync();
    }
}
