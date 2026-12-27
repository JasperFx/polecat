#nullable enable
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

// Reuses the StudentId / CourseId tag types and the StudentEnrolled / AssignmentSubmitted events
// declared in dcb_tag_query_and_consistency_tests.cs (same namespace).
//
// #364 (marten#4999 parity): IEvent.HasTag<TTag>(value) is a marker method recognized by the LINQ
// provider, compiling to the same correlated tag-table subquery QueryByTagsAsync emits, so DCB tag
// predicates compose into the same Where() as ordinary event predicates. AND-of-tag-predicates +
// normal predicates is the v1 scope; EventTagQuery remains the OR/rich escape hatch.
//
// #1280: the composition, tenancy and unregistered-tag facts are DcbHasTagLinqCompliance's. The one fact left here
// is a duplicate of its first, kept because it runs the sample_polecat_dcb_has_tag_linq docs snippet.
public class dcb_tag_linq_where_tests : OneOffConfigurationsContext
{
    private async Task<DocumentStore> CreateStore()
    {
        ConfigureStore(opts =>
        {
            opts.Events.RegisterTagType<StudentId>("student");
            opts.Events.RegisterTagType<CourseId>("course");
        });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync();
        return theStore;
    }

    private static async Task AppendTagged(IDocumentSession session, Guid streamId, object eventData,
        params object[] tags)
    {
        var wrapped = session.Events.BuildEvent(eventData);
        wrapped.WithTag(tags);
        session.Events.Append(streamId, wrapped);
        await session.SaveChangesAsync();
    }

    [Fact]
    public async Task has_tag_matches_only_events_carrying_that_tag_value()
    {
        var store = await CreateStore();
        await using var session = store.LightweightSession();

        var alice = new StudentId(Guid.NewGuid());
        var bob = new StudentId(Guid.NewGuid());

        await AppendTagged(session, Guid.NewGuid(), new StudentEnrolled("Alice", "Math"), alice);
        await AppendTagged(session, Guid.NewGuid(), new StudentEnrolled("Bob", "Math"), bob);

        #region sample_polecat_dcb_has_tag_linq

        var events = await session.Events.QueryAllRawEvents()
            .Where(e => e.HasTag<StudentId>(alice))
            .ToListAsync(TestContext.Current.CancellationToken);

        #endregion

        events.Count.ShouldBe(1);
        events.Single().Data.ShouldBeOfType<StudentEnrolled>().StudentName.ShouldBe("Alice");
    }
}
