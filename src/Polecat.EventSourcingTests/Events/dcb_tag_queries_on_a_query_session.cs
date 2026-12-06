#nullable enable
using JasperFx.Events;
using JasperFx.Events.Tags;
using JasperFx.MultiTenancy;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     #1179 (Marten's <c>dcb_tag_queries_on_a_query_session</c>): the read-only DCB tag queries
///     (<c>EventsExistAsync</c>, <c>QueryByTagsAsync</c> and <c>AggregateByTagsAsync</c>) are on Polecat's
///     <see cref="Polecat.Events.IQueryEventStore" />, so they work through a plain <see cref="IQuerySession" /> as
///     they do through a document session. Each scenario tags events on two streams, as a record built from several
///     streams is the reason to read by tag.
/// </summary>
[Collection("integration")]
public class dcb_tag_queries_on_a_query_session : IntegrationContext
{
    private const string TenantA = "tenant-a";
    private const string TenantB = "tenant-b";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public dcb_tag_queries_on_a_query_session(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private Task configureAsync(TenancyStyle tenancy = TenancyStyle.Single)
        => StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = tenancy == TenancyStyle.Single
                ? "dcb_query_session_tags"
                : "dcb_query_session_tags_conjoined";
            opts.Events.TenancyStyle = tenancy;

            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.AddEventType<AssignmentSubmitted>();

            opts.Events.RegisterTagType<StudentId>("student")
                .ForAggregate<StudentCourseEnrollment>();
            opts.Events.RegisterTagType<CourseId>("course")
                .ForAggregate<StudentCourseEnrollment>();
        });

    private async Task appendOnTwoStreamsAsync(StudentId studentId, CourseId courseId, string studentName,
        string assignment, string? tenantId = null)
    {
        await using var session = tenantId == null
            ? theStore.LightweightSession()
            : theStore.LightweightSession(tenantId);

        var enrolled = session.Events.BuildEvent(new StudentEnrolled(studentName, "Math"));
        enrolled.WithTag(studentId, courseId);
        session.Events.Append(Guid.NewGuid(), enrolled);

        var submitted = session.Events.BuildEvent(new AssignmentSubmitted(assignment, 90));
        submitted.WithTag(studentId, courseId);
        session.Events.Append(Guid.NewGuid(), submitted);

        await session.SaveChangesAsync(Token);
    }

    [Fact]
    public async Task query_by_tags_through_a_query_session()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        #region sample_polecat_dcb_query_by_tags_on_a_query_session

        await using IQuerySession query = theStore.QuerySession();
        var events = await query.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(studentId),
            TestContext.Current.CancellationToken);

        #endregion

        events.Count.ShouldBe(2);
        events[0].Data.ShouldBeOfType<StudentEnrolled>().StudentName.ShouldBe("Alice");
        events[1].Data.ShouldBeOfType<AssignmentSubmitted>().AssignmentName.ShouldBe("HW1");
        events[0].StreamId.ShouldNotBe(events[1].StreamId);
    }

    [Fact]
    public async Task query_by_tags_with_every_tag_through_a_query_session()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        await using IQuerySession query = theStore.QuerySession();
        var events = await query.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(studentId), true, Token);

        events.Count.ShouldBe(2);
        foreach (var e in events)
        {
            e.Tags.ShouldNotBeNull().Select(x => x.Value).ShouldBe([studentId, courseId], ignoreOrder: true);
        }
    }

    [Fact]
    public async Task aggregate_by_tags_through_a_query_session()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        await using IQuerySession query = theStore.QuerySession();
        var enrollment = await query.Events.AggregateByTagsAsync<StudentCourseEnrollment>(
            new EventTagQuery().Or<StudentId>(studentId).Or<CourseId>(courseId), Token);

        enrollment.ShouldNotBeNull();
        enrollment.StudentName.ShouldBe("Alice");
        enrollment.Assignments.ShouldBe(["HW1"]);
    }

    [Fact]
    public async Task aggregate_by_tags_through_a_query_session_is_null_without_events()
    {
        await configureAsync();

        await using IQuerySession query = theStore.QuerySession();
        var enrollment = await query.Events.AggregateByTagsAsync<StudentCourseEnrollment>(
            new EventTagQuery().Or<StudentId>(new StudentId(Guid.NewGuid())), Token);

        enrollment.ShouldBeNull();
    }

    [Fact]
    public async Task events_exist_through_a_query_session()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        await using IQuerySession query = theStore.QuerySession();
        (await query.Events.EventsExistAsync(new EventTagQuery().Or<StudentId>(studentId), Token)).ShouldBeTrue();
        (await query.Events.EventsExistAsync(new EventTagQuery().Or<StudentId>(new StudentId(Guid.NewGuid())), Token))
            .ShouldBeFalse();
    }

    [Fact]
    public async Task tag_queries_through_a_query_session_are_isolated_by_tenant()
    {
        await configureAsync(TenancyStyle.Conjoined);
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW-A", TenantA);
        await appendOnTwoStreamsAsync(studentId, courseId, "Bob", "HW-B", TenantB);

        var tagQuery = new EventTagQuery().Or<StudentId>(studentId);

        await using IQuerySession queryA = theStore.QuerySession(TenantA);
        var eventsA = await queryA.Events.QueryByTagsAsync(tagQuery, Token);
        eventsA.Count.ShouldBe(2);
        eventsA[0].Data.ShouldBeOfType<StudentEnrolled>().StudentName.ShouldBe("Alice");

        await using IQuerySession queryB = theStore.QuerySession(TenantB);
        var enrollmentB = await queryB.Events.AggregateByTagsAsync<StudentCourseEnrollment>(tagQuery, Token);
        enrollmentB.ShouldNotBeNull();
        enrollmentB.StudentName.ShouldBe("Bob");
        enrollmentB.Assignments.ShouldBe(["HW-B"]);

        (await queryA.Events.EventsExistAsync(tagQuery, Token)).ShouldBeTrue();
        (await queryB.Events.EventsExistAsync(tagQuery, Token)).ShouldBeTrue();
    }
}
