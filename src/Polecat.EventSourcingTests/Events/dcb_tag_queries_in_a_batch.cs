#nullable enable
using JasperFx.Events;
using JasperFx.Events.Tags;
using JasperFx.MultiTenancy;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public class Gh1227Note
{
    public Guid Id { get; set; }
    public string Text { get; set; } = "";
}

/// <summary>
///     #1227 (Marten's <c>dcb_tag_queries_in_a_batch</c>, marten#6310): the read-only DCB tag queries in the batch
///     API, <c>QueryByTags</c> and <c>AggregateByTags&lt;T&gt;</c>. They read what the session's
///     <c>QueryByTagsAsync</c> and <c>AggregateByTagsAsync</c> read, in one round trip with the batch's other reads,
///     from a query session too, and, unlike <c>FetchForWritingByTags</c>, they add nothing for SaveChangesAsync to
///     check.
/// </summary>
[Collection("integration")]
public class dcb_tag_queries_in_a_batch : IntegrationContext
{
    private const string TenantA = "tenant-a";
    private const string TenantB = "tenant-b";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public dcb_tag_queries_in_a_batch(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private Task configureAsync(TenancyStyle tenancy = TenancyStyle.Single)
        => StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = tenancy == TenancyStyle.Single
                ? "dcb_batch_tag_queries"
                : "dcb_batch_tag_queries_conjoined";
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
    public async Task query_and_aggregate_by_tags_in_a_query_session_batch()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        var note = new Gh1227Note { Id = Guid.NewGuid(), Text = "batched with the tag reads" };
        await using (var writer = theStore.LightweightSession())
        {
            writer.Store(note);
            await writer.SaveChangesAsync(Token);
        }

        #region sample_polecat_dcb_tag_queries_in_a_batch

        await using IQuerySession query = theStore.QuerySession();
        var batch = query.CreateBatchQuery();

        var loaded = batch.Load<Gh1227Note>(note.Id);
        var queried = batch.Events.QueryByTags(new EventTagQuery().Or<StudentId>(studentId));
        var aggregated = batch.Events.AggregateByTags<StudentCourseEnrollment>(
            new EventTagQuery().Or<StudentId>(studentId).Or<CourseId>(courseId));

        await batch.Execute(TestContext.Current.CancellationToken);

        #endregion

        var missing = query.CreateBatchQuery();
        var nothing = missing.Events.AggregateByTags<StudentCourseEnrollment>(
            new EventTagQuery().Or<StudentId>(new StudentId(Guid.NewGuid())));
        var noEvents = missing.Events.QueryByTags(new EventTagQuery().Or<StudentId>(new StudentId(Guid.NewGuid())));
        await missing.Execute(Token);

        (await loaded)!.Text.ShouldBe(note.Text);

        var events = await queried;
        events.Count.ShouldBe(2);
        events[0].Data.ShouldBeOfType<StudentEnrolled>().StudentName.ShouldBe("Alice");
        events[1].Data.ShouldBeOfType<AssignmentSubmitted>().AssignmentName.ShouldBe("HW1");
        events[0].StreamId.ShouldNotBe(Guid.Empty);
        events[0].StreamId.ShouldNotBe(events[1].StreamId);

        // The same events, in the same order, from the same streams, as the session's own read
        var direct = await query.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(studentId), Token);
        events.Select(x => x.Sequence).ShouldBe(direct.Select(x => x.Sequence));
        events.Select(x => x.StreamId).ShouldBe(direct.Select(x => x.StreamId));

        var enrollment = await aggregated;
        enrollment.ShouldNotBeNull();
        enrollment.StudentName.ShouldBe("Alice");
        enrollment.Assignments.ShouldBe(["HW1"]);

        (await nothing).ShouldBeNull();
        (await noEvents).ShouldBeEmpty();
    }

    [Fact]
    public async Task the_batch_itself_takes_the_tag_queries_too()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        await using IQuerySession query = theStore.QuerySession();
        var batch = query.CreateBatchQuery();
        var events = batch.QueryByTags(new EventTagQuery().Or<StudentId>(studentId));
        var enrollment = batch.AggregateByTags<StudentCourseEnrollment>(new EventTagQuery().Or<CourseId>(courseId));
        await batch.Execute(Token);

        (await events).Count.ShouldBe(2);
        (await enrollment)!.Assignments.ShouldBe(["HW1"]);
    }

    [Fact]
    public async Task archived_events_are_left_out_as_the_session_leaves_them_out()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        await using (var session = theStore.LightweightSession())
        {
            var events = await session.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(studentId), Token);
            session.Events.ArchiveStream(events.Single(x => x.Data is AssignmentSubmitted).StreamId);
            await session.SaveChangesAsync(Token);
        }

        await using IQuerySession query = theStore.QuerySession();
        var batch = query.CreateBatchQuery();
        var queried = batch.Events.QueryByTags(new EventTagQuery().Or<StudentId>(studentId));
        var aggregated = batch.Events.AggregateByTags<StudentCourseEnrollment>(new EventTagQuery().Or<StudentId>(studentId));
        await batch.Execute(Token);

        (await queried).Single().Data.ShouldBeOfType<StudentEnrolled>();
        (await aggregated)!.Assignments.ShouldBeEmpty();
    }

    [Fact]
    public async Task batched_tag_queries_are_isolated_by_tenant()
    {
        await configureAsync(TenancyStyle.Conjoined);
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW-A", TenantA);
        await appendOnTwoStreamsAsync(studentId, courseId, "Bob", "HW-B", TenantB);

        var tagQuery = new EventTagQuery().Or<StudentId>(studentId);

        await using IQuerySession queryA = theStore.QuerySession(TenantA);
        var batchA = queryA.CreateBatchQuery();
        var eventsA = batchA.Events.QueryByTags(tagQuery);
        await batchA.Execute(Token);
        (await eventsA).Count.ShouldBe(2);
        (await eventsA)[0].Data.ShouldBeOfType<StudentEnrolled>().StudentName.ShouldBe("Alice");

        await using IQuerySession queryB = theStore.QuerySession(TenantB);
        var batchB = queryB.CreateBatchQuery();
        var enrollmentB = batchB.Events.AggregateByTags<StudentCourseEnrollment>(tagQuery);
        await batchB.Execute(Token);
        (await enrollmentB)!.StudentName.ShouldBe("Bob");
        (await enrollmentB)!.Assignments.ShouldBe(["HW-B"]);
    }

    [Fact]
    public async Task a_batched_aggregate_by_tags_adds_no_boundary_check_to_the_save()
    {
        await configureAsync();
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW1");

        var tagQuery = new EventTagQuery().Or<StudentId>(studentId);

        await using var session = theStore.LightweightSession();
        var batch = session.CreateBatchQuery();
        var enrollment = batch.Events.AggregateByTags<StudentCourseEnrollment>(tagQuery);
        await batch.Execute(Token);
        (await enrollment)!.Assignments.ShouldBe(["HW1"]);

        // Another session appends under the same tag after the read
        await appendOnTwoStreamsAsync(studentId, courseId, "Alice", "HW2");

        // A FetchForWritingByTags read would fail this save with DcbConcurrencyException
        var submitted = session.Events.BuildEvent(new AssignmentSubmitted("HW3", 80));
        submitted.WithTag(studentId, courseId);
        session.Events.Append(Guid.NewGuid(), submitted);
        await session.SaveChangesAsync(Token);

        await using var query = theStore.QuerySession();
        (await query.Events.AggregateByTagsAsync<StudentCourseEnrollment>(tagQuery, Token))!.Assignments
            .ShouldBe(["HW1", "HW2", "HW3"]);
    }

    [Fact]
    public async Task a_batched_tag_query_needs_a_condition()
    {
        await configureAsync();

        await using IQuerySession query = theStore.QuerySession();
        var batch = query.CreateBatchQuery();
        Should.Throw<ArgumentException>(() => batch.Events.QueryByTags(new EventTagQuery()));
        Should.Throw<ArgumentException>(() =>
            batch.Events.AggregateByTags<StudentCourseEnrollment>(new EventTagQuery()));
    }
}
