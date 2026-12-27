using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Events.Dcb;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     Parity check for marten#6485: with single event tenancy, sessions opened for two tenant ids read the same
///     events, so a DCB boundary fetched in one has to conflict with an append made through a boundary in the
///     other. Keying the <c>pc_dcb_tag_version</c> rows by the session's tenant makes the check cover less than
///     the read, and both saves commit.
/// </summary>
public class marten_6485_single_tenancy_dcb_tag_versions : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task ConfigureAsync()
    {
        ConfigureStore(opts =>
        {
            opts.Events.TenancyStyle = TenancyStyle.Single;
            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.RegisterTagType<CourseId>("single_course").ForAggregate<StudentCourseEnrollment>();
        });

        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
    }

    private static IEvent Tagged(IDocumentSession session, object data, params object[] tags)
    {
        var e = session.Events.BuildEvent(data);
        e.WithTag(tags);
        return e;
    }

    [Fact]
    public async Task sessions_of_two_tenant_ids_conflict_on_a_boundary_over_the_same_events()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());

        await using (var seed = theStore.LightweightSession())
        {
            seed.Events.Append(Guid.NewGuid(), Tagged(seed, new StudentEnrolled("Ann", "Math"), course));
            await seed.SaveChangesAsync(Ct);
        }

        var query = new EventTagQuery().Or(course);

        await using var red = theStore.LightweightSession("red");
        await using var blue = theStore.LightweightSession("blue");

        var redBoundary = await red.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);
        var blueBoundary = await blue.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);

        // Single tenancy: both read the same events
        redBoundary.Events.Count.ShouldBe(1);
        blueBoundary.Events.Count.ShouldBe(1);

        redBoundary.AppendOne(Tagged(red, new StudentEnrolled("Bob", "Math"), course));
        await red.SaveChangesAsync(Ct);

        blueBoundary.AppendOne(Tagged(blue, new StudentEnrolled("Cid", "Math"), course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => blue.SaveChangesAsync(Ct));
    }

    [Fact]
    public async Task sessions_of_the_same_tenant_id_conflict_on_a_boundary_over_the_same_events()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());

        await using (var seed = theStore.LightweightSession())
        {
            seed.Events.Append(Guid.NewGuid(), Tagged(seed, new StudentEnrolled("Ann", "Math"), course));
            await seed.SaveChangesAsync(Ct);
        }

        var query = new EventTagQuery().Or(course);

        await using var first = theStore.LightweightSession("red");
        await using var second = theStore.LightweightSession("red");

        var firstBoundary = await first.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);
        var secondBoundary = await second.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);

        firstBoundary.AppendOne(Tagged(first, new StudentEnrolled("Bob", "Math"), course));
        await first.SaveChangesAsync(Ct);

        secondBoundary.AppendOne(Tagged(second, new StudentEnrolled("Cid", "Math"), course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => second.SaveChangesAsync(Ct));
    }
}
