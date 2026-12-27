using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Events.Dcb;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     marten#6485: with single event tenancy, sessions opened for two tenant ids read the same events, so a DCB
///     boundary fetched in one has to conflict with an append made in the other. The <c>pc_dcb_tag_version</c> rows were
///     keyed by the session's tenant, so the check covered less than the read and both saves committed. Every version
///     row is now <c>*DEFAULT*</c>'s unless the events are conjoined: the boundary capture (direct and batched), the
///     append-side rows, <c>AssignTagWhere</c>, archiving and tombstoning all use it. Rows a store wrote before, under
///     other tenant ids, are no longer read.
/// </summary>
public class marten_6485_single_tenancy_dcb_tag_versions : OneOffConfigurationsContext
{
    private const string Red = "red";
    private const string Blue = "blue";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Schema => theStore.Options.DatabaseSchemaName;

    private async Task ConfigureAsync()
    {
        ConfigureStore(opts =>
        {
            // Single tenanted events, the default, opened with tenant ids as an application with conjoined documents
            // would
            opts.Events.TenancyStyle = TenancyStyle.Single;
            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.RegisterTagType<StudentId>("single_student").ForAggregate<StudentCourseEnrollment>();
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

    // A boundary appends to the stream of the first tag with an aggregate type, so each event carries its own student
    // first and every append goes to a stream of its own
    private static IEvent SeatTaken(IDocumentSession session, CourseId course)
        => Tagged(session, new StudentEnrolled("Someone", "Math"), new StudentId(Guid.NewGuid()), course);

    private async Task<Guid> StartStreamAsync(string tenant, CourseId course)
    {
        var streamId = Guid.NewGuid();
        await using var writer = theStore.LightweightSession(tenant);
        writer.Events.StartStream(streamId, SeatTaken(writer, course));
        await writer.SaveChangesAsync(Ct);
        return streamId;
    }

    private async Task<int> EventsTaggedAsync(CourseId course)
    {
        await using var query = theStore.QuerySession();
        return (await query.Events.QueryByTagsAsync(new EventTagQuery().Or(course), Ct)).Count;
    }

    private async Task<int> ExecuteAsync(string sql)
    {
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return await cmd.ExecuteNonQueryAsync(Ct);
    }

    // What the previous release left: the rows under the tenant id of the session that appended
    private Task<int> MoveTheRowsToAsync(string tenant)
        => ExecuteAsync($"UPDATE [{Schema}].[pc_dcb_tag_version] SET tenant_id = '{tenant}'");

    private async Task<List<string>> TenantsOfTheVersionRowsAsync(CourseId course)
    {
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            $"SELECT tenant_id FROM [{Schema}].[pc_dcb_tag_version] WHERE tag_table = 'single_course' AND tag_value = '{course.Value}'";

        var tenants = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        while (await reader.ReadAsync(Ct)) tenants.Add(reader.GetString(0));
        return tenants;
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

        await using var red = theStore.LightweightSession(Red);
        await using var blue = theStore.LightweightSession(Blue);

        var redBoundary = await red.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);
        var blueBoundary = await blue.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);

        // Single tenancy: both read the same events
        redBoundary.Events.Count.ShouldBe(1);
        blueBoundary.Events.Count.ShouldBe(1);

        redBoundary.AppendOne(SeatTaken(red, course));
        await red.SaveChangesAsync(Ct);

        blueBoundary.AppendOne(SeatTaken(blue, course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => blue.SaveChangesAsync(Ct));

        (await EventsTaggedAsync(course)).ShouldBe(2);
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

        await using var first = theStore.LightweightSession(Red);
        await using var second = theStore.LightweightSession(Red);

        var firstBoundary = await first.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);
        var secondBoundary = await second.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);

        firstBoundary.AppendOne(SeatTaken(first, course));
        await first.SaveChangesAsync(Ct);

        secondBoundary.AppendOne(SeatTaken(second, course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => second.SaveChangesAsync(Ct));
    }

    [Fact]
    public async Task a_batched_boundary_conflicts_with_a_boundary_of_another_tenant_id()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());
        var query = new EventTagQuery().Or(course);

        await using var red = theStore.LightweightSession(Red);
        await using var blue = theStore.LightweightSession(Blue);

        var redBoundary = await red.Events.FetchForWritingByTags<StudentCourseEnrollment>(query, Ct);

        var batch = blue.CreateBatchQuery();
        var blueFetch = batch.FetchForWritingByTags<StudentCourseEnrollment>(query);
        await batch.Execute(Ct);
        var blueBoundary = await blueFetch;

        redBoundary.AppendOne(SeatTaken(red, course));
        await red.SaveChangesAsync(Ct);

        blueBoundary.AppendOne(SeatTaken(blue, course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => blue.SaveChangesAsync(Ct));

        (await EventsTaggedAsync(course)).ShouldBe(1);
    }

    [Fact]
    public async Task an_append_from_another_tenant_id_breaks_the_boundary()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());

        await using var reader = theStore.LightweightSession(Red);
        var boundary = await reader.Events.FetchForWritingByTags<StudentCourseEnrollment>(
            new EventTagQuery().Or(course), Ct);

        await StartStreamAsync(Blue, course);

        boundary.AppendOne(SeatTaken(reader, course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => reader.SaveChangesAsync(Ct));
    }

    [Fact]
    public async Task the_version_rows_are_the_default_tenants()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());

        await StartStreamAsync(Red, course);

        await using (var writer = theStore.LightweightSession())
        {
            writer.ForTenant(Blue).Events.StartStream(Guid.NewGuid(), SeatTaken(writer, course));
            await writer.SaveChangesAsync(Ct);
        }

        (await TenantsOfTheVersionRowsAsync(course)).ShouldBe([StorageConstants.DefaultTenantId]);
    }

    [Fact]
    public async Task assign_tag_where_moves_the_default_tenants_row()
    {
        await ConfigureAsync();
        var streamId = Guid.NewGuid();
        await using (var writer = theStore.LightweightSession(Red))
        {
            writer.Events.StartStream(streamId, new StudentEnrolled("Ann", "Math"));
            await writer.SaveChangesAsync(Ct);
        }

        var course = new CourseId(Guid.NewGuid());
        await using (var session = theStore.LightweightSession(Red))
        {
            session.Events.AssignTagWhere(x => x.StreamId == streamId, course);
            await session.SaveChangesAsync(Ct);
        }

        (await EventsTaggedAsync(course)).ShouldBe(1);
        (await TenantsOfTheVersionRowsAsync(course)).ShouldBe([StorageConstants.DefaultTenantId]);
    }

    [Fact]
    public async Task archiving_moves_the_default_tenants_row()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());
        var streamId = await StartStreamAsync(Red, course);
        await ExecuteAsync($"DELETE FROM [{Schema}].[pc_dcb_tag_version]");

        await using (var session = theStore.LightweightSession(Red))
        {
            session.Events.ArchiveStream(streamId);
            await session.SaveChangesAsync(Ct);
        }

        (await TenantsOfTheVersionRowsAsync(course)).ShouldBe([StorageConstants.DefaultTenantId]);
    }

    [Fact]
    public async Task a_boundary_of_another_tenant_id_cannot_save_through_an_archive()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());
        var streamId = await StartStreamAsync(Red, course);

        await using var reader = theStore.LightweightSession(Blue);
        var boundary = await reader.Events.FetchForWritingByTags<StudentCourseEnrollment>(
            new EventTagQuery().Or(course), Ct);
        boundary.Events.Count.ShouldBe(1);

        await using (var session = theStore.LightweightSession(Red))
        {
            session.Events.ArchiveStream(streamId);
            await session.SaveChangesAsync(Ct);
        }

        boundary.AppendOne(SeatTaken(reader, course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => reader.SaveChangesAsync(Ct));
    }

    [Fact]
    public async Task a_tombstone_erases_the_row_and_the_rows_left_under_other_tenant_ids()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());
        var streamId = await StartStreamAsync(Red, course);

        // Rows the previous release left under the appending tenant id, beside this release's *DEFAULT* rows
        await ExecuteAsync(
            $"INSERT INTO [{Schema}].[pc_dcb_tag_version] (tag_table, tag_value, tenant_id, version) " +
            $"SELECT tag_table, tag_value, '{Red}', version FROM [{Schema}].[pc_dcb_tag_version]");
        (await TenantsOfTheVersionRowsAsync(course)).ShouldBe([StorageConstants.DefaultTenantId, Red], ignoreOrder: true);

        await using (var session = theStore.LightweightSession(Red))
        {
            session.Events.TombstoneStream(streamId);
            await session.SaveChangesAsync(Ct);
        }

        (await TenantsOfTheVersionRowsAsync(course)).ShouldBeEmpty();
    }

    [Fact]
    public async Task a_tombstone_keeps_the_row_while_a_stream_of_another_tenant_id_carries_the_tag()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());
        var doomed = await StartStreamAsync(Red, course);
        await StartStreamAsync(Blue, course);

        await using (var session = theStore.LightweightSession(Red))
        {
            session.Events.TombstoneStream(doomed);
            await session.SaveChangesAsync(Ct);
        }

        (await EventsTaggedAsync(course)).ShouldBe(1);
        (await TenantsOfTheVersionRowsAsync(course)).ShouldBe([StorageConstants.DefaultTenantId]);
    }

    /// <summary>
    ///     A store written before marten#6485 keeps its rows under the tenant id of the session that appended. A
    ///     boundary reads no <c>*DEFAULT*</c> row for the tag and captures "no row". An append from this release
    ///     creates that row, so the boundary's save conflicts. An append from a node still on the previous release
    ///     moves only its own tenant id's row, and is not seen: that is the rolling deployment cost of marten#6485.
    /// </summary>
    [Fact]
    public async Task a_boundary_over_rows_left_under_another_tenant_id_still_catches_an_append()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());
        await StartStreamAsync(Red, course);
        (await MoveTheRowsToAsync(Red)).ShouldBeGreaterThan(0);

        await using var reader = theStore.LightweightSession(Blue);
        var boundary = await reader.Events.FetchForWritingByTags<StudentCourseEnrollment>(
            new EventTagQuery().Or(course), Ct);
        boundary.Events.Count.ShouldBe(1);

        await StartStreamAsync(Red, course);

        boundary.AppendOne(SeatTaken(reader, course));
        await Should.ThrowAsync<DcbConcurrencyException>(() => reader.SaveChangesAsync(Ct));

        (await EventsTaggedAsync(course)).ShouldBe(2);
    }

    [Fact]
    public async Task a_boundary_over_rows_left_under_another_tenant_id_commits_when_nothing_changed()
    {
        await ConfigureAsync();
        var course = new CourseId(Guid.NewGuid());
        await StartStreamAsync(Red, course);
        await MoveTheRowsToAsync(Red);

        await using (var reader = theStore.LightweightSession(Blue))
        {
            var boundary = await reader.Events.FetchForWritingByTags<StudentCourseEnrollment>(
                new EventTagQuery().Or(course), Ct);
            boundary.AppendOne(SeatTaken(reader, course));
            await reader.SaveChangesAsync(Ct);
        }

        (await EventsTaggedAsync(course)).ShouldBe(2);
        (await TenantsOfTheVersionRowsAsync(course)).ShouldBe([StorageConstants.DefaultTenantId, Red], ignoreOrder: true);
    }
}
