using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     Parity check for marten#6497: under conjoined tenancy, <c>AssignTagWhere</c> issued through
///     <c>session.ForTenant(t)</c> tags tenant <c>t</c>'s events and moves tenant <c>t</c>'s tag versions, not the
///     tenant of the session that saves. The same stream id is used in both tenants so one where clause matches both.
/// </summary>
public class marten_6497_assign_tag_where_through_for_tenant : OneOffConfigurationsContext
{
    private const string Red = "red";
    private const string Parent = StorageConstants.DefaultTenantId;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Schema => theStore.Options.DatabaseSchemaName;

    private async Task ConfigureAsync()
    {
        ConfigureStore(opts =>
        {
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.RegisterTagType<CourseId>("course");
        });

        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
    }

    private async Task<Guid> StartTheSameStreamInBothTenantsAsync()
    {
        var streamId = Guid.NewGuid();
        foreach (var tenant in new[] { Parent, Red })
        {
            await using var session = theStore.LightweightSession(tenant);
            session.Events.StartStream(streamId, new StudentEnrolled("Alice", "Math"));
            await session.SaveChangesAsync(Ct);
        }

        return streamId;
    }

    private async Task<int> EventsTaggedInAsync(string tenant, CourseId course)
    {
        await using var query = theStore.QuerySession(tenant);
        return (await query.Events.QueryByTagsAsync(new EventTagQuery().Or(course), Ct)).Count;
    }

    private async Task<List<string>> TenantsOfTheTagVersionsAsync(CourseId course)
    {
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            $"SELECT tenant_id FROM [{Schema}].[pc_dcb_tag_version] WHERE tag_table = 'course' AND tag_value = '{course.Value}'";

        var tenants = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        while (await reader.ReadAsync(Ct)) tenants.Add(reader.GetString(0));
        return tenants;
    }

    [Fact]
    public async Task assign_tag_where_through_for_tenant_tags_and_moves_the_versions_of_that_tenant()
    {
        await ConfigureAsync();
        var streamId = await StartTheSameStreamInBothTenantsAsync();
        var course = new CourseId(Guid.NewGuid());

        await using (var session = theStore.LightweightSession())
        {
            session.ForTenant(Red).Events.AssignTagWhere(x => x.StreamId == streamId, course);
            await session.SaveChangesAsync(Ct);
        }

        (await EventsTaggedInAsync(Red, course)).ShouldBe(1);
        (await EventsTaggedInAsync(Parent, course)).ShouldBe(0);
        (await TenantsOfTheTagVersionsAsync(course)).ShouldBe([Red]);
    }

    [Fact]
    public async Task assign_tag_where_on_the_parent_session_tags_and_moves_the_versions_of_the_parents_tenant()
    {
        await ConfigureAsync();
        var streamId = await StartTheSameStreamInBothTenantsAsync();
        var course = new CourseId(Guid.NewGuid());

        await using (var session = theStore.LightweightSession())
        {
            session.Events.AssignTagWhere(x => x.StreamId == streamId, course);
            await session.SaveChangesAsync(Ct);
        }

        (await EventsTaggedInAsync(Parent, course)).ShouldBe(1);
        (await EventsTaggedInAsync(Red, course)).ShouldBe(0);
        (await TenantsOfTheTagVersionsAsync(course)).ShouldBe([Parent]);
    }
}
