using System.Data;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Polecat.Events;
using Polecat.Events.Operations;
using Polecat.Internal;
using Polecat.Tests.Harness;
using Shouldly;
using Weasel.SqlServer;

namespace Polecat.Tests.Events;

/// <summary>
///     #363 on <c>AssignTagWhere</c>: a string tag value and the tenant id are bound as the type of the key
///     columns they are compared against. Two of the four were inferred, so the NOT EXISTS probe compared
///     an nvarchar parameter against the varchar <c>x.value</c> and <c>x.tenant_id</c> columns.
/// </summary>
public class assign_tag_where_parameter_binding_tests : OneOffConfigurationsContext
{
    private const string Tenant = "tenant-a";
    private const string Course = "course-101";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public record Enrolled(string Student);

    public record CourseTag(string Value);

    private void Configure(bool unicode = false)
    {
        ConfigureStore(opts =>
        {
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.Events.AddEventType<Enrolled>();
            opts.Events.RegisterTagType<CourseTag>("binding_course");
            opts.Advanced.UseUnicodeKeys = unicode;
        });
    }

    [Theory]
    [InlineData(false, SqlDbType.VarChar)]
    [InlineData(true, SqlDbType.NVarChar)]
    public async Task the_tag_value_and_tenant_are_bound_as_the_key_column_type(bool unicode, SqlDbType expected)
    {
        Configure(unicode);

        await using var session = theStore.LightweightSession(Tenant);
        session.Events.AssignTagWhere(x => x.Version > 0, new CourseTag(Course));

        var operation = ((DocumentSessionBase)session).WorkTracker.Operations.OfType<AssignTagWhereOperation>()
            .ShouldHaveSingleItem();

        var builder = new BatchBuilder();
        operation.ConfigureCommand(builder);
        var parameters = builder.Compile().BatchCommands.Cast<SqlBatchCommand>().SelectMany(x => x.Parameters.Cast<SqlParameter>()).ToArray();

        var keys = parameters.Where(x => Equals(x.Value, Tenant) || Equals(x.Value, Course)).ToArray();

        // SELECT @value, @tenant ... e.tenant_id = @tenant ... x.value = @value AND x.tenant_id = @tenant, and
        // then the pc_dcb_tag_version bump.
        keys.Length.ShouldBeGreaterThanOrEqualTo(5);
        keys.ShouldAllBe(x => x.SqlDbType == expected);
    }

    [Fact]
    public async Task assigning_the_same_tag_twice_writes_one_row_per_event()
    {
        Configure();
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        var streamId = Guid.NewGuid();
        await using (var session = theStore.LightweightSession(Tenant))
        {
            session.Events.StartStream(streamId, new Enrolled("a"), new Enrolled("b"));
            await session.SaveChangesAsync(Ct);
        }

        // The second assignment is the one that leans on the NOT EXISTS probe: with the value or tenant
        // compared wrongly it would try to insert the same keys again and violate the primary key.
        for (var i = 0; i < 2; i++)
        {
            await using var session = theStore.LightweightSession(Tenant);
            session.Events.AssignTagWhere(x => x.StreamId == streamId, new CourseTag(Course));
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.LightweightSession(Tenant);
        var tagged = await query.Events.QueryByTagsAsync(
            new EventTagQuery().Or<CourseTag>(new CourseTag(Course)), Ct);

        tagged.Count.ShouldBe(2);
    }
}
