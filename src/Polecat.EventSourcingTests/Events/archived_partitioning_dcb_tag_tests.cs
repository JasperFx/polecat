using JasperFx.Events;
using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Polecat.Events.Dcb;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public record ArchStudentId(Guid Value);
public record ArchCourseId(Guid Value);
public record ArchStudentEnrolled(string Name, string Course);

[Collection("integration")]
public class archived_partitioning_dcb_tag_tests : IntegrationContext
{
    public archived_partitioning_dcb_tag_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        // Start from an empty schema. The partition scheme and function are database-global, and other
        // schemas' pc_events tables may sit on them too (#1041), so they are left alone: Weasel reuses a
        // scheme that is already there.
        await TestSchema.DropSchemaTablesAsync("arch_dcb_tags");
        await TestSchema.DropSequencesAsync("arch_dcb_tags");
        await base.InitializeAsync();
    }

    [Fact]
    public async Task can_create_schema_with_archived_partitioning_and_tags()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "arch_dcb_tags";
            opts.EventGraph.UseArchivedStreamPartitioning = true;
            opts.Events.RegisterTagType<ArchStudentId>("arch_student");
            opts.Events.RegisterTagType<ArchCourseId>("arch_course");
            opts.EventGraph.AddEventType(typeof(ArchStudentEnrolled));
        });

        // Idempotent re-apply
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);
    }

    // Appending tagged events and reading them back with EventsExist over archived-stream partitioning are
    // DcbTagLifecycleCompliance.over_archived_partitioning_tag_reads_leave_out_an_archived_streams_events and the
    // archived_partitioning_dcb_tag_lifecycle_compliance enrolment (JasperFx 3.42, marten#6412 item 5). The schema's
    // idempotent re-apply stays here.
}
