using Microsoft.Data.SqlClient;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

[Collection("integration")]
public class archived_stream_partitioning : IntegrationContext
{
    public archived_stream_partitioning(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        // Start from an empty schema. Since Weasel 10.0 (weasel#920, #1140) the partition scheme and function
        // carry the schema in their names, so they are this schema's own; they are left alone all the same,
        // because Weasel reuses a scheme that is already there.
        await TestSchema.DropSchemaTablesAsync("archived_part");
        await TestSchema.DropSequencesAsync("archived_part");

        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "archived_part";
            opts.EventGraph.UseArchivedStreamPartitioning = true;
        });
    }

    [Fact]
    public async Task events_table_is_partitioned()
    {
        // Write some events to ensure schema is created
        var streamId = Guid.NewGuid();
        theSession.Events.StartStream(streamId,
            new QuestStarted("Partitioned Quest"),
            new MembersJoined(1, "Town", ["Alpha"]));
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        // Verify partition function exists
        var conn = await OpenConnectionAsync();

        await using var pfCmd = new SqlCommand(
            "SELECT COUNT(*) FROM sys.partition_functions WHERE name = 'pf_archived_part_pc_events_is_archived'", conn);
        var pfCount = (int)(await pfCmd.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        pfCount.ShouldBeGreaterThan(0);

        // Verify partition scheme exists
        await using var psCmd = new SqlCommand(
            "SELECT COUNT(*) FROM sys.partition_schemes WHERE name = 'ps_archived_part_pc_events_is_archived'", conn);
        var psCount = (int)(await psCmd.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        psCount.ShouldBeGreaterThan(0);

        // Verify the table in our schema has 2 partitions
        await using var partCmd = new SqlCommand("""
            SELECT COUNT(*)
            FROM sys.partitions p
            JOIN sys.objects o ON p.object_id = o.object_id
            JOIN sys.schemas s ON o.schema_id = s.schema_id
            WHERE s.name = 'archived_part' AND o.name = 'pc_events' AND p.index_id <= 1
            """, conn);
        var partitionCount = (int)(await partCmd.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        // With 1 boundary value (is_archived=1), we get 2 partitions:
        // Partition 1: is_archived < 1 (active), Partition 2: is_archived >= 1 (archived)
        partitionCount.ShouldBe(2);
    }

    // Writing, reading and archiving over the partitioned table are StreamArchivingCompliance over
    // PolecatArchivedPartitioningComplianceFixture (archived_partitioning_stream_archiving_compliance, JasperFx 3.42,
    // marten#6412 item 5). The table's partitioning in the catalog stays here.
}
