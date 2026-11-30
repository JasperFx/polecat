using Weasel.SqlServer;
using Weasel.SqlServer.Tables;

namespace Polecat.Events.Schema;

/// <summary>
///     Weasel table definition for pc_event_progression — tracks async daemon progress.
/// </summary>
internal class EventProgressionTable : Polecat.Storage.KeyedTable
{
    public const string TableName = "pc_event_progression";

    public EventProgressionTable(EventGraph eventGraph)
        : base(new SqlServerObjectName(eventGraph.DatabaseSchemaName, TableName))
    {
        // #935: a per-tenant shard's or high water mark's name ends in the tenant id, so it is nvarchar
        // under UseUnicodeKeys like every other column a tenant id goes into.
        AddColumn("name", eventGraph.KeyText(200)).AsPrimaryKey().NotNull();
        AddColumn("last_seq_id", "bigint").NotNull().DefaultValue(0);
        AddColumn("last_updated", "datetimeoffset")
            .NotNull()
            .DefaultValueByExpression("SYSDATETIMEOFFSET()");

        // #1116 (marten#5763, #5765): the extended columns are part of the table whatever
        // EnableExtendedProgressionTracking says. The flag decides whether the daemon writes and reads them,
        // not whether they exist, so two stores or two apps on one schema with the flag set differently
        // can't drop each other's columns when either applies its schema.
        AddColumn("heartbeat", "datetimeoffset").AllowNulls();
        AddColumn("agent_status", "varchar(20)").AllowNulls();
        AddColumn("pause_reason", "nvarchar(max)").AllowNulls();
        AddColumn("running_on_node", "int").AllowNulls();
        AddColumn("warning_behind_threshold", "bigint").AllowNulls();
        AddColumn("critical_behind_threshold", "bigint").AllowNulls();

        // #368 / jasperfx#565: the classified reason this shard is paused or stopped, so a consumer
        // polling the database (CritterWatch when the publishing node is DOWN, which is exactly when
        // it matters) sees the same reason an in-process ShardState observer does. The reason *text*
        // needs no new column — ShardFailure.Detail is precisely what pause_reason has always
        // carried. failure_category stores the enum NAME, never the ordinal, so reordering
        // ShardFailureCategory can never silently re-label persisted rows.
        AddColumn("failure_category", "varchar(50)").AllowNulls();
        AddColumn("failure_event_sequence", "bigint").AllowNulls();
        AddColumn("failure_event_type", "varchar(500)").AllowNulls();
        AddColumn("failure_event_tenant_id", eventGraph.KeyText(500)).AllowNulls();

        // #1053 (marten#6003): how many identities the shard holds parked, for a monitor polling a node
        // that is down
        AddColumn("parked_count", "int").AllowNulls();

        // #1167 (jasperfx#1321): the shard's mode (continuous, rebuilding, ...) and the ceiling a rebuild runs to,
        // so rebuild state survives a restart and a monitor can read it. Marten's mt_event_progression has had both
        // since #5309 (rebuild_threshold widened to bigint by marten#6211). Nothing writes them until jasperfx#1321's
        // rebuild by identity is built. Nullable with a default, the shape Marten and Fisher have, and added WITH
        // VALUES (FilledOnAddColumn), so the rows an existing table already holds read 'none' and 0 as theirs do,
        // rather than NULL.
        AddColumn(new Polecat.Storage.FilledOnAddColumn("mode", "varchar(20)")).AllowNulls().DefaultValueByString("none");
        AddColumn(new Polecat.Storage.FilledOnAddColumn("rebuild_threshold", "bigint")).AllowNulls().DefaultValue(0);
    }
}
