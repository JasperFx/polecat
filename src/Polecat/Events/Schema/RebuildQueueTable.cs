using Weasel.SqlServer;
using Weasel.SqlServer.Tables;

namespace Polecat.Events.Schema;

/// <summary>
///     #1167 (jasperfx#1321): the identities a rebuild by identity still has to fold, in the order it folds them,
///     keyed for paging by (shard, tenant, ordinal).
/// </summary>
/// <remarks>
///     Storage only until jasperfx#1321's rebuild is built, and always created; see <see cref="RebuildPlanTable" />.
///     <c>stream_id</c> is text whatever the store's stream identity, as Marten's and Fisher's are, so one table
///     serves Guid and string streams alike.
/// </remarks>
internal class RebuildQueueTable : Polecat.Storage.KeyedTable
{
    public const string TableName = "pc_rebuild_queue";

    public RebuildQueueTable(EventGraph eventGraph)
        : base(new SqlServerObjectName(eventGraph.DatabaseSchemaName, TableName))
    {
        AddColumn("shard_name", eventGraph.KeyText(200)).AsPrimaryKey().NotNull();
        AddColumn("tenant_id", eventGraph.KeyText()).AsPrimaryKey().NotNull();
        AddColumn("ordinal", "bigint").AsPrimaryKey().NotNull();

        AddColumn("stream_id", eventGraph.KeyText()).NotNull();
        AddColumn("status", "varchar(20)").NotNull().DefaultValueByString("pending");
        AddColumn("attempts", "int").NotNull().DefaultValue(0);
        AddColumn("last_error", "nvarchar(max)").AllowNulls();

        PrimaryKeyName = "pk_pc_rebuild_queue";
    }
}
