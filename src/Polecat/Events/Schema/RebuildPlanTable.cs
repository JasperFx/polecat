using Weasel.SqlServer;
using Weasel.SqlServer.Tables;

namespace Polecat.Events.Schema;

/// <summary>
///     #1167 (jasperfx#1321): the plan of a rebuild by identity, one row per shard and tenant being rebuilt.
/// </summary>
/// <remarks>
///     <para>
///         <b>Storage only, for now.</b> The rebuild that writes it comes later with jasperfx#1321. It ships with the
///         6.0 major so that the schema change does not arrive in a minor, and it is empty on a store that never
///         rebuilds by identity.
///     </para>
///     <para>
///         <b>Always created, whatever the configuration</b>, as marten#6212 does it, so two stores or two
///         applications over one schema never disagree about it and neither drops it when it applies its schema.
///         The shape is Marten's <c>mt_rebuild_plan</c> and Fisher's <c>fi_rebuild_plan</c> (fisher#708): keyed by
///         (shard, tenant), with <see cref="GlobalTenant" /> for a store-global rebuild, since a key column cannot
///         be null. One row per (shard, tenant) under conjoined tenancy, per tenant shard under per-tenant
///         partitioning, and one per database for database-per-tenant.
///     </para>
/// </remarks>
internal class RebuildPlanTable : Polecat.Storage.KeyedTable
{
    public const string TableName = "pc_rebuild_plan";

    /// <summary>The tenant of a rebuild that is not one tenant's.</summary>
    public const string GlobalTenant = "";

    public RebuildPlanTable(EventGraph eventGraph)
        : base(new SqlServerObjectName(eventGraph.DatabaseSchemaName, TableName))
    {
        // A shard name ends in the tenant id under per-tenant shards, so it is a key text like
        // pc_event_progression.name (#935)
        AddColumn("shard_name", eventGraph.KeyText(200)).AsPrimaryKey().NotNull();
        AddColumn("tenant_id", eventGraph.KeyText()).AsPrimaryKey().NotNull();

        // The sequence the rebuild folds every identity up to, captured once and kept across a resume
        AddColumn("ceiling", "bigint").NotNull();

        // Progress in identities: how many were queued, how many are done, how many failed
        AddColumn("total", "bigint").NotNull().DefaultValue(0);
        AddColumn("completed", "bigint").NotNull().DefaultValue(0);
        AddColumn("failed", "bigint").NotNull().DefaultValue(0);

        AddColumn("status", "varchar(20)").NotNull();
        AddColumn("started_at", "datetimeoffset").NotNull().DefaultValueByExpression("SYSDATETIMEOFFSET()");
        AddColumn("last_page_at", "datetimeoffset").AllowNulls();

        PrimaryKeyName = "pk_pc_rebuild_plan";
    }
}
