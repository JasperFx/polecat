using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * The capability flags JasperFx 3.42 added to the event store compliance fixture (marten#6412 items 4-6). The
 * configuration half, ComplianceStoreConfig.DcbConflictScope and UseArchivedStreamPartitioning, is replayed in
 * applyAxisOptions.
 */
public partial class PolecatComplianceFixture
{
    /// <summary>
    ///     marten#6412 item 4: <c>Events.DcbConflictScope = DcbConflictScope.TagValue</c>, what Polecat 5 did and still an
    ///     option in Polecat 6. The suites run over it through <see cref="PolecatTagValueScopeComplianceFixture" />.
    /// </summary>
    public override bool SupportsTagValueConflictScope => true;

    /// <summary>
    ///     marten#6412 item 5: <c>Events.UseArchivedStreamPartitioning</c>, the hot/cold split of <c>pc_events</c> and
    ///     <c>pc_streams</c> on <c>is_archived</c>. Not under the tenant-partitioned axis: a SQL Server table takes one
    ///     partition scheme, so <c>EventGraph</c> refuses <c>UseTenantPartitionedEvents</c> together with
    ///     <c>UseArchivedStreamPartitioning</c> when the store is built, and the partitioned facts skip there.
    /// </summary>
    public override bool SupportsArchivedStreamPartitioning => !TenantPartitionedAxis;

    /// <summary>
    ///     marten#6412 item 6: <c>IBatchedQuery.Load&lt;T&gt;</c> in the same batch as the tag reads, which
    ///     <see cref="PolecatComplianceBatch" /> forwards to.
    /// </summary>
    public override bool SupportsBatchedDocumentLoads => true;
}

/// <summary>
///     marten#6412 item 4: the DCB suites under <c>DcbConflictScope.TagValue</c>. Polecat has no HStore tag storage, so
///     there is no twin over it.
/// </summary>
public class PolecatTagValueScopeComplianceFixture : PolecatComplianceFixture
{
    public override ComplianceDcbConflictScope? DcbConflictScopeAxis => ComplianceDcbConflictScope.TagValue;
}

/// <summary>marten#6412 item 5: the suites that archive, over <c>Events.UseArchivedStreamPartitioning</c>.</summary>
public class PolecatArchivedPartitioningComplianceFixture : PolecatComplianceFixture
{
    public override bool ArchivedStreamPartitioningAxis => true;
}
