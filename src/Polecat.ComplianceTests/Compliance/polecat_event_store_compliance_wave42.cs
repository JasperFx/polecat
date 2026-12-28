using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 42 (JasperFx 3.42, marten#6412 items 4-6): the TagValue DCB conflict scope axis and the archived stream
 * partitioning axis. The third item, the batched document load, needs no enrolment: SupportsBatchedDocumentLoads runs
 * DcbTagQueryAndConsistencyCompliance.a_query_session_batch_loads_a_document_beside_its_tag_reads in the existing
 * enrolments.
 *
 * Neither axis is enrolled over the tenant-partitioned fixture: a SQL Server table takes one partition scheme, so
 * Polecat refuses UseTenantPartitionedEvents together with UseArchivedStreamPartitioning, and the TagValue scope has
 * nothing partition-specific to show.
 */

#region TagValue conflict scope axis (marten#6412 item 4)

// Only the two suites whose facts read the conflict scope: the other DCB suites assume the event-type-scoped check.
public class tag_value_scope_dcb_append_condition_compliance
    : DcbAppendConditionCompliance<PolecatTagValueScopeComplianceFixture, IDocumentSession, IQuerySession>;

public class tag_value_scope_dcb_tag_lifecycle_compliance
    : DcbTagLifecycleCompliance<PolecatTagValueScopeComplianceFixture, IDocumentSession, IQuerySession>;

#endregion

#region Archived stream partitioning axis (marten#6412 item 5)

// The suites that archive, over Events.UseArchivedStreamPartitioning.
public class archived_partitioning_stream_archiving_compliance
    : StreamArchivingCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_dcb_tag_lifecycle_compliance
    : DcbTagLifecycleCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_dcb_conjoined_tenancy_compliance
    : DcbConjoinedTenancyCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_aggregate_stream_stats_compliance
    : AggregateStreamStatsCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_event_range_count_compliance
    : EventRangeCountCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_pending_event_age_compliance
    : PendingEventAgeCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_tag_value_listing_compliance
    : TagValueListingCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_stream_state_query_compliance
    : StreamStateQueryCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

public class archived_partitioning_event_data_masking_compliance
    : EventDataMaskingCompliance<PolecatArchivedPartitioningComplianceFixture, IDocumentSession, IQuerySession>;

#endregion

#region Projection rollouts (jasperfx#1504, the marten#6477 mirror)

// Enrolled behind SupportsProjectionRollouts, which stays false on PolecatComplianceFixture because Polecat doesn't store
// rollouts (polecat#1285 closed with the KeepPriorVersion chain; the plan is jasperfx#1559), so every fact skips. If
// rollouts come back, turning the flag on is all this enrolment needs.
public class projection_rollout_compliance
    : ProjectionRolloutCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

#endregion
