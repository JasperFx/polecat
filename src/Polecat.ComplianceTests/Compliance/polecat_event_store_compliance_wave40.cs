using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 40 (#1250, jasperfx#1468): what only a tenant-partitioned store has, and the existing suites re-run over
 * Events.UseTenantPartitionedEvents through PolecatTenantPartitionedComplianceFixture.
 *
 * The other two fixture axes of jasperfx#1467 have no Polecat enrolment. QuickAppend is the only append mode Polecat
 * has, so every enrolment above already runs under it, and HStore tag storage is a PostgreSQL column type.
 *
 * EventRewriteCompliance is not enrolled over the partitioned fixture: its facts pin a store-wide ceiling and cursor
 * (tenant null), and under partitioning a rewrite runs per tenant against each tenant's own sequence.
 */

public class tenant_partitioned_events_compliance
    : TenantPartitionedEventsCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>
{
    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        PolecatComplianceKnownGaps.SkipIfKnownGap(Gaps);
    }

    private static readonly Dictionary<string, string> Gaps = new()
    {
        // A divergence rather than a bug, with no capability flag to say so: Polecat onboards a tenant into the
        // managed partitions on its first write (AddPolecatManagedTenantsAsync is for explicit provisioning), where
        // Marten refuses the append until the tenant is registered.
        [nameof(an_append_for_an_unregistered_tenant_is_refused)] =
            "divergence, not a bug: an append registers an unregistered tenant on its first write"
    };
}

public class partitioned_conjoined_event_tenancy_compliance
    : ConjoinedEventTenancyCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_fetch_for_writing_compliance
    : FetchForWritingCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_fetch_latest_compliance
    : FetchLatestCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

// #1296: JasperFx 3.41's ComplianceShardNames.RunsAs (jasperfx#1553) matches the per-tenant shards a tenant-partitioned
// store runs, ComplianceSubscription:All:<tenant>, so the timeout fact runs here and shows each one pausing.
public class partitioned_subscription_compliance
    : SubscriptionCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_dcb_tag_query_and_consistency_compliance
    : DcbTagQueryAndConsistencyCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_dcb_append_condition_compliance
    : DcbAppendConditionCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_dcb_conjoined_tenancy_compliance
    : DcbConjoinedTenancyCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_event_tag_read_compliance
    : EventTagReadCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_tag_value_listing_compliance
    : TagValueListingCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_stream_archiving_compliance
    : StreamArchivingCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_event_range_count_compliance
    : EventRangeCountCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_pending_event_age_compliance
    : PendingEventAgeCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_event_metadata_compliance
    : EventMetadataCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;

public class partitioned_snapshot_lifecycle_compliance
    : SnapshotLifecycleCompliance<PolecatTenantPartitionedComplianceFixture, IDocumentSession, IQuerySession>;
