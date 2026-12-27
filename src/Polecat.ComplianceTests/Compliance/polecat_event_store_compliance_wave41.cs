using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 41 (#1283, jasperfx#1525 / jasperfx#1530): the fetch suites again over Projections.UseIdentityMapForAggregates,
 * through PolecatIdentityMapForAggregatesComplianceFixture. These were the shape of Polecat's own
 * folding_this_sessions_own_events* and reading-after-fetch-for-writing tests; with the axis they are shared facts.
 */

public class identity_map_aggregate_write_cache_compliance
    : AggregateWriteCacheCompliance<PolecatIdentityMapForAggregatesComplianceFixture, IDocumentSession, IQuerySession>;

public class identity_map_fetch_for_writing_compliance
    : FetchForWritingCompliance<PolecatIdentityMapForAggregatesComplianceFixture, IDocumentSession, IQuerySession>;

public class identity_map_fetch_latest_compliance
    : FetchLatestCompliance<PolecatIdentityMapForAggregatesComplianceFixture, IDocumentSession, IQuerySession>;

public class identity_map_live_fetch_latest_compliance
    : LiveFetchLatestCompliance<PolecatIdentityMapForAggregatesComplianceFixture, IDocumentSession, IQuerySession>;

public class identity_map_async_fetch_latest_compliance
    : AsyncFetchLatestCompliance<PolecatIdentityMapForAggregatesComplianceFixture, IDocumentSession, IQuerySession>;

public class identity_map_strong_typed_identity_compliance
    : StrongTypedIdentityCompliance<PolecatIdentityMapForAggregatesComplianceFixture, IDocumentSession, IQuerySession>;
