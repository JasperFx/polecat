using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 30 -- JasperFx.Events.ComplianceTests 3.19.0 (jasperfx#1312, marten#6206, polecat#1158).
 *
 *   - EventRangeCountCompliance: IEventDatabase.CountEventsInRangesAsync, the number of live events in each
 *     sequence range, answered in one round trip. PolecatDatabase counts every range in one OPENJSON + CROSS
 *     APPLY COUNT_BIG(*) command, a forced range seek on pc_events' clustered key, leaving archived events out
 *     and narrowing by tenant under conjoined tenancy. Per-tenant partitioned events, which the suite cannot
 *     switch on, are covered by per_tenant_event_range_count_tests, and the seek by event_range_count_plan_tests.
 */

public class event_range_count_compliance
    : EventRangeCountCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
