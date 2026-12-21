using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 37 (jasperfx#1466): the rest of the fetch matrix. fetch_for_writing_compliance (wave 4) and
 * fetch_latest_compliance (wave 5) are its inline cells; these are the live and async ones. Every fetch
 * fact runs direct and batched, through PolecatComplianceBatch's aggregate fetches.
 */

public class live_fetch_for_writing_compliance
    : LiveFetchForWritingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class async_fetch_for_writing_compliance
    : AsyncFetchForWritingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class live_fetch_latest_compliance
    : LiveFetchLatestCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class async_fetch_latest_compliance
    : AsyncFetchLatestCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
