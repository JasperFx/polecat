using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 37 (jasperfx#1466): the rest of the fetch matrix. fetch_for_writing_compliance (wave 4) and
 * fetch_latest_compliance (wave 5) are its inline Guid-keyed cells; these are the rest. Every fetch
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

// The string-keyed cells: the same matrix on a StreamIdentity.AsString store.
public class string_keyed_fetch_for_writing_compliance
    : StringKeyedFetchForWritingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class string_keyed_live_fetch_for_writing_compliance
    : StringKeyedLiveFetchForWritingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class string_keyed_async_fetch_for_writing_compliance
    : StringKeyedAsyncFetchForWritingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class string_keyed_fetch_latest_compliance
    : StringKeyedFetchLatestCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class string_keyed_live_fetch_latest_compliance
    : StringKeyedLiveFetchLatestCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class string_keyed_async_fetch_latest_compliance
    : StringKeyedAsyncFetchLatestCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
