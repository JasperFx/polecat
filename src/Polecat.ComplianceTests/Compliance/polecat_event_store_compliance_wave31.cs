using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 31 -- JasperFx.Events.ComplianceTests 3.20.0 (jasperfx#1316-#1319, #1322; polecat#1162, #1165, #1166, #1168, #1169).
 *
 *   - DcbTagQueryAndConsistencyCompliance (enrolled since wave 4) gains the jasperfx#1316 facts, gated by
 *     SupportsDcbConflictDetails: a lost boundary names the first conflicting sequence, its event type and only
 *     the queried tags that moved. Polecat reads them in the transaction that lost, and only when it lost; a
 *     boundary whose student AND course moved is now one violation naming both, not two.
 *   - EventTagReadCompliance: EventQuery.IncludeTags and QueryByTagsAsync(query, includeTags: true) hydrate
 *     every tag of a page's events in one extra round trip keyed on the page's sequences
 *     (EventTagHydrator.HydrateForReadAsync). Tags stays null when not asked for, and is empty, not null, for
 *     an untagged event that was.
 *   - TagValueListingCompliance: IEventDatabase.FetchTagValuesAsync (jasperfx#1317), a tag type's values paged
 *     by value with a keyset along the tag table's primary key, each with its live event count and sequence span.
 *     Every type pages in SQL Server's own order of the stored value (jasperfx#1323 decision 4: uniqueidentifier
 *     order for a Guid), and the prefix is matched ordinally and case-insensitively against the string form.
 *   - SingleStreamRebuildCompliance (jasperfx#1322, #1169): IEventStore.RebuildSingleStreamAsync by document type or
 *     projection name, forwarded to Advanced.RebuildSingleStreamAsync<T> after the contract's refusals.
 *   - DocumentIndexUsageCompliance: IDocumentStoreDiagnostics.DescribeIndexUsageAsync over sys.indexes,
 *     sys.dm_db_index_usage_stats and sys.dm_db_partition_stats. The fixture replays the suite's declared
 *     indexes as Index / UniqueIndex.
 */

public class event_tag_read_compliance
    : EventTagReadCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class document_index_usage_compliance
    : DocumentIndexUsageCompliance<PolecatDocumentComplianceFixture>;

public class tag_value_listing_compliance
    : TagValueListingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class single_stream_rebuild_compliance
    : SingleStreamRebuildCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
