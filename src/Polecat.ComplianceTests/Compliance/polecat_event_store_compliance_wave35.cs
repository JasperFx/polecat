using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 35 -- DateOnly ids and tags (JasperFx.Events.ComplianceTests 3.32.1, jasperfx#1453 / #1457 / #1458), parity with
 * Marten 10.5.0 (marten#6341).
 */

/// <summary>
///     #1239. Documents keyed by a <c>DateOnly</c>, raw and as a strong-typed <c>ComplianceLedgerDay(DateOnly)</c>, in a
///     <c>date</c> id column.
/// </summary>
public class date_only_id_document_compliance : DateOnlyIdDocumentCompliance<PolecatDocumentComplianceFixture>;

/// <summary>
///     #1239 (jasperfx#1453). DateOnly DCB tag values under any culture, read back through the includeTags overload
///     (jasperfx#1457), and a <c>SingleTagProjection</c> keyed by the raw day (jasperfx#1458).
/// </summary>
public class dcb_date_only_tag_compliance
    : DcbDateOnlyTagCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
