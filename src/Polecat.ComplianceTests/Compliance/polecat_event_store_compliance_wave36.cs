using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 36 -- binary documents (JasperFx.Events.ComplianceTests 3.33.0, jasperfx#1460), parity with Marten's
 * marten#6351 / marten#6355.
 */

/// <summary>
///     A document implementing <c>JasperFx.IBinaryDocument</c> gets its payload back on every load. Polecat keeps it
///     in a <c>binary_data varbinary(max)</c> column.
/// </summary>
public class binary_document_compliance : BinaryDocumentCompliance<PolecatDocumentComplianceFixture>;
