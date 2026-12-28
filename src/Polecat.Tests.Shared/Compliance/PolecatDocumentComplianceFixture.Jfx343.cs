using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * jasperfx#1562 item 7 (JasperFx 3.43): the LINQ shapes Marten kept local tests for after marten#6412. The list-partitioned
 * conjoined document axis (item 3) stays off: SQL Server has no LIST partitioning of a conjoined table.
 */
public partial class PolecatDocumentComplianceFixture
{
    /// <summary>A GroupBy whose Select builds an anonymous type with several aggregates.</summary>
    public override bool SupportsAnonymousTypeGroupByProjections => true;

    /// <summary>
    ///     #1243: a join's result selector that reads the unmatched side without a null check reads null, as Marten's
    ///     SQL does.
    /// </summary>
    public override bool SupportsUnguardedReadsOfAnUnmatchedJoinSide => true;

    /// <summary>Two Where() calls chained on the inner source of a join.</summary>
    public override bool SupportsChainedWheresOnAJoinedSource => true;
}
