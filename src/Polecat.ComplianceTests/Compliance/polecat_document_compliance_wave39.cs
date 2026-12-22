using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 39 (#1250, JasperFx 3.35.0 and 3.36.0): the document suites (jasperfx#1469, #1471, #1474, #1488) and the
 * shared LINQ suites (jasperfx#1473), ported from tests Marten, Polecat and Fisher each kept by hand. The flags and
 * seams they need are in PolecatDocumentComplianceFixture.Jfx335.cs. The OR-predicate facts for soft deletes and
 * conjoined tenancy ride the existing soft-delete and conjoined-tenancy enrolments.
 */

public class patching_compliance : PatchingCompliance<PolecatDocumentComplianceFixture>;

public class strong_typed_document_id_compliance : StrongTypedDocumentIdCompliance<PolecatDocumentComplianceFixture>;

public class document_identity_assignment_compliance
    : DocumentIdentityAssignmentCompliance<PolecatDocumentComplianceFixture>;

public class document_hierarchy_compliance : DocumentHierarchyCompliance<PolecatDocumentComplianceFixture>;

public class document_write_contract_compliance : DocumentWriteContractCompliance<PolecatDocumentComplianceFixture>;

/// <summary>
///     jasperfx#1488 part 2. Polecat sends a save's writes in the order they were queued, so a reference written before
///     the document it points at, or a referenced document deleted before what points at it, is refused by the foreign
///     key. Those four facts skip as known gaps; the rest pass.
/// </summary>
public class document_foreign_key_compliance : DocumentForeignKeyCompliance<PolecatDocumentComplianceFixture>
{
    private const string WriteOrdering =
        "a save does not order its writes by foreign key dependency (Marten does, through its unit of work)";

    private static readonly Dictionary<string, string> Gaps = new()
    {
        [nameof(inserts_are_ordered_so_a_reference_never_precedes_its_document)] = WriteOrdering,
        [nameof(deletes_are_ordered_so_a_document_outlives_its_references)] = WriteOrdering,
        [nameof(sub_classes_referencing_two_documents_are_written_after_both)] = WriteOrdering,
        [nameof(the_identity_can_be_the_foreign_key)] = WriteOrdering
    };

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        PolecatComplianceKnownGaps.SkipIfKnownGap(Gaps);
    }
}

// jasperfx#1473: the shared LINQ suites. They share one schema ("compliance_linq") and wipe it before every test.
public class linq_where_compliance : LinqWhereCompliance<PolecatDocumentComplianceFixture>;

public class linq_string_compliance : LinqStringCompliance<PolecatDocumentComplianceFixture>;

public class linq_date_compliance : LinqDateCompliance<PolecatDocumentComplianceFixture>;

public class linq_ordering_and_paging_compliance : LinqOrderingAndPagingCompliance<PolecatDocumentComplianceFixture>;

public class linq_select_compliance : LinqSelectCompliance<PolecatDocumentComplianceFixture>;

public class linq_aggregate_compliance : LinqAggregateCompliance<PolecatDocumentComplianceFixture>;

public class linq_child_collection_compliance : LinqChildCollectionCompliance<PolecatDocumentComplianceFixture>;

public class linq_group_by_compliance : LinqGroupByCompliance<PolecatDocumentComplianceFixture>;

public class linq_join_compliance : LinqJoinCompliance<PolecatDocumentComplianceFixture>;
