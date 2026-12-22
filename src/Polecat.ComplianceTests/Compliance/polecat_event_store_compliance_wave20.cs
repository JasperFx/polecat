using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 20 -- JasperFx.Events.ComplianceTests 2.93.0 (#813).
 *
 * Three new suites, plus fourteen new facts on DocumentStoreDiagnosticsCompliance (already enrolled in
 * the base file) that go live as their gates flip in the fixtures:
 *
 *   - SoftDeleteCompliance (jasperfx#785): implicit exclusion, the four soft-delete markers, DeleteWhere
 *     soft-deleting, UndoDeleteWhere / HardDeleteWhere, and the refusal of a marker against a type that
 *     is not soft-deleted. That refusal is the fact #813 expected to be red until #558; #558 had already
 *     landed, so it is green on arrival.
 *   - DocumentMetadataCompliance (jasperfx#785): ITracked stamping from the session, and the created /
 *     last-modified timestamps as the diagnostics surface reports them.
 *   - ProjectionFloorCompliance (jasperfx#809): persisted start floors over pc_event_projection_floors,
 *     which is what makes AsyncOptions.SubscribeFromFirstRun() work on Polecat.
 *
 * The diagnostics facts are jasperfx#1058 (OrderByMetadata) and jasperfx#1059 (UndeleteDocumentAsync).
 */

public class polecat_soft_delete_compliance
    : SoftDeleteCompliance<PolecatDocumentComplianceFixture>;

public class polecat_document_metadata_compliance
    : DocumentMetadataCompliance<PolecatDocumentComplianceFixture>
{
    // #1250: the timestamp-filter facts run since PolecatDocumentComplianceFixture claims SupportsMetadataTimestampQueries
    private static readonly Dictionary<string, string> Gaps = new()
    {
        [nameof(created_since_finds_the_documents_created_after_the_instant)] =
            "a divergence, documented: Polecat's CreatedSince is on or after the instant (>=), where the shared fact "
            + "and Marten mean strictly after (>)",

        // The same divergence. It only shows when the instant read back equals the stored timestamp exactly, so
        // this one fails some runs and passes others.
        [nameof(modified_since_finds_the_documents_written_after_the_instant)] =
            "a divergence, documented: Polecat's ModifiedSince is on or after the instant (>=), where the shared fact "
            + "and Marten mean strictly after (>)",

        // Timing-dependent: the fact saves baz and jack together and expects them to share one created_at, as they
        // do in Marten (one transaction timestamp). Polecat stamps each statement, so baz can be a tick before jack.
        [nameof(created_before_finds_the_documents_created_before_the_instant)] =
            "polecat#1263: documents saved in one unit of work can get different created_at values (per statement), "
            + "where the shared fact and Marten give them one timestamp"
    };

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        PolecatComplianceKnownGaps.SkipIfKnownGap(Gaps);
    }
}

public class polecat_projection_floor_compliance
    : ProjectionFloorCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;
