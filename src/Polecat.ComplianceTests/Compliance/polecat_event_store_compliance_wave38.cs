using JasperFx.Events.ComplianceTests;

namespace Polecat.Tests.Compliance;

/*
 * Wave 38 (#1250, JasperFx 3.33.0 -> 3.36.1): the event and daemon suites JasperFx 3.35.0 and 3.36.0 moved up from
 * the tests Marten, Polecat and Fisher each kept by hand (jasperfx#1469, #1470, #1472, #1482, #1488). The flags and
 * seams they need are in PolecatComplianceFixture.Jfx335.cs, each false one with its reason.
 */

// jasperfx#1472: the new event suites
public class event_append_compliance
    : EventAppendCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class stream_identity_guard_compliance
    : StreamIdentityGuardCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class event_type_mapping_compliance
    : EventTypeMappingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>
{
    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        PolecatComplianceKnownGaps.SkipIfKnownGap(Gaps);
    }

    private static readonly Dictionary<string, string> Gaps = new()
    {
        [nameof(an_event_type_moved_to_another_namespace_reads_back_as_the_type_registered_under_its_name)] =
            "a stored event resolves by its .NET type name before its event type name, so a type moved to another "
            + "namespace reads back as the old type while it is still loaded"
    };
}

public class aggregation_convention_compliance
    : AggregationConventionCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class projection_validation_compliance
    : ProjectionValidationCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class event_skipping_compliance
    : EventSkippingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

// jasperfx#1472: the DCB tag lifecycle and the DCB under conjoined tenancy
public class dcb_tag_lifecycle_compliance
    : DcbTagLifecycleCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class dcb_conjoined_tenancy_compliance
    : DcbConjoinedTenancyCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

// jasperfx#1469: the failure categories ComplianceExceptionKind declared and no running fact asserted
public class event_failure_category_compliance
    : EventFailureCategoryCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>
{
    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        PolecatComplianceKnownGaps.SkipIfKnownGap(Gaps);
    }

    private const string StreamLocked =
        "a session that times out waiting on another session's stream lock throws SqlClient's timeout, not "
        + "StreamLockedException";

    private static readonly Dictionary<string, string> Gaps = new()
    {
        [nameof(an_exclusive_fetch_of_a_stream_another_session_holds_fails_as_stream_locked)] = StreamLocked,
        [nameof(append_exclusive_to_a_stream_another_session_holds_fails_as_stream_locked)] = StreamLocked,
        [nameof(reading_a_stream_with_an_event_of_an_unknown_type_fails_as_an_unknown_event_type)] =
            "reading a stream skips an event whose type it cannot resolve instead of throwing UnknownEventTypeException",
        [nameof(reading_a_stream_with_an_unreadable_event_fails_as_a_deserialization_failure)] =
            "reading a stream lets System.Text.Json's JsonException out instead of EventDeserializationFailureException"
    };
}

// jasperfx#1470 / #1482: the daemon contract
public class extended_progression_compliance
    : ExtendedProgressionCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class high_water_advance_compliance
    : HighWaterAdvanceCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class read_your_writes_compliance
    : ReadYourWritesCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class transient_batch_build_compliance
    : TransientBatchBuildCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class multi_database_daemon_compliance
    : MultiDatabaseDaemonCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>;

public class daemon_error_handling_compliance
    : DaemonErrorHandlingCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>
{
    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        PolecatComplianceKnownGaps.SkipIfKnownGap(Gaps);
    }

    private static readonly Dictionary<string, string> Gaps = new()
    {
        [nameof(an_unreadable_event_under_the_skip_policy_is_dead_lettered_and_the_shard_carries_on)] =
            "an event the daemon cannot deserialize under the skip policy is not written to the dead letter table"
    };
}

// jasperfx#1488 part 3: database-per-tenant tenancy. Its three databases are scoped per worker (ConnectionSource.Scoped)
// and kept between runs, like the explorer arms' (wave 18).
public class multi_database_tenancy_compliance
    : MultiDatabaseTenancyCompliance<PolecatComplianceFixture, IDocumentSession, IQuerySession>
{
    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        PolecatComplianceKnownGaps.SkipIfKnownGap(Gaps);
    }

    private const string Positions =
        "the EventStorePosition a save reports names the store's default database (\"Polecat\") rather than the "
        + "tenant's own, so a read-your-writes wait cannot find the database";

    private static readonly Dictionary<string, string> Gaps = new()
    {
        [nameof(an_appended_position_names_the_tenants_database)] = Positions,
        [nameof(each_database_is_waited_on_by_its_own_progression)] = Positions,
        [nameof(a_position_read_back_from_its_text_finds_its_database)] = Positions
    };
}
