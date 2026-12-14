using JasperFx.Events;
using JasperFx.Events.Aggregation;
using Weasel.Core;
using Weasel.Core.Migrations;
using Weasel.SqlServer;
using Weasel.SqlServer.Tables;

namespace Polecat.Events.Schema;

/// <summary>
///     Groups the event store tables (pc_streams, pc_events, pc_event_progression, and the tables
///     flat table projections write to) into a single Weasel feature schema for coordinated migrations.
/// </summary>
internal class EventStoreFeatureSchema : FeatureSchemaBase
{
    private readonly EventGraph _events;
    private readonly IReadOnlyList<NaturalKeyDefinition> _naturalKeys;
    private readonly IReadOnlyList<Table> _flatTables;
    private readonly IReadOnlyList<(string ProjectionName, uint Version, Type IdentityType)> _sliceIndexes;

    /// <summary>
    ///     One answer to "what does the event store declare", because the whole-database schema and a
    ///     session's first use both have to apply it and must not disagree.
    /// </summary>
    public EventStoreFeatureSchema(StoreOptions options)
        : base("EventStore", new SqlServerMigrator())
    {
        _events = options.EventGraph;

        // #1217: with the natural keys of aggregates auto-registered by a first fetch by key (#1131)
        _naturalKeys = options.Projections.AllIncludingRegisteredAfterBuild()
            .OfType<IAggregateProjection>()
            .Where(p => p.NaturalKeyDefinition != null)
            .Select(p => p.NaturalKeyDefinition!)
            .ToList();

        _flatTables = options.Projections.AllFlatTableProjections()
            .Select(p => p.Table)
            .DistinctBy(t => t.Identifier.QualifiedName, StringComparer.OrdinalIgnoreCase)
            .ToList();

        _sliceIndexes = SliceIndexTable.IndexedProjections(options).ToList();
    }

    public override Type StorageType => typeof(EventStoreFeatureSchema);

    protected override IEnumerable<ISchemaObject> schemaObjects()
    {
        // Streams table must be created first (events table references it via FK)
        yield return _events.BuildStreamsTable();

        // When UseArchivedStreamPartitioning is enabled, the EventsTable configures
        // Weasel.SqlServer's Table.SqlServerPartitioning which generates the partition
        // function, scheme, and ON clause DDL automatically.
        yield return _events.BuildEventsTable();
        yield return _events.BuildEventProgressionTable();

        // #1167 (jasperfx#1321, marten#6212): the plan and queue of a rebuild by identity. Storage only until that
        // rebuild is built; always created, as Marten and Fisher create theirs, and empty on a store that never
        // rebuilds by identity
        yield return new RebuildPlanTable(_events);
        yield return new RebuildQueueTable(_events);

        // #813 (jasperfx#809): projection start floors, on by default since Polecat 6
        // (Events.EnableProjectionFloors) and left out under RestoreV5Defaults()
        if (_events.EnableProjectionFloors)
        {
            yield return _events.BuildEventProjectionFloorsTable();
        }

        // jasperfx#1215 / #1222: the event-range marks of rewrites and backfills, on by default in Polecat 6
        // (Events.EnableEventRangeMarks) and left out under RestoreV5Defaults()
        if (_events.EnableEventRangeMarks)
        {
            yield return new EventRangeMarksTable(_events);
        }

        // marten#6003 / #1053: parked projection identities, on by default in Polecat 6
        // (Events.EnableParkedIdentities) and left out under RestoreV5Defaults()
        if (_events.EnableParkedIdentities)
        {
            yield return new ParkedIdentitiesTable(_events);
        }

        // marten#6003 / #1053: the slice index of each multi-stream projection that opted in with UseSliceIndex().
        // Its start is an event-range mark, so it needs those too.
        if (_events.SupportsSliceIndex)
        {
            foreach (var (projectionName, version, identityType) in _sliceIndexes)
            {
                yield return new SliceIndexTable(_events, projectionName, version, identityType);
            }
        }

        // #1054 (marten#6007): the skipped high water ranges and the late events found in them, on by default
        // in Polecat 6 (Events.EnableHighWaterSkipTracking) and left out under RestoreV5Defaults()
        if (_events.EnableHighWaterSkipTracking)
        {
            yield return new HighWaterSkipsTable(_events);
            yield return new HighWaterLateEventsTable(_events);
        }

        // Per-tenant partitioning registry (#163 / polecat#171). Only materialized when the feature is
        // on, so off-flag stores see no schema delta. The registry (pc_tenant_partitions: tenant_id ->
        // ordinal) is owned by the Weasel.SqlServer ManagedTenantPartitions strategy; the physical
        // partition function/scheme are emitted as part of the partitioned pc_events DDL above, and the
        // per-tenant pc_events_sequence_{ordinal} objects are created on demand at first append.
        // #335: tenant-partitioned documents share the same one-registry-per-database, so the registry
        // also materializes when only the document-side policy is on.
        if (_events.AnyTenantPartitioning)
        {
            foreach (var schemaObject in
                     ((Weasel.Core.Migrations.IFeatureSchema)_events.TenantPartitionManager).Objects)
            {
                yield return schemaObject;
            }

            // #1057: what an insert into a table of your own partitioned per tenant
            // (Storage.PartitionPerTenant) calls for the tenant's ordinal. Only with such a table, so
            // every other tenant-partitioned store sees no schema delta.
            if (_events.HasTablesPartitionedPerTenant)
            {
                yield return _events.BuildTenantOrdinalFunction();
            }
        }

        // Tag tables for DCB support
        foreach (var tagRegistration in _events.TagTypes)
        {
            yield return _events.BuildEventTagTable(tagRegistration);
        }

        // gh-515: the side table the DCB boundary check serializes on. One table for every registered
        // tag type, so it materializes once as soon as any tag type exists — a store with no tag types
        // has no DCB boundaries to guard and sees no schema delta.
        if (_events.TagTypes.Count > 0)
        {
            yield return _events.BuildDcbTagVersionTable();

            // #890: every value that table holds comes from here, so a row deleted by a tombstone and
            // created again can never match a capture of the old one.
            yield return _events.BuildDcbTagVersionSequence();
        }

        // Natural key tables
        foreach (var naturalKey in _naturalKeys)
        {
            yield return new NaturalKeyTable(_events, naturalKey);
        }

        // #882: the projection used to create its own table the first time an event reached it, which
        // kept it away from AutoCreate, from the migration lock and from every database but the first.
        foreach (var flatTable in _flatTables)
        {
            yield return flatTable;
        }
    }
}
