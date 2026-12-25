using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Weasel.Storage;

namespace Polecat.Events.Daemon;

/// <summary>
///     SQL Server implementation of IEventLoader. Loads event batches by seq_id range from pc_events.
///     Resilience (Polly) + loading metrics are layered on by the lifted
///     <see cref="ResilientEventLoader"/> decorator (jasperfx#329) that wraps this loader at
///     <c>BuildEventLoader</c> time — this class is the bare inner loader.
/// </summary>
/// <remarks>
///     <para>
///         <b>#989: the paging, skip accounting, ceiling calculation and cancellation translation are the
///         shared <see cref="EventLoaderBase" />'s</b> (weasel#566), the base Fisher's loader already
///         derives from. Polecat supplies the SQL through <see cref="SqlServerEventPagingDialect" /> and the
///         row hydration below. Adopting it also brings <c>EventPage.LastObservedSequence</c> (jasperfx#667)
///         on every page, not only on the old client-side fallback path.
///     </para>
///     <para>
///         #550: a subscription or projection that names its event types gets that allow list pushed into
///         the SQL, so non-matching rows are never read off the wire, hydrated or deserialized. The list is
///         Weasel's <see cref="EventTypeAllowList" />, which adds the framework markers (#557), the upcast
///         sources (#561), and reads everything for an interface or abstract type (weasel#845). See
///         <see cref="SqlServerEventPagingDialect" /> for how it renders, at any length (weasel#846).
///     </para>
///     <para>
///         <b>#1065: a shard that sets <c>IncludeArchivedEvents</c> reads archived events</b>, in a continuous
///         run and in a rebuild, as Marten's daemon does and as the per-identity rebuild (#1060) already did.
///         Before 6.0 this loader never passed the flag through, so every shard left archived events out.
///     </para>
/// </remarks>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: hydrates IEvent batches via EventGraph.Wrap (routed through ISerializer.FromJson). Event types are preserved by EventGraph registration on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.FromJson and Event<T>.MakeGenericType are annotated RDC. AOT consumers register concrete event types ahead of time.")]
internal class PolecatEventLoader : EventLoaderBase
{
    private const int BdataOrdinal = 10;
    private const int DotNetTypeOrdinal = 8;
    private const int TypeOrdinal = 5;

    private readonly EventGraph _events;
    private readonly StoreOptions _options;
    private readonly string _connectionString;

    // marten#6003 / #1053: whether the shard's projection slices by DCB tag, so its events need their tags, and the
    // shard's tenant under tenant-partitioned events
    private readonly bool _includeTags;
    private readonly string? _tenantFilter;

    // #756: fixed for the loader's lifetime, computed from the same options the dialect composes the SELECT
    // from, so the two cannot disagree about where a metadata column is.
    private readonly Internal.MetadataSlots _metadataSlots;

    public PolecatEventLoader(EventGraph events, StoreOptions options, string connectionString,
        EventFilterable? filtering = null, string? tenantFilter = null)
        : base(new SqlServerEventPagingDialect(options, events), new EventLoaderOptions
        {
            // #163 Phase 2: a per-tenant rebuild/subscription shard scopes the load to one tenant so it
            // reads only that tenant's bounded sequence range, not the whole store. Null = store-global.
            TenantId = tenantFilter,
            EventTypes = EventTypeAllowList.For(events, filtering),

            // #1065: the shard's own IncludeArchivedEvents, as Marten's loader takes it. pc_events carries
            // is_archived itself, so with archived-stream partitioning leaving the predicate
            // out reads both partitions, and there is no stream join to drop.
            IncludeArchivedEvents = filtering?.IncludeArchivedEvents ?? false
        })
    {
        _events = events;
        _options = options;
        _connectionString = connectionString;
        _metadataSlots = Internal.MetadataSlots.Compute(options.Events);
        _includeTags = includeEventTags(filtering);
        _tenantFilter = tenantFilter;
    }

    // A composite loads the events once for all of its members, so it reads the stored tags back when any member
    // groups by them (IdentityFromTag, a SingleTagProjection, an [AggregateByTag] snapshot, jasperfx#1420). The
    // composite itself never sets IncludeEventTags, so its tag-sliced members used to see no tags and build nothing.
    private static bool includeEventTags(EventFilterable? filtering)
        => filtering is not null
           && (filtering.IncludeEventTags
               || filtering is JasperFx.Events.Projections.Composite.CompositeProjection<IDocumentSession, IQuerySession> composite
               && composite.AllProjections().OfType<EventFilterable>().Any(x => x.IncludeEventTags));

    /// <summary>
    ///     The base's load, plus the events' tags for a projection that slices by DCB tag (marten#6003, #1053).
    /// </summary>
    /// <remarks>
    ///     An event the store can't deserialize is reported on <see cref="EventPage.Unreadable" /> by Weasel's
    ///     <see cref="EventLoaderBase" /> itself when the request parks such events (weasel#901), from the stream and
    ///     tenant <see cref="EventDeserializationFailureException" /> carries.
    /// </remarks>
    public override async Task<EventPage> LoadAsync(EventRequest request, CancellationToken token)
    {
        var page = await base.LoadAsync(request, token).ConfigureAwait(false);

        if (_includeTags && page.Count > 0)
        {
            await EventTagHydrator.HydrateAsync(_options.ConnectionSourceFor(_connectionString), _events, page, _tenantFilter, token)
                .ConfigureAwait(false);
        }

        return page;
    }

    protected override async ValueTask<DbConnection> OpenConnectionAsync(CancellationToken token)
    {
        var conn = _options.CreateConnection(_connectionString);
        try
        {
            await conn.OpenAsync(token).ConfigureAwait(false);
            return conn;
        }
        catch
        {
            await conn.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    // The base binds each parameter's DbType but no size, and an unsized string is declared at its own
    // length, which gives the plan cache one entry per distinct value. Size them as AddVarChar does.
    protected override void ConfigureCommand(DbCommand command)
    {
        foreach (SqlParameter parameter in command.Parameters)
        {
            if (parameter.Size != 0) continue;

            parameter.Size = parameter.SqlDbType switch
            {
                System.Data.SqlDbType.VarChar => 8000,
                System.Data.SqlDbType.NVarChar => -1,
                _ => parameter.Size
            };
        }
    }

    /// <summary>
    ///     The daemon's own row hydration, for the readers that must read a row exactly as a shard would: the
    ///     per-identity rebuild's re-fold (#1060) and the stored-event rewrite (#1034). The row has to be in
    ///     <see cref="Internal.PcEventsRowReader.ComposeSelectColumns" />'s order. Null when the row's
    ///     <c>dotnet_type</c> resolves to nothing.
    /// </summary>
    internal ValueTask<IEvent?> ReadRowAsync(DbDataReader reader, CancellationToken token)
        => ReadEventAsync(reader, token);

    /// <summary>
    ///     The exception a shard raises for a row whose <c>dotnet_type</c> resolves to nothing.
    /// </summary>
    /// <remarks>
    ///     marten#6457: a row another writer left with a NULL or empty <c>dotnet_type</c> is named by its event type
    ///     name, as <see cref="EventGraph.ResolveStoredEventTypeOrThrow" /> names it on the session's reads.
    /// </remarks>
    internal static UnknownEventTypeException UnknownEventTypeFor(DbDataReader reader, long sequence)
    {
        var dotNetTypeName = reader.IsDBNull(DotNetTypeOrdinal) ? null : reader.GetString(DotNetTypeOrdinal);
        return new(string.IsNullOrEmpty(dotNetTypeName) ? reader.GetString(TypeOrdinal) : dotNetTypeName, sequence);
    }

    protected override void ReportLastObservedSequence(EventPage page, long? lastObservedSequence)
        => page.LastObservedSequence = lastObservedSequence;

    /// <summary>
    ///     #1260: an event skipped under <c>SkipSerializationErrors</c> is dead-lettered for the shard, as Marten's loader
    ///     does, so the skip leaves a record of what was not applied. An unknown event type skipped under
    ///     <c>SkipUnknownEvents</c> is not: there is no body to keep for it, and Marten only logs it too.
    /// </summary>
    protected override async ValueTask RecordSkippedEventAsync(Exception ex, EventRequest request,
        CancellationToken token)
    {
        var failure = findDeserializationFailure(ex);
        if (failure == null || request.Runtime == null) return;

        await request.Runtime.RecordDeadLetterEventAsync(failure.ToDeadLetterEvent(request.Name))
            .ConfigureAwait(false);
    }

    private static EventDeserializationFailureException? findDeserializationFailure(Exception? ex)
    {
        for (var current = ex; current != null; current = current.InnerException)
        {
            if (current is EventDeserializationFailureException failure) return failure;
        }

        return null;
    }

    // #368 / jasperfx#565: a typed exception carrying its own ShardFailureCategory, so a shard paused by an
    // unregistered event type reports UnknownEventType with the offending sequence rather than classifying
    // as Other with no detail.
    protected override Exception UnresolvedEventTypeException(DbDataReader reader, long sequence)
        => UnknownEventTypeFor(reader, sequence);

    // marten#6003 / #1053: the row's stream and tenant ride the failure, so a single-stream projection can park the
    // stream it belongs to
    private EventDeserializationFailureException unreadable(long sequence, string typeName, object rawStreamId,
        string tenantId, Exception inner)
        => new(sequence, typeName, inner)
        {
            StreamId = _events.StreamIdentity == StreamIdentity.AsGuid && rawStreamId is Guid id ? id : null,
            StreamKey = _events.StreamIdentity == StreamIdentity.AsGuid ? null : rawStreamId.ToString(),
            TenantId = tenantId
        };

    /// <summary>
    ///     One of the five hydration paths CLAUDE.md lists. Returns null for a row whose <c>dotnet_type</c>
    ///     resolves to nothing, which the base turns into a skip or an <see cref="UnknownEventTypeException" />
    ///     according to <c>SkipUnknownEvents</c>.
    /// </summary>
    protected override async ValueTask<IEvent?> ReadEventAsync(DbDataReader reader, CancellationToken token)
    {
        var seqId = reader.GetInt64(0);
        var eventId = reader.GetGuid(1);
        var rawStreamId = reader.GetValue(2);
        var eventVersion = reader.GetInt64(3);
        var json = reader.GetString(4);
        var typeName = reader.GetString(5);
        var eventTimestamp = reader.GetFieldValue<DateTimeOffset>(6);
        var tenantId = reader.GetString(7);
        var dotNetTypeName = reader.IsDBNull(DotNetTypeOrdinal) ? null : reader.GetString(DotNetTypeOrdinal);
        var isArchived = reader.GetBoolean(9);
        // #388: non-null bdata means this row's payload is binary, not JSON.
        var isBinary = !reader.IsDBNull(BdataOrdinal);

        object data;
        IEventType mapping;

        if (_events.TryFindUpcast(typeName, isBinary, out var transformation))
        {
            // Upcast FIRST, so the dotnet_type hint cannot shadow a registered transformation
            // (marten#4680). The async delegate, because the daemon's read is awaited.
            try
            {
                data = await _events
                    .UpcastAsync(transformation!, json, _options.Serializer, token)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // An upcast that throws is a payload-shape problem like any other failed deserialization, so
                // it carries the same ShardFailureCategory and obeys the same SkipSerializationErrors policy
                // (the base classifies it) rather than pausing the shard as something new.
                throw unreadable(seqId, typeName, rawStreamId, tenantId, ex);
            }

            mapping = _events.EventMappingFor(transformation!.EventType);
        }
        else
        {
            // #1259: by the stored event type name first, as every other hydration path
            var resolvedType = _events.ResolveStoredEventType(typeName, dotNetTypeName);
            if (resolvedType == null)
            {
                return null;
            }

            try
            {
                data = _events.DeserializeEventData(resolvedType, json, reader, BdataOrdinal, _options.Serializer);
            }
            catch (Exception ex)
            {
                // #368 / jasperfx#565: report the store's type alias (the `type` column) rather than the
                // assembly-qualified dotnet_type, matching what ShardFailure.Event.EventTypeName carries
                // everywhere else and what a client-side consumer can act on.
                throw unreadable(seqId, typeName, rawStreamId, tenantId, ex);
            }

            mapping = _events.EventMappingFor(resolvedType);
        }

        var @event = mapping.Wrap(data);

        @event.Id = eventId;
        @event.Sequence = seqId;
        @event.Version = eventVersion;
        @event.Timestamp = eventTimestamp;
        @event.TenantId = tenantId;
        @event.EventTypeName = typeName;
        @event.DotNetTypeName = dotNetTypeName!;
        @event.IsArchived = isArchived;

        // #756: the opt-in metadata columns. Before #756 this loader never selected them, so every event the
        // daemon handed to a subscription or an async projection had a null CorrelationId, CausationId,
        // Headers and UserName.
        Internal.PcEventsRowReader.ReadMetadata(reader, @event, _metadataSlots, _options.Serializer);

        if (_events.StreamIdentity == StreamIdentity.AsGuid && rawStreamId is Guid g)
        {
            @event.StreamId = g;
        }
        else
        {
            @event.StreamKey = rawStreamId.ToString();
        }

        return @event;
    }
}
