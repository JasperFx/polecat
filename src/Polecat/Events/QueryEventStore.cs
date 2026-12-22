using System.Diagnostics.CodeAnalysis;
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using JasperFx.Events;
using JasperFx.Events.Tags;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Polecat.Events.Internal;
using Polecat.Events.Linq;
using Polecat.Internal;
using Polecat.Linq;
using Polecat.Storage;

namespace Polecat.Events;

/// <summary>
///     Read-only event store implementation. Fetches events and stream state from the database.
///     All SQL execution routes through session's Polly-wrapped centralized methods.
/// </summary>
// #256: also implements JasperFx.Events.IReadOnlyEventStore (FetchStream/FetchStreamState/QueryEvents)
// so DocumentStore.OpenReadOnlyEventStore() can return this as IReadOnlyEventStore. All of its members
// are already present on the read store.
internal partial class QueryEventStore : IQueryEventStore, IReadOnlyEventStore
{
    private readonly QuerySession _session;
    private readonly StoreOptions _options;
    private readonly string? _tenantScope;
    protected readonly EventGraph _events;

    // #674: one compiled assignment per aggregate type — null for a type with no Id member. Replaces a
    // has-an-Id boolean cache that re-reflected the property on every call anyway.
    private static readonly ConcurrentDictionary<Type, Action<object, object>?> _identityAssignerCache = new();

    /// <param name="tenantScope">
    ///     The tenant to read as when it is not the session's, which is what a <c>ForTenant</c> view is.
    ///     #905: every read here ran as the session's tenant, so a view answered with another tenant's
    ///     events, and <c>FetchForWriting</c> folded them into the aggregate it handed back.
    /// </param>
    public QueryEventStore(QuerySession session, EventGraph events, StoreOptions options, string? tenantScope = null)
    {
        _session = session;
        _events = events;
        _options = options;
        _tenantScope = tenantScope;
    }

    private string TenantId => _tenantScope ?? _session.TenantId;

    /// <summary>
    ///     The session's aggregate identity map belongs to the session's tenant and is keyed by id alone,
    ///     so a view of another tenant neither reads it nor adds to it.
    /// </summary>
    protected bool UsesAggregateIdentityMap => TenantId == _session.TenantId;

    /// <summary>
    ///     Where a document this store reads as part of an event read comes from, which has to be the same
    ///     tenant as the events.
    /// </summary>
    protected virtual IQuerySession DocumentReads => _session;

    /// <remarks>
    ///     ⚠️ <b>Upcasting deliberately does not apply here</b> (#561). This overload is the one read
    ///     path that never builds an <see cref="IEvent" /> envelope: it filters on
    ///     <typeparamref name="T" />'s own event type name and deserializes the bare <c>data</c>
    ///     column straight to <typeparamref name="T" />, so there is no stored-name-to-new-type
    ///     decision for a transformation to make — by naming <typeparamref name="T" /> the caller has
    ///     already made it.
    ///     <para>
    ///     What that means in practice: rows written under an OLDER schema of
    ///     <typeparamref name="T" />'s own name are read here as raw <typeparamref name="T" /> with
    ///     no transformation, where <c>QueryAllRawEvents()</c> would upcast them. Use
    ///     <c>QueryAllRawEvents()</c> when a store has upcasters registered and the query has to see
    ///     post-migration payloads.
    ///     </para>
    /// </remarks>
    public IPolecatQueryable<T> QueryRawEventDataOnly<T>() where T : class
    {
        _events.AddEventType(typeof(T));
        var eventTypeName = _events.EventMappingFor(typeof(T)).EventTypeName;
        var provider = new EventLinqQueryProvider(_session, _events, eventTypeName, typeof(T), _options, _tenantScope);
        return new PolecatLinqQueryable<T>(provider);
    }

    public IPolecatQueryable<IEvent> QueryAllRawEvents()
    {
        var provider = new EventLinqQueryProvider(_session, _events, _tenantScope);
        return new PolecatLinqQueryable<IEvent>(provider);
    }

    /// <summary>
    ///     <see cref="QueryAllRawEvents" /> with archived events left in, for the one caller that has to
    ///     reach every stored row. A predicate naming <see cref="IEvent.IsArchived" /> still narrows it.
    /// </summary>
    internal IPolecatQueryable<IEvent> QueryAllRawEventsIncludingArchived()
    {
        var provider = new EventLinqQueryProvider(_session, _events, _tenantScope, includeArchived: true);
        return new PolecatLinqQueryable<IEvent>(provider);
    }

    /// <summary>
    ///     jasperfx#1094: the event envelope (sequence, stream, timestamp, event type, correlation and
    ///     causation ids, tenant) as a plain <see cref="IQueryable{T}" /> of <see cref="IEvent" />, so a
    ///     store-agnostic tool can filter and order events by metadata with LINQ. The same provider as
    ///     <see cref="QueryAllRawEvents" />; an untranslatable member throws naming it, and the shared
    ///     JasperFx.Events.Documents terminators work on the result because the provider implements
    ///     <see cref="JasperFx.Events.Documents.IDocumentQueryExecutor" />.
    /// </summary>
    /// <param name="tenantId">
    ///     Optional tenant scope, by the <see cref="QueryStreamStates" /> rule: refused with
    ///     <see cref="NotSupportedException" /> on a store without conjoined tenancy.
    /// </param>
    public IQueryable<IEvent> QueryRawEvents(string? tenantId = null)
    {
        if (tenantId != null && _events.TenancyStyle != TenancyStyle.Conjoined)
        {
            throw new NotSupportedException(
                $"A tenantId was supplied to {nameof(QueryRawEvents)}, but this event store has no tenant " +
                "dimension (Events.TenancyStyle is not Conjoined). A tenant filter must be honored or " +
                "refused, never silently ignored: unscoped results would read as tenant-scoped. See jasperfx#1094.");
        }

        var provider = new EventLinqQueryProvider(_session, _events, tenantId ?? _tenantScope);
        return new PolecatLinqQueryable<IEvent>(provider);
    }

    /// <summary>
    ///     jasperfx#740 (#534): the streams table as a real <see cref="IQueryable{T}"/> of
    ///     <see cref="StreamState"/> — the read surface behind the Stream Compaction Policies
    ///     (<c>AggregateType == typeof(X) &amp;&amp; Version - CompactedVersion &gt; N &amp;&amp;
    ///     !IsArchived</c>). Every public get member of <see cref="StreamState"/> translates in
    ///     <c>Where()</c>/<c>OrderBy()</c>; an untranslatable member throws naming it. Executed
    ///     through the shared JasperFx.Events.Documents terminators (the provider implements
    ///     <see cref="JasperFx.Events.Documents.IDocumentQueryExecutor"/>) or Polecat's own.
    /// </summary>
    /// <param name="tenantId">
    ///     Optional tenant scope. Refused with <see cref="NotSupportedException"/> on a store
    ///     without conjoined tenancy — a tenant filter this store cannot honor must never
    ///     silently return the unscoped global set (the jasperfx#737 rule).
    /// </param>
    public IQueryable<StreamState> QueryStreamStates(string? tenantId = null)
    {
        if (tenantId != null && _events.TenancyStyle != TenancyStyle.Conjoined)
        {
            throw new NotSupportedException(
                $"A tenantId was supplied to {nameof(QueryStreamStates)}, but this event store has no tenant " +
                "dimension (Events.TenancyStyle is not Conjoined). A tenant filter must be honored or refused, " +
                "never silently ignored — unscoped results would read as tenant-scoped. See jasperfx#740.");
        }

        var provider = new StreamStateLinqQueryProvider(_session, _events, tenantId ?? _tenantScope);
        return new PolecatLinqQueryable<StreamState>(provider);
    }

    /// <summary>
    ///     jasperfx#1073: the bodies of every event stored as exactly <typeparamref name="T" />, across
    ///     all streams, as a composable <see cref="IQueryable{T}" />. The same provider as
    ///     <see cref="QueryRawEventDataOnly{T}" /> (filtered to <typeparamref name="T" />'s own event type
    ///     name, the <c>data</c> column translated through Polecat's document LINQ member resolution, an
    ///     untranslatable member refused by name), executed through the shared JasperFx.Events.Documents
    ///     terminators because the provider implements
    ///     <see cref="JasperFx.Events.Documents.IDocumentQueryExecutor" />.
    /// </summary>
    /// <remarks>
    ///     Like <see cref="QueryRawEventDataOnly{T}" />, rows in an archived stream are left out and
    ///     upcasting does not apply: naming <typeparamref name="T" /> is the stored-type decision.
    /// </remarks>
    /// <param name="tenantId">
    ///     Optional tenant scope, by the <see cref="QueryStreamStates" /> rule: refused with
    ///     <see cref="NotSupportedException" /> on a store without conjoined tenancy, so a tenant filter
    ///     this store cannot honor never silently returns the unscoped set.
    /// </param>
    public IQueryable<T> QueryEventData<T>(string? tenantId = null) where T : class
    {
        if (tenantId != null && _events.TenancyStyle != TenancyStyle.Conjoined)
        {
            throw new NotSupportedException(
                $"A tenantId was supplied to {nameof(QueryEventData)}<{typeof(T).Name}>, but this event store has " +
                "no tenant dimension (Events.TenancyStyle is not Conjoined). A tenant filter must be honored or " +
                "refused, never silently ignored: unscoped results would read as tenant-scoped. See jasperfx#1073.");
        }

        _events.AddEventType(typeof(T));
        var eventTypeName = _events.EventMappingFor(typeof(T)).EventTypeName;
        var provider = new EventLinqQueryProvider(_session, _events, eventTypeName, typeof(T), _options,
            tenantId ?? _tenantScope);
        return new PolecatLinqQueryable<T>(provider);
    }

    /// <summary>
    ///     #256 / #532 (jasperfx#737): query events across all streams with metadata filters,
    ///     inclusive timestamp/sequence windows, multi-type union, DCB tag conditions, and
    ///     pagination — the full JasperFx <see cref="EventQuery" /> surface. All supplied filters
    ///     AND-combine; results are ordered by the store-global sequence ascending and
    ///     <see cref="PagedEvents.TotalCount" /> is the match count across every page.
    ///     The correlation/causation/user-name filters are honored only when the event store
    ///     actually captures that metadata column (the <c>Enable*</c> flag), since a disabled
    ///     column isn't populated — a query supplying one of those against a store that does not
    ///     capture it is REFUSED by <see cref="EventQuery.AssertFiltersAreSupported" /> (never
    ///     silently ignored; unfiltered results would read as filtered).
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    public async Task<PagedEvents> QueryEventsAsync(EventQuery query, CancellationToken token = default)
    {
        query.AssertFiltersAreSupported(SupportedEventQueryFilters());

        IQueryable<IEvent> queryable = QueryAllRawEvents();

        // #353 / jasperfx#555 — honour the tenant scope the Event Explorer sets. On a conjoined
        // multi-tenant store the same event can exist under two tenants, so the Explorer sets
        // EventQuery.TenantId to isolate one; TenantIsOneOf overrides the implicit session-tenant filter
        // the event LINQ provider adds for conjoined stores. A null TenantId is left untouched, preserving
        // the pre-existing per-session-tenant paging contract.
        if (query.TenantId != null)
        {
            queryable = queryable.TenantIsOneOf(query.TenantId);
        }

        // jasperfx#737: EventTypeName and EventTypeNames union through CombinedEventTypeNames(),
        // so both spellings share one code path and the single/plural semantics stay upstream.
        var eventTypeNames = query.CombinedEventTypeNames();
        if (eventTypeNames.Count == 1)
        {
            var single = eventTypeNames[0];
            queryable = queryable.Where(e => e.EventTypeName == single);
        }
        else if (eventTypeNames.Count > 1)
        {
            var names = eventTypeNames.ToArray();
            queryable = queryable.Where(e => e.EventTypeName.IsOneOf(names));
        }

        if (query.StreamId != null)
        {
            if (_events.StreamIdentity == StreamIdentity.AsGuid && Guid.TryParse(query.StreamId, out var streamGuid))
            {
                queryable = queryable.Where(e => e.StreamId == streamGuid);
            }
            else
            {
                queryable = queryable.Where(e => e.StreamKey == query.StreamId);
            }
        }

        // The Enable* capture guards live in SupportedEventQueryFilters(): a supplied metadata
        // filter against a store that doesn't capture the column was already refused above, so
        // reaching here means the column exists and the filter is applied unconditionally.
        if (query.CorrelationId != null)
        {
            queryable = queryable.Where(e => e.CorrelationId == query.CorrelationId);
        }

        if (query.CausationId != null)
        {
            queryable = queryable.Where(e => e.CausationId == query.CausationId);
        }

        if (query.UserName != null)
        {
            queryable = queryable.Where(e => e.UserName == query.UserName);
        }

        // jasperfx#737: inclusive at both ends; a half-open window (one bound null) is valid, and
        // an inverted window is a well-formed range containing nothing — the SQL comparisons
        // produce exactly that (empty page, TotalCount 0), never an error.
        if (query.TimestampFrom.HasValue)
        {
            var timestampFrom = query.TimestampFrom.Value;
            queryable = queryable.Where(e => e.Timestamp >= timestampFrom);
        }

        if (query.TimestampTo.HasValue)
        {
            var timestampTo = query.TimestampTo.Value;
            queryable = queryable.Where(e => e.Timestamp <= timestampTo);
        }

        if (query.SequenceFloor.HasValue)
        {
            var sequenceFloor = query.SequenceFloor.Value;
            queryable = queryable.Where(e => e.Sequence >= sequenceFloor);
        }

        if (query.SequenceCeiling.HasValue)
        {
            var sequenceCeiling = query.SequenceCeiling.Value;
            queryable = queryable.Where(e => e.Sequence <= sequenceCeiling);
        }

        if (query.TagConditions != null)
        {
            queryable = ApplyTagConditions(queryable, query.TagConditions);
        }

        if (query.TagValues.Count > 0)
        {
            queryable = ApplyTagValues(queryable, query.TagValues);
        }

        var pageNumber = query.PageNumber <= 0 ? 1 : query.PageNumber;
        var pageSize = query.PageSize <= 0 ? 25 : query.PageSize;
        var offset = (pageNumber - 1) * pageSize;

        var total = await queryable.CountAsync(token).ConfigureAwait(false);
        var events = await queryable
            .OrderBy(e => e.Sequence)
            .Skip(offset)
            .Take(pageSize)
            .ToListAsync(token).ConfigureAwait(false);

        // #1166 (jasperfx#1318): every tag each event carries, not only the one that selected it, and only
        // when asked, so a read that does not ask pays nothing.
        if (query.IncludeTags)
        {
            await Daemon.EventTagHydrator.HydrateForReadAsync(_session, _events, events, token).ConfigureAwait(false);
        }

        return new PagedEvents
        {
            Events = events,
            TotalCount = total,
            PageNumber = pageNumber,
            PageSize = pageSize
        };
    }

    /// <summary>
    ///     The jasperfx#737 declaration: every <see cref="EventQuery" /> filter Polecat honors.
    ///     Structural filters (types, stream, tenant, both windows, tag conditions) are always
    ///     supported; the metadata filters are supported exactly when the store captures the
    ///     column, because a disabled column is never populated and filtering on it would return
    ///     truthful-looking garbage (everything or nothing depending on NULL semantics).
    /// </summary>
    private EventQueryFilters SupportedEventQueryFilters()
    {
        var supported = EventQueryFilters.EventTypeName
                        | EventQueryFilters.EventTypeNames
                        | EventQueryFilters.StreamId
                        | EventQueryFilters.TenantId
                        | EventQueryFilters.TimestampWindow
                        | EventQueryFilters.SequenceWindow
                        | EventQueryFilters.TagConditions
                        | EventQueryFilters.TagValues;

        var options = _events.EventOptions;
        if (options.EnableCorrelationId) supported |= EventQueryFilters.CorrelationId;
        if (options.EnableCausationId) supported |= EventQueryFilters.CausationId;
        if (options.EnableUserName) supported |= EventQueryFilters.UserName;

        return supported;
    }

    private static readonly MethodInfo _hasTagMethod =
        typeof(LinqExtensions).GetMethod(nameof(LinqExtensions.HasTag))!;

    /// <summary>
    ///     jasperfx#737: fold the wire-form <see cref="EventTagQuerySpec" /> into the event LINQ
    ///     query as an OR of <see cref="LinqExtensions.HasTag{TTag}" /> marker calls — each
    ///     compiling to the same correlated <c>seq_id IN (SELECT seq_id FROM pc_event_tag_*)</c>
    ///     subquery Polecat's DCB tag path emits (see <see cref="HasTagParser" />), so an event
    ///     matching several conditions still reads back once and the whole selection AND-combines
    ///     with every other filter on the query. A type-scoped condition
    ///     (<c>EventTagQueryConditionSpec.EventType</c>) ANDs an <c>e.type</c> match into its own
    ///     OR branch, distinct from the query-level event type filter.
    /// </summary>
    private IQueryable<IEvent> ApplyTagConditions(IQueryable<IEvent> queryable, EventTagQuerySpec spec)
    {
        // Resolve the wire descriptors back to CLR types against the registered tag/event graph;
        // an unknown type raises UnknownTagQueryTypeException naming the descriptor.
        var knownTypes = _events.TagTypes.Select(x => x.TagType)
            .Concat(_events.AllKnownEventTypes().Select(x => x.EventType));
        var tagQuery = spec.Resolve(EventTagQuerySpec.ResolverFor(knownTypes));

        if (tagQuery.Conditions.Count == 0)
        {
            return queryable;
        }

        var e = Expression.Parameter(typeof(IEvent), "e");

        Expression? body = null;
        foreach (var condition in tagQuery.Conditions)
        {
            Expression branch = Expression.Call(
                _hasTagMethod.MakeGenericMethod(condition.TagType),
                e,
                Expression.Constant(condition.TagValue, condition.TagType));

            if (condition.EventType != null)
            {
                var eventTypeName = _events.EventMappingFor(condition.EventType).EventTypeName;
                branch = Expression.AndAlso(
                    branch,
                    Expression.Equal(
                        Expression.Property(e, typeof(IEvent).GetProperty(nameof(IEvent.EventTypeName))!),
                        Expression.Constant(eventTypeName)));
            }

            body = body == null ? branch : Expression.OrElse(body, branch);
        }

        return queryable.Where(Expression.Lambda<Func<IEvent, bool>>(body!, e));
    }

    private static readonly MethodInfo _hasTagValueMethod =
        typeof(LinqExtensions).GetMethod(nameof(LinqExtensions.HasTagValue))!;

    /// <summary>
    ///     #575 / jasperfx#801: the lossy name/value tag filter, ANDed with itself and with every other
    ///     filter on the query — the opposite combinator from <see cref="ApplyTagConditions" />, whose
    ///     conditions OR. An event matches when it carries <em>every</em> named tag at the given value.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Deliberately not implemented by delegating to <see cref="ApplyTagConditions" />. Beyond the
    ///         combinator, the two differ in what they compare: a condition carries a typed value, an
    ///         entry here carries the string form. Routing one through the other would have to invent a
    ///         typed value by parsing, which changes the answer for any tag type whose parse is not a
    ///         round trip.
    ///     </para>
    ///     <para>
    ///         Names resolve through the shared <c>RequireByTagName</c> so every store accepts the same
    ///         spellings — the CLR simple name or the registered table suffix, case-insensitively — and
    ///         refuses an unknown one loudly. "That tag type does not exist here" and "no event carries
    ///         that tag" must not read alike to a caller filtering events, so an unknown name is an
    ///         <see cref="ArgumentException" /> naming what is registered rather than an empty page.
    ///     </para>
    /// </remarks>
    private IQueryable<IEvent> ApplyTagValues(IQueryable<IEvent> queryable,
        IReadOnlyDictionary<string, string> tagValues)
    {
        var registered = _events.TagTypes;

        foreach (var (tagName, tagValue) in tagValues)
        {
            var registration = registered.RequireByTagName(tagName, nameof(EventQuery.TagValues));

            var e = Expression.Parameter(typeof(IEvent), "e");
            var call = Expression.Call(
                _hasTagValueMethod.MakeGenericMethod(registration.TagType),
                e,
                Expression.Constant(tagValue, typeof(string)));

            // A separate Where() per entry rather than one AndAlso chain: each becomes its own
            // correlated sub-select, which is what keeps a doubly-tagged event counted once.
            queryable = queryable.Where(Expression.Lambda<Func<IEvent, bool>>(call, e));
        }

        return queryable;
    }

    public async Task<IReadOnlyList<IEvent>> FetchStreamAsync(Guid streamId, long version = 0,
        DateTimeOffset? timestamp = null, long fromVersion = 0, CancellationToken token = default)
    {
        return await FetchStreamInternalAsync(streamId, version, timestamp, fromVersion, token).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<IEvent>> FetchStreamAsync(string streamKey, long version = 0,
        DateTimeOffset? timestamp = null, long fromVersion = 0, CancellationToken token = default)
    {
        return await FetchStreamInternalAsync(streamKey, version, timestamp, fromVersion, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Every stored event in this stream, archived or not, for the one caller that has to reach every
    ///     stored row. Archiving a stream does not erase it, so masking cannot read through
    ///     <see cref="FetchStreamAsync(Guid, long, DateTimeOffset?, long, CancellationToken)" />.
    /// </summary>
    internal Task<IReadOnlyList<IEvent>> FetchStreamIncludingArchivedAsync(Guid streamId, CancellationToken token)
    {
        return FetchStreamInternalAsync(streamId, 0, null, 0, token, includeArchived: true);
    }

    /// <inheritdoc cref="FetchStreamIncludingArchivedAsync(Guid, CancellationToken)" />
    internal Task<IReadOnlyList<IEvent>> FetchStreamIncludingArchivedAsync(string streamKey, CancellationToken token)
    {
        return FetchStreamInternalAsync(streamKey, 0, null, 0, token, includeArchived: true);
    }

    private async Task<IReadOnlyList<IEvent>> FetchStreamInternalAsync(object streamId, long version,
        DateTimeOffset? timestamp, long fromVersion, CancellationToken token, bool includeArchived = false)
    {
        await _session.EnsureEventStoreSchemaAsync(token).ConfigureAwait(false); // #219: create event store on first use
        if (!await _session.CouldHaveStreamAsync(streamId, token).ConfigureAwait(false)) return [];

        // #57 pc_events half: column projection + per-row hydration live in
        // PcEventsRowReader, shared with the IEventStore explorer's
        // ReadStreamAsync path. This method only composes WHERE / ORDER BY.
        await using var cmd = new SqlCommand();

        // polecat#1048: a session reading across its tenant scope reads every tenant, or the listed tenants
        var scope = _tenantScope == null && _events.TenancyStyle == TenancyStyle.Conjoined
            ? _session.TenantScope
            : null;

        var tenantPredicate = scope == null
            ? " AND tenant_id = @tenant_id"
            : scope.SqlFilter(cmd, "tenant_id", _events.UnicodeKeys);

        var select = $"""
            SELECT {PcEventsRowReader.ComposeSelectColumns(_events.EventOptions)}
            FROM {_events.EventsTableName}
            WHERE stream_id = @stream_id{tenantPredicate}
            """;

        var sql = "";

        if (!includeArchived)
        {
            sql += " AND is_archived = 0";
        }

        cmd.Parameters.AddIdParameter("@stream_id", streamId, _events.UnicodeKeys);
        cmd.Parameters.AddKey("@tenant_id", TenantId, _events.UnicodeKeys);

        if (version > 0)
        {
            sql += " AND version <= @version";
            cmd.Parameters.AddWithValue("@version", version);
        }

        if (timestamp.HasValue)
        {
            sql += " AND timestamp <= @timestamp";
            cmd.Parameters.AddWithValue("@timestamp", timestamp.Value);
        }

        if (fromVersion > 0)
        {
            sql += " AND version >= @from_version";
            cmd.Parameters.AddWithValue("@from_version", fromVersion);
        }

        sql += " ORDER BY version";

        // The tenant-partitioned read narrows to one tenant's partition, so a scope reads without it
        cmd.CommandText = scope == null
            ? _events.StreamEventsSql(select, sql, "@stream_id", "@tenant_id")
            : $"{select}{sql};";

        var ctx = new EventHydrationContext(
            _events,
            _session.Serializer,
            streamId,
            defaultTenantId: TenantId);

        // Per-batch hoists: compute the optional-metadata column ordinals
        // once, declare a single-slot type→mapping cache, pick the
        // StreamIdentity specialization once. Per-row reads have zero
        // option-flag branches and ~1 EventMappingFor lookup per distinct
        // event-type-in-stream.
        var slots = MetadataSlots.Compute(_events.EventOptions);
        var cache = new EventTypeCache();

        var results = new List<IEvent>();
        await using var reader = (await _session.ExecuteReaderAsync(cmd, token).ConfigureAwait(false));

        if (_events.StreamIdentity == StreamIdentity.AsGuid)
        {
            while (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                var @event = await PcEventsRowReader
                    .ReadEventAsGuidAsync(reader, ctx, slots, ref cache, token).ConfigureAwait(false);
                if (@event != null) results.Add(@event);
            }
        }
        else
        {
            while (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                var @event = await PcEventsRowReader
                    .ReadEventAsStringAsync(reader, ctx, slots, ref cache, token).ConfigureAwait(false);
                if (@event != null) results.Add(@event);
            }
        }

        return results;
    }

    public async Task<IEvent<T>?> LoadAsync<T>(Guid id, CancellationToken token = default) where T : class
    {
        var @event = await LoadInternalAsync(id, token).ConfigureAwait(false);
        return @event as IEvent<T>;
    }

    public Task<IEvent?> LoadAsync(Guid id, CancellationToken token = default)
        => LoadInternalAsync(id, token);

    private async Task<IEvent?> LoadInternalAsync(Guid id, CancellationToken token)
    {
        await _session.EnsureEventStoreSchemaAsync(token).ConfigureAwait(false); // #219: create event store on first use
        // Mirrors FetchStreamInternalAsync but filters by the event UUID
        // rather than stream id, and reads the row's stream_id column to
        // assemble the context (since the caller doesn't know the stream
        // up-front for a load-by-event-id lookup).
        await using var cmd = new SqlCommand();
        cmd.CommandText = $"""
            SELECT {PcEventsRowReader.ComposeSelectColumns(_events.EventOptions)}
            FROM {_events.EventsTableName}
            WHERE id = @id AND tenant_id = @tenant_id AND is_archived = 0;
            """;
        cmd.Parameters.AddWithValue("@id", id); // event id — uniqueidentifier
        cmd.Parameters.AddKey("@tenant_id", TenantId, _events.UnicodeKeys);

        await using var reader = (await _session.ExecuteReaderAsync(cmd, token).ConfigureAwait(false));
        if (!await reader.ReadAsync(token).ConfigureAwait(false)) return null;

        // Pull stream_id off the row so PcEventsRowReader's stream-id
        // assignment (driven by ctx.StreamId) gets the right value. Ordinal 2
        // matches PcEventsRowReader.ComposeSelectColumns(...).
        object streamId = _events.StreamIdentity == StreamIdentity.AsGuid
            ? reader.GetGuid(2)
            : reader.GetString(2);

        var ctx = new EventHydrationContext(
            _events,
            _session.Serializer,
            streamId,
            defaultTenantId: TenantId);

        var slots = MetadataSlots.Compute(_events.EventOptions);
        var cache = new EventTypeCache();

        return _events.StreamIdentity == StreamIdentity.AsGuid
            ? PcEventsRowReader.ReadEventAsGuid(reader, ctx, slots, ref cache)
            : PcEventsRowReader.ReadEventAsString(reader, ctx, slots, ref cache);
    }

    public async Task<StreamState?> FetchStreamStateAsync(Guid streamId, CancellationToken token = default)
    {
        return await FetchStreamStateInternalAsync(streamId, token).ConfigureAwait(false);
    }

    public async Task<StreamState?> FetchStreamStateAsync(string streamKey, CancellationToken token = default)
    {
        return await FetchStreamStateInternalAsync(streamKey, token).ConfigureAwait(false);
    }

    private async Task<StreamState?> FetchStreamStateInternalAsync(object streamId, CancellationToken token)
    {
        await _session.EnsureEventStoreSchemaAsync(token).ConfigureAwait(false); // #219: create event store on first use
        if (!await _session.CouldHaveStreamAsync(streamId, token).ConfigureAwait(false)) return null;

        // #57: column projection + row read live in PcStreamsRowReader so this
        // method, GetRecentStreamsAsync, and GetStreamMetadataAsync all read
        // pc_streams with the same shape. Note the canonical column order
        // (created before timestamp) differs from the historical order this
        // method used (timestamp before created) — the typed reader normalizes.
        await using var cmd = new SqlCommand();
        cmd.CommandText = $"""
            SELECT {PcStreamsRowReader.SelectColumns}
            FROM {_events.StreamsTableName}
            WHERE id = @id AND tenant_id = @tenant_id;
            """;
        cmd.Parameters.AddIdParameter("@id", streamId, _events.UnicodeKeys);
        cmd.Parameters.AddKey("@tenant_id", TenantId, _events.UnicodeKeys);

        await using var reader = (await _session.ExecuteReaderAsync(cmd, token).ConfigureAwait(false));
        if (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            return PcStreamsRowReader.ReadStreamState(reader, _events.StreamIdentity, _events);
        }

        return null;
    }

    public async Task<T?> AggregateStreamAsync<T>(Guid streamId, long version = 0,
        DateTimeOffset? timestamp = null, T? state = null, long fromVersion = 0,
        CancellationToken token = default) where T : class
    {
        return await AggregateStreamInternalAsync(streamId, version, timestamp, state, fromVersion, token).ConfigureAwait(false);
    }

    public async Task<T?> AggregateStreamAsync<T>(string streamKey, long version = 0,
        DateTimeOffset? timestamp = null, T? state = null, long fromVersion = 0,
        CancellationToken token = default) where T : class
    {
        return await AggregateStreamInternalAsync(streamKey, version, timestamp, state, fromVersion, token).ConfigureAwait(false);
    }

    private async Task<T?> AggregateStreamInternalAsync<T>(object streamId, long version,
        DateTimeOffset? timestamp, T? state, long fromVersion,
        CancellationToken token) where T : class
    {
        IReadOnlyList<IEvent> events;
        if (streamId is Guid guid)
            events = await FetchStreamAsync(guid, version, timestamp, fromVersion, token).ConfigureAwait(false);
        else
            events = await FetchStreamAsync((string)streamId, version, timestamp, fromVersion, token).ConfigureAwait(false);

        if (events.Count == 0) return state;

        // #1143 (marten#6194): a version past the end of the stream is no version of it, as in Marten
        if (version != 0 && version > events[^1].Version) return null;

        var aggregator = _options.Projections.AggregatorFor<T>();
        var aggregate = await aggregator.BuildAsync(events, _session, state, token).ConfigureAwait(false);
        if (aggregate == null) return null;

        TrySetIdentity(aggregate, streamId);
        return aggregate;
    }

    public async Task<T?> AggregateStreamToLastKnownAsync<T>(Guid streamId, long version = 0,
        DateTimeOffset? timestamp = null, CancellationToken token = default) where T : class
    {
        return await AggregateStreamToLastKnownInternalAsync<T>(streamId, version, timestamp, token).ConfigureAwait(false);
    }

    public async Task<T?> AggregateStreamToLastKnownAsync<T>(string streamKey, long version = 0,
        DateTimeOffset? timestamp = null, CancellationToken token = default) where T : class
    {
        return await AggregateStreamToLastKnownInternalAsync<T>(streamKey, version, timestamp, token).ConfigureAwait(false);
    }

    private async Task<T?> AggregateStreamToLastKnownInternalAsync<T>(object streamId, long version,
        DateTimeOffset? timestamp, CancellationToken token) where T : class
    {
        IReadOnlyList<IEvent> events;
        if (streamId is Guid guid)
            events = await FetchStreamAsync(guid, version, timestamp, 0, token).ConfigureAwait(false);
        else
            events = await FetchStreamAsync((string)streamId, version, timestamp, 0, token).ConfigureAwait(false);

        if (events.Count == 0) return null;

        // #1143 (marten#6194): a version past the end of the stream is no version of it
        if (version != 0 && version > events[^1].Version) return null;

        var aggregate = await buildToLastKnownAsync<T>(events, token).ConfigureAwait(false);

        if (aggregate != null)
        {
            TrySetIdentity(aggregate, streamId);
        }

        return aggregate;
    }

    // #1143 (marten#6194): this used to rebuild the aggregate from the start of the stream once for every event it
    // walked back from the end, quadratic in the length of a trailing run of events that leave no aggregate. One
    // forward fold finds the longest prefix that leaves an aggregate, and that prefix is then built once, from
    // scratch, so the aggregate returned is exactly the one the walk back found.
    private async Task<T?> buildToLastKnownAsync<T>(IReadOnlyList<IEvent> events, CancellationToken token)
        where T : class
    {
        var aggregator = _options.Projections.AggregatorFor<T>();

        T? state = null;
        var lastKnown = 0;
        for (var i = 0; i < events.Count; i++)
        {
            state = await aggregator.BuildAsync([events[i]], _session, state, token).ConfigureAwait(false);
            if (state != null) lastKnown = i + 1;
        }

        if (lastKnown == 0) return null;

        return await aggregator.BuildAsync(events.Take(lastKnown).ToList(), _session, default, token)
            .ConfigureAwait(false);
    }

    public async ValueTask<T?> FetchLatest<T>(Guid id, CancellationToken cancellation = default)
        where T : class
    {
        if (UsesAggregateIdentityMap && _session.TryGetAggregateFromIdentityMap<T, Guid>(id, out var cached))
        {
            return cached;
        }

        // #463: an Inline-projected aggregate is READ from its projected document rather than
        // re-aggregated off the stream. See CanReadInlineDocument.
        if (CanReadInlineDocument<T>(typeof(Guid)))
        {
            return await DocumentReads.LoadAsync<T>(id, cancellation).ConfigureAwait(false);
        }

        var aggregate = await AggregateStreamAsync<T>(id, token: cancellation).ConfigureAwait(false);
        if (aggregate == null) await assertNotASnapshotWithoutItsStreamAsync<T>(id, cancellation).ConfigureAwait(false);
        return aggregate;
    }

    public async ValueTask<T?> FetchLatest<T>(string key, CancellationToken cancellation = default)
        where T : class
    {
        if (UsesAggregateIdentityMap && _session.TryGetAggregateFromIdentityMap<T, string>(key, out var cached))
        {
            return cached;
        }

        // #463: see CanReadInlineDocument.
        if (CanReadInlineDocument<T>(typeof(string)))
        {
            return await DocumentReads.LoadAsync<T>(key, cancellation).ConfigureAwait(false);
        }

        var aggregate = await AggregateStreamAsync<T>(key, token: cancellation).ConfigureAwait(false);
        if (aggregate == null) await assertNotASnapshotWithoutItsStreamAsync<T>(key, cancellation).ConfigureAwait(false);
        return aggregate;
    }

    /// <summary>
    ///     polecat#1049 (marten#5799): a <c>FetchLatest</c> that found nothing, for an Async aggregate whose
    ///     snapshot document outlived its stream, refuses rather than answer null. Only runs on the null path.
    /// </summary>
    private async Task assertNotASnapshotWithoutItsStreamAsync<T>(object? streamId, CancellationToken token)
        where T : class
    {
        // #1250 (StreamIdentityGuardCompliance): a null key names no stream, so there is no snapshot to have outlived it
        if (streamId is null) return;

        var snapshots = _session.AsyncSnapshotProviderFor<T>(streamId.GetType());
        if (snapshots == null) return;

        var check = (await _session.CheckMissingStreamsAsync(snapshots, [streamId], TenantId, token)
            .ConfigureAwait(false))[0];
        if (check == MissingStreamCheck.SnapshotWithoutStream)
        {
            throw new Exceptions.SnapshotWithoutStreamException(typeof(T), streamId);
        }
    }

    /// <summary>
    ///     #916: what <c>FetchLatest</c> reads when it has nothing cached, for a caller about to fold
    ///     events onto it.
    /// </summary>
    /// <remarks>
    ///     An aggregate with void <c>Apply</c> methods is folded in place, so folding onto an instance a
    ///     session holds changes that instance. <c>ProjectLatest</c> did, with the one from the aggregate
    ///     identity map or, for an Inline aggregate, the document identity map: the next call found its
    ///     own work and applied the pending events again, a failed save's retry included, and
    ///     <c>LoadAsync</c> and <c>stream.Aggregate</c> answered with events nothing had committed.
    /// </remarks>
    protected async ValueTask<T?> FetchUncachedForFolding<T>(Guid id, CancellationToken cancellation)
        where T : class
    {
        if (CanReadInlineDocument<T>(typeof(Guid)))
        {
            return await _session.LoadUntrackedAsync<T>(id, TenantId, cancellation).ConfigureAwait(false);
        }

        return await AggregateStreamAsync<T>(id, token: cancellation).ConfigureAwait(false);
    }

    /// <inheritdoc cref="FetchUncachedForFolding{T}(Guid, CancellationToken)" />
    protected async ValueTask<T?> FetchUncachedForFolding<T>(string key, CancellationToken cancellation)
        where T : class
    {
        if (CanReadInlineDocument<T>(typeof(string)))
        {
            return await _session.LoadUntrackedAsync<T>(key, TenantId, cancellation).ConfigureAwait(false);
        }

        return await AggregateStreamAsync<T>(key, token: cancellation).ConfigureAwait(false);
    }

    /// <summary>
    ///     #463: is <typeparamref name="T" /> the subject of an <c>Inline</c> projection whose
    ///     projected document can be loaded by a <paramref name="keyType" />-typed identity?
    /// </summary>
    /// <remarks>
    ///     Polecat used to live-aggregate the stream for <em>every</em> <c>FetchLatest&lt;T&gt;</c>,
    ///     whatever <c>T</c>'s lifecycle. Marten does not: its fetch planner routes an Inline
    ///     aggregate to <c>FetchInlinedPlan</c>, which simply loads the projected document. The
    ///     visible difference is on a stream that exists but holds nothing <c>T</c> owns -- Marten
    ///     finds no document and returns <c>null</c>, while Polecat aggregated the foreign events
    ///     and handed back whatever the aggregator constructed.
    ///     <para>
    ///     For an aggregate whose handlers are conventional <c>Create</c>/<c>Apply</c> methods the
    ///     old path came out <c>null</c> anyway, because nothing built an instance. The shape that
    ///     surfaced this is a single catch-all <c>Evolve(IEvent)</c>, which accepts every event type
    ///     by construction: the aggregator default-constructed an instance, the switch inside matched
    ///     nothing, and the default came back as though it were state. Since
    ///     <c>FetchLatest&lt;T&gt;(key) is null</c> is the idiomatic "does this aggregate exist?"
    ///     probe that code branching between <c>StartStream</c> and <c>Append</c> depends on, that
    ///     probe was satisfied by any stream key holding events at all -- so the answer depended on
    ///     whether some other aggregate happened to share the key space.
    ///     </para>
    ///     <para>
    ///     Reading the document is also what the persistence side already believed: the inline
    ///     projection screens streams it does not own out of the apply pass, so no row was ever
    ///     written for them. The two halves now agree.
    ///     </para>
    ///     <para>
    ///     Deliberately Inline only, mirroring <c>InlineFetchPlanner</c>. Marten routes Async
    ///     aggregates to the document only when the mapping is revisioned, and falls back to live
    ///     aggregation otherwise; Live aggregates have no document to read.
    ///     </para>
    ///     <para>
    ///     The <paramref name="keyType" /> check matters because the stream identity and the
    ///     aggregate's document id are not always the same type. A natural key resolves to a stream
    ///     <em>key</em> (string) for an aggregate whose document id is a Guid, and that key cannot
    ///     address the document at all -- so those fall back to live aggregation, exactly as before.
    ///     <c>InnerIdType</c> rather than <c>IdType</c> so a strongly-typed id still matches on the
    ///     value it wraps; the storage layer re-wraps it on the way through.
    ///     </para>
    ///     <para>
    ///     #869: a type with custom projection storage has no projected document to read here either,
    ///     for the reason given on <c>ConfiguredDocumentProviders.MaterializeConfigured</c>: an EF Core
    ///     projection's document lives in a <c>DbContext</c>, not in a <c>pc_doc_*</c> table. Loading
    ///     it anyway found nothing, so every stream read as having no aggregate, after first creating
    ///     the empty table to look in. Those fall back to live aggregation too, which is what
    ///     <c>FetchForWriting</c> already does for them, and the events answer for the caller's tenant
    ///     and database without anything here having to know how the entity is mapped. The check comes
    ///     first because asking for the provider is itself a claim that Polecat owns the document.
    ///     </para>
    /// </remarks>
    protected bool CanReadInlineDocument<T>(Type keyType) where T : class
        => !_options.CustomProjectionStorageProviders.ContainsKey(typeof(T))
           && _options.Projections.TryFindAggregate(typeof(T), out var projection)
           && projection.Lifecycle == ProjectionLifecycle.Inline
           && _session.Providers.GetProvider<T>().Mapping.InnerIdType == keyType;

    /// <summary>
    ///     Assign the stream id onto a freshly aggregated instance's <c>Id</c> member, if it has one.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #674: this used to assign only when the member's type <em>was</em> the raw stream id type,
    ///         so an aggregate keyed by a <c>[StronglyTypedId]</c> wrapper came back with <c>Id</c> at
    ///         <c>default</c> from every live-aggregation path — <c>FetchLatest</c>, <c>FetchForWriting</c>
    ///         and <c>AggregateStreamAsync</c>. The same aggregate with a bare <c>Guid Id</c> was fine,
    ///         and Marten populates the wrapped one, so it was a missing unwrap rather than a decision.
    ///     </para>
    ///     <para>
    ///         An inline <em>snapshot</em> of such an aggregate read back correctly, which is what made
    ///         this easy to miss: the value had been serialized into the stored document, so the document
    ///         path answered from storage. Only a rebuild from events — which is exactly what
    ///         <c>FetchForWriting</c> does, even against a snapshotted type — went through here.
    ///     </para>
    ///     <para>
    ///         The wrapper is built once per aggregate type and cached. A raw id whose type does not match
    ///         the wrapper's inner type is still skipped rather than coerced: a string stream key cannot
    ///         become a Guid-backed identity, and silently producing one would be worse than leaving it
    ///         unset.
    ///     </para>
    /// </remarks>
    internal static void TrySetIdentity<T>(T aggregate, object streamId) where T : class
    {
        var assign = _identityAssignerCache.GetOrAdd(typeof(T), static t => BuildIdentityAssigner(t));
        assign?.Invoke(aggregate, streamId);
    }

    /// <summary>
    ///     Null when <paramref name="aggregateType" /> has no <c>Id</c> member at all — cached as null so
    ///     the reflection happens once per type rather than once per aggregation.
    /// </summary>
    private static Action<object, object>? BuildIdentityAssigner(Type aggregateType)
    {
        var idProp = DocumentMapping.FindIdProperty(aggregateType);
        if (idProp == null) return null;

        var wrapper = DocumentMapping.TryBuildIdWrapper(idProp.PropertyType);

        if (wrapper == null)
        {
            return (aggregate, streamId) =>
            {
                if (idProp.PropertyType.IsInstanceOfType(streamId))
                {
                    idProp.SetValue(aggregate, streamId);
                }
            };
        }

        var inner = Nullable.GetUnderlyingType(idProp.PropertyType) ?? idProp.PropertyType;
        var innerType = Polecat.Storage.ValueTypes.TryResolve(inner)!.SimpleType;

        return (aggregate, streamId) =>
        {
            if (innerType.IsInstanceOfType(streamId))
            {
                idProp.SetValue(aggregate, wrapper(streamId));
            }
        };
    }
}
