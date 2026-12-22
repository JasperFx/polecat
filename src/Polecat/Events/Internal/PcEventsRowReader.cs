using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using JasperFx.Descriptors;
using JasperFx.Events;
using JasperFx.Events.Upcasting;
using Polecat.Metadata;

namespace Polecat.Events.Internal;

/// <summary>
///     Canonical SQL fragment + row reader for the <c>pc_events</c> table.
///     Shared between <see cref="QueryEventStore.FetchStreamAsync(System.Guid, long, System.DateTimeOffset?, long, System.Threading.CancellationToken)"/>
///     (full <see cref="IEvent"/> hydration) and the
///     <see cref="IEventStore"/> explorer's <c>ReadStreamAsync</c> (raw
///     <see cref="EventRecord"/> for diagnostics). Closes the pc_events
///     half of <see href="https://github.com/JasperFx/polecat/issues/57">polecat#57</see>
///     (mirrors the Marten 9 <c>ISelector&lt;IEvent&gt;</c> consolidation).
/// </summary>
/// <remarks>
///     <para>
///     <b>Canonical column order is locked here.</b> The pre-consolidation
///     <see cref="QueryEventStore"/> order (the workhorse path) is preserved
///     as the canonical order; the explorer's <c>ReadStreamAsync</c> renumbered
///     to match. Adding or renaming a <c>pc_events</c> column means updating
///     this file and exactly this file.
///     </para>
///     <para>
///     <b>Optional metadata columns</b> (<c>correlation_id</c>, <c>causation_id</c>,
///     <c>headers</c>) are projected when their <see cref="EventStoreOptions"/>
///     flag is on. Readers that don't surface a particular metadata field
///     skip it on read — the column is still on the wire but the cost is
///     negligible against the readability of one canonical projection. See
///     polecat#57 Q2 design note.
///     </para>
///     <para>
///     <b>Per-row hot-path discipline.</b> The read methods are entered
///     once per row in <see cref="QueryEventStore.FetchStreamAsync(System.Guid, long, System.DateTimeOffset?, long, System.Threading.CancellationToken)"/>;
///     two flavors of state that are stable across a single read batch are
///     hoisted into structs the caller builds once and passes in:
///     <see cref="MetadataSlots"/> (pre-computed column ordinals for the
///     optional metadata triple) and <see cref="EventTypeCache"/> (last-seen
///     event-type → mapping, so streams with repeated event types don't
///     re-dictionary-lookup per row). The per-row <c>if</c>-on-options
///     ladder and per-row <c>EventMappingFor</c> dictionary lookup both go
///     away in the common case.
///     </para>
///     <para>
///     <b>StreamIdentity specialization.</b> <c>StreamIdentity</c> is fixed
///     at store-construction time but the pre-#57-Q2 code branched on it
///     per row. <see cref="ReadEventAsGuid"/> / <see cref="ReadEventAsString"/>
///     are specializations the caller picks once at the top of its read
///     loop — see <see cref="QueryEventStore"/>. Both delegate to
///     <see cref="ReadEventCore"/> for the shared 95% of the work.
///     </para>
/// </remarks>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: hydrates IEvent instances via ISerializer.FromJson on the event data column and EventGraph.Wrap. Event types are preserved by EventGraph registration on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.FromJson and Event<T>.MakeGenericType for envelope construction are annotated RDC. AOT consumers supply a source-generator-backed ISerializer impl and register concrete event types.")]
internal static class PcEventsRowReader
{
    /// <summary>
    ///     Mandatory columns, always projected. Ordinals 0–10.
    /// </summary>
    /// <remarks>
    ///     #388 pins <c>bdata</c> at ordinal 10, after the previously-locked 0–9 block and before the
    ///     optional metadata columns, so the per-row JSON-vs-binary dispatch reads a stable ordinal
    ///     without disturbing any of the existing ones. The optional metadata slots shift from 10 to 11
    ///     — see <see cref="MetadataSlots.Compute" />.
    /// </remarks>
    internal const string CoreSelectColumns =
        "seq_id, id, stream_id, version, data, type, timestamp, tenant_id, dotnet_type, is_archived, bdata";

    /// <summary>
    ///     Compose <see cref="CoreSelectColumns"/> plus any optional metadata
    ///     columns the active <see cref="EventStoreOptions"/> enables. Both readers
    ///     consume this so the SELECT shape stays in lockstep regardless of
    ///     which output type the caller is producing.
    /// </summary>
    internal static string ComposeSelectColumns(EventStoreOptions options)
    {
        var sb = new StringBuilder(CoreSelectColumns);
        if (options.EnableCorrelationId) sb.Append(", correlation_id");
        if (options.EnableCausationId) sb.Append(", causation_id");
        if (options.EnableHeaders) sb.Append(", headers");
        if (options.EnableUserName) sb.Append(", user_name");
        return sb.ToString();
    }

    /// <summary>
    ///     <see cref="ComposeSelectColumns"/> with every column qualified by the supplied table
    ///     <paramref name="alias"/>. Needed by any read that JOINs pc_events against another table
    ///     (e.g. the DCB tag query joining pc_event_tag_*, which shares the <c>seq_id</c> /
    ///     <c>tenant_id</c> column names), where a bare column list would be ambiguous. The column
    ///     ORDER is identical to <see cref="ComposeSelectColumns"/> so <see cref="ReadEventRecord"/>
    ///     and the IEvent readers keep reading by the same ordinals.
    /// </summary>
    internal static string ComposeSelectColumnsWithAlias(EventStoreOptions options, string alias)
    {
        var sb = new StringBuilder(
            $"{alias}.seq_id, {alias}.id, {alias}.stream_id, {alias}.version, {alias}.data, {alias}.type, {alias}.timestamp, {alias}.tenant_id, {alias}.dotnet_type, {alias}.is_archived, {alias}.bdata");
        if (options.EnableCorrelationId) sb.Append($", {alias}.correlation_id");
        if (options.EnableCausationId) sb.Append($", {alias}.causation_id");
        if (options.EnableHeaders) sb.Append($", {alias}.headers");
        if (options.EnableUserName) sb.Append($", {alias}.user_name");
        return sb.ToString();
    }

    /// <summary>
    ///     Read the row the reader is positioned on into a fully-hydrated
    ///     <see cref="IEvent"/>, assuming the active store uses
    ///     <see cref="StreamIdentity.AsGuid"/>. Caller selects between this
    ///     and <see cref="ReadEventAsString"/> once at the top of its read
    ///     loop, eliminating the per-row branch on <c>StreamIdentity</c>.
    ///     An event whose type resolves to nothing throws <see cref="UnknownEventTypeException"/> (#1257);
    ///     it used to return <see langword="null"/> for the caller to skip.
    /// </summary>
    internal static IEvent? ReadEventAsGuid(
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots,
        ref EventTypeCache cache)
    {
        var @event = ReadEventCore(reader, ctx, slots, ref cache);
        if (@event == null) return null;
        @event.StreamId = ctx.StreamId is Guid g ? g : Guid.Empty;
        return @event;
    }

    /// <summary>
    ///     Read the row the reader is positioned on into a fully-hydrated
    ///     <see cref="IEvent"/>, assuming the active store uses
    ///     <see cref="StreamIdentity.AsString"/>. See <see cref="ReadEventAsGuid"/>.
    /// </summary>
    internal static IEvent? ReadEventAsString(
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots,
        ref EventTypeCache cache)
    {
        var @event = ReadEventCore(reader, ctx, slots, ref cache);
        if (@event == null) return null;
        @event.StreamKey = ctx.StreamId.ToString();
        return @event;
    }

    /// <summary>
    ///     Asynchronous twin of <see cref="ReadEventAsGuid" />, for read paths a consumer awaits.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #561 / jasperfx#752. The ONLY thing this changes is which half of an upcast
    ///         transformation runs: an async-only registration is unreachable from
    ///         <see cref="UpcastTransformation.Upcast" /> and throws <c>UpcastingException</c> by
    ///         contract, so every Polecat read a consumer awaits has to come through here or that
    ///         registration shape is simply unusable. Nothing else about the row read is async —
    ///         the JSON is already a materialized string by this point.
    ///     </para>
    ///     <para>
    ///         Deliberately NOT an <c>async</c> method: it takes <paramref name="cache" /> by
    ///         reference, which an async method cannot, and the fast path must stay allocation-free.
    ///         The upcast branch — rare, and absent entirely in a store with no upcasters — hands off
    ///         to a real async method; everything else returns the synchronous result already
    ///         completed.
    ///     </para>
    /// </remarks>
    internal static ValueTask<IEvent?> ReadEventAsGuidAsync(
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots,
        ref EventTypeCache cache,
        CancellationToken token)
    {
        if (TryBeginAsyncUpcast(reader, ctx, out var transformation))
        {
            return UpcastEventAsync(reader, ctx, slots, transformation, streamKey: null, token);
        }

        return new ValueTask<IEvent?>(ReadEventAsGuid(reader, ctx, slots, ref cache));
    }

    /// <summary>
    ///     Asynchronous twin of <see cref="ReadEventAsString" />. See
    ///     <see cref="ReadEventAsGuidAsync" />.
    /// </summary>
    internal static ValueTask<IEvent?> ReadEventAsStringAsync(
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots,
        ref EventTypeCache cache,
        CancellationToken token)
    {
        if (TryBeginAsyncUpcast(reader, ctx, out var transformation))
        {
            return UpcastEventAsync(reader, ctx, slots, transformation, ctx.StreamId.ToString(), token);
        }

        return new ValueTask<IEvent?>(ReadEventAsString(reader, ctx, slots, ref cache));
    }

    /// <summary>
    ///     Peek at the row's stored event type name and the <c>bdata</c> discriminator to decide
    ///     whether this row needs the async upcast branch. Both columns are cheap, fixed-ordinal
    ///     reads and are read again by whichever path runs.
    /// </summary>
    private static bool TryBeginAsyncUpcast(DbDataReader reader, EventHydrationContext ctx,
        [NotNullWhen(true)] out UpcastTransformation? transformation)
    {
        // Short-circuits on HasAny inside TryFindUpcast, so a store with no upcasters does not even
        // read the columns in the common case.
        if (!ctx.EventGraph.Upcasters.HasAny)
        {
            transformation = null;
            return false;
        }

        var typeName = reader.GetString(5);
        var isBinary = !reader.IsDBNull(10);

        return ctx.EventGraph.TryFindUpcast(typeName, isBinary, out transformation);
    }

    /// <summary>
    ///     Hydrate one row through an upcast transformation's ASYNC delegate.
    /// </summary>
    private static async ValueTask<IEvent?> UpcastEventAsync(
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots,
        UpcastTransformation transformation,
        string? streamKey,
        CancellationToken token)
    {
        var seqId = reader.GetInt64(0);
        var eventId = reader.GetGuid(1);
        var eventVersion = reader.GetInt64(3);
        var json = reader.GetString(4);
        var typeName = reader.GetString(5);
        var eventTimestamp = reader.GetFieldValue<DateTimeOffset>(6);
        var tenantId = reader.IsDBNull(7) ? ctx.DefaultTenantId : reader.GetString(7);
        var dotNetTypeName = reader.IsDBNull(8) ? null : reader.GetString(8);
        var isArchived = reader.GetBoolean(9);

        var data = await ctx.EventGraph
            .UpcastAsync(transformation, json, ctx.Serializer, token).ConfigureAwait(false);

        var mapping = ctx.EventGraph.EventMappingFor(transformation.EventType);
        var @event = mapping.Wrap(data);

        ApplyRowMetadata(@event, reader, ctx, slots,
            eventId, seqId, eventVersion, eventTimestamp, tenantId, typeName, dotNetTypeName, isArchived);

        // The two StreamIdentity specializations differ only here, and the caller has already told
        // us which one it is by whether it passed a key.
        if (streamKey == null)
        {
            @event.StreamId = ctx.StreamId is Guid g ? g : Guid.Empty;
        }
        else
        {
            @event.StreamKey = streamKey;
        }

        return @event;
    }

    /// <summary>
    ///     Shared body of <see cref="ReadEventAsGuid"/> /
    ///     <see cref="ReadEventAsString"/>. Reads every field EXCEPT
    ///     <c>StreamId</c> / <c>StreamKey</c>; the specialized wrappers
    ///     pick the right id-assignment.
    /// </summary>
    private static IEvent? ReadEventCore(
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots,
        ref EventTypeCache cache)
    {
        var seqId = reader.GetInt64(0);
        var eventId = reader.GetGuid(1);
        // stream_id at ordinal 2 — known by the caller; not read here
        var eventVersion = reader.GetInt64(3);
        var json = reader.GetString(4);
        var typeName = reader.GetString(5);
        var eventTimestamp = reader.GetFieldValue<DateTimeOffset>(6);
        var tenantId = reader.IsDBNull(7) ? ctx.DefaultTenantId : reader.GetString(7);
        var dotNetTypeName = reader.IsDBNull(8) ? null : reader.GetString(8);
        var isArchived = reader.GetBoolean(9);
        // #388: non-null bdata is the per-row discriminator. Reading it here (rather than inside the
        // optional-metadata slot loop) keeps the dispatch on a fixed ordinal and off the JSON path's
        // hot loop — a store with no binary events pays one IsDBNull per row.
        var isBinary = !reader.IsDBNull(10);

        object data;
        IEventType mapping;

        // #561 / jasperfx#752. The upcast check comes FIRST, and that ordering is the marten#4680
        // authority rule: a registered transformation is the authoritative reading of the stored
        // event type name, so the dotnet_type hint below must never get a chance to shadow it. See
        // EventGraph.TryFindUpcast.
        if (ctx.EventGraph.TryFindUpcast(typeName, isBinary, out var transformation))
        {
            data = ctx.EventGraph.Upcast(transformation, json, ctx.Serializer);
            mapping = ctx.EventGraph.EventMappingFor(transformation.EventType);
        }
        else
        {
            // #1257 / #1259: by the stored event type name first, and an event no name resolves is
            // UnknownEventTypeException rather than left out of the stream, as in Marten
            var resolvedType = ctx.EventGraph.ResolveStoredEventTypeOrThrow(typeName, dotNetTypeName, seqId);

            // Per-batch single-slot type→mapping cache. For streams with
            // repeated event types (the common shape of an aggregate stream)
            // this collapses N dictionary lookups into 1 per distinct type.
            mapping = cache.LookupOrAdd(ctx.EventGraph, resolvedType);

            // #1258: a body that cannot be read is EventDeserializationFailureException naming the event
            data = ctx.EventGraph.DeserializeStoredEvent(resolvedType, json, reader, 10, ctx.Serializer, seqId,
                typeName, ctx.StreamId, tenantId);
        }

        var @event = mapping.Wrap(data);
        ApplyRowMetadata(@event, reader, ctx, slots,
            eventId, seqId, eventVersion, eventTimestamp, tenantId, typeName, dotNetTypeName, isArchived);

        return @event;
    }

    /// <summary>
    ///     Stamp every non-payload field of a hydrated event from the row the reader is positioned
    ///     on. Shared by the ordinary read and the async upcast read so the two cannot drift.
    /// </summary>
    private static void ApplyRowMetadata(
        IEvent @event,
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots,
        Guid eventId,
        long seqId,
        long eventVersion,
        DateTimeOffset eventTimestamp,
        string tenantId,
        string typeName,
        string? dotNetTypeName,
        bool isArchived)
    {
        @event.Id = eventId;
        @event.Sequence = seqId;
        @event.Version = eventVersion;
        @event.Timestamp = eventTimestamp;
        @event.TenantId = tenantId;
        @event.EventTypeName = typeName;
        @event.DotNetTypeName = dotNetTypeName!;
        @event.IsArchived = isArchived;

        ReadMetadata(reader, @event, slots, ctx.Serializer);
    }

    /// <summary>
    ///     Map the opt-in metadata columns — <c>correlation_id</c>, <c>causation_id</c>, <c>headers</c>,
    ///     <c>user_name</c> — from the row onto <paramref name="event" />, at the ordinals
    ///     <paramref name="slots" /> computed from the same options the SELECT was composed from.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>The one place this mapping lives, and #756 is why.</b> Polecat has five event
    ///         hydration paths (see CLAUDE.md), and each used to carry its own hand-written copy of this
    ///         block — and no two agreed. The async daemon's loader read none of these columns, so every
    ///         subscription and async projection saw a null <c>CorrelationId</c> and nothing downstream of
    ///         the daemon could be traced to the request that caused it. The event LINQ path skipped
    ///         <c>headers</c>; the two DCB tag paths skipped <c>user_name</c>. Each copy was locally
    ///         reasonable and the set was wrong.
    ///     </para>
    ///     <para>
    ///         Every path now selects through <see cref="ComposeSelectColumns" /> (or
    ///         <see cref="ComposeSelectColumnsWithAlias" />) and reads through this, with
    ///         <see cref="MetadataSlots.Compute" /> — so the SELECT and the read are derived from the same
    ///         options by the same code, and a new metadata column is added in exactly two places.
    ///     </para>
    /// </remarks>
    internal static void ReadMetadata(DbDataReader reader, IEvent @event, MetadataSlots slots,
        ISerializer serializer)
    {
        // Per-batch pre-computed slots. Each branch tests a sentinel and is
        // taken/not-taken the same way for every row in this batch — branch
        // predictor pegged. The per-row metaIndex++ chain is gone.
        if (slots.CorrelationIdx >= 0)
        {
            @event.CorrelationId = reader.IsDBNull(slots.CorrelationIdx)
                ? null
                : reader.GetString(slots.CorrelationIdx);
        }
        if (slots.CausationIdx >= 0)
        {
            @event.CausationId = reader.IsDBNull(slots.CausationIdx)
                ? null
                : reader.GetString(slots.CausationIdx);
        }
        if (slots.HeadersIdx >= 0 && !reader.IsDBNull(slots.HeadersIdx))
        {
            var headersJson = reader.GetString(slots.HeadersIdx);
            @event.Headers = serializer.FromJson<Dictionary<string, object>>(headersJson);
        }
        if (slots.UserNameIdx >= 0)
        {
            @event.UserName = reader.IsDBNull(slots.UserNameIdx)
                ? null
                : reader.GetString(slots.UserNameIdx);
        }
    }

    /// <summary>
    ///     Read the row the reader is positioned on into a raw
    ///     <see cref="EventRecord"/> for the explorer surface. Unlike
    ///     <see cref="ReadEventAsGuid"/> / <see cref="ReadEventAsString"/>
    ///     this returns a self-contained record (no <see cref="ISerializer"/>
    ///     deserialization; <c>data</c> and <c>headers</c> are surfaced as
    ///     cloned <see cref="JsonElement"/>s).
    /// </summary>
    /// <remarks>
    ///     Same per-batch <see cref="MetadataSlots"/> hoisting as the
    ///     <see cref="IEvent"/> path. The explorer doesn't need the
    ///     <see cref="EventTypeCache"/> because it doesn't call
    ///     <c>EventMappingFor</c>.
    /// </remarks>
    internal static EventRecord ReadEventRecord(
        DbDataReader reader,
        EventHydrationContext ctx,
        MetadataSlots slots)
    {
        var seqId = reader.GetInt64(0);
        var eventId = reader.GetGuid(1);
        var streamIdRaw = reader.GetValue(2);
        var streamIdString = StreamIdToString(streamIdRaw);
        var eventVersion = reader.GetInt64(3);
        var rawData = reader.GetString(4);
        var typeName = reader.GetString(5);
        var eventTimestamp = reader.GetFieldValue<DateTimeOffset>(6);
        var tenantId = reader.IsDBNull(7) ? ctx.DefaultTenantId : reader.GetString(7);
        // dotnet_type (8) + is_archived (9) intentionally not surfaced — the
        // explorer's EventRecord shape doesn't include them. They're in the
        // SELECT because the canonical projection is shared; the diagnostic
        // path just ignores them.

        JsonElement? metadata = null;
        if (slots.HeadersIdx >= 0 && !reader.IsDBNull(slots.HeadersIdx))
        {
            using var headerDoc = JsonDocument.Parse(reader.GetString(slots.HeadersIdx));
            metadata = headerDoc.RootElement.Clone();
        }

        // #388: a binary event's `data` column holds only the '{}' placeholder, so the explorer's
        // JsonElement view of a binary row is that empty object. The explorer is a diagnostic surface
        // that deliberately does not deserialize (no ISerializer, no IEventBinarySerializer), so it
        // reports what is in the JSON column rather than pretending to decode the bytes.
        using var doc = JsonDocument.Parse(rawData);
        var data = doc.RootElement.Clone();

        return new EventRecord(
            eventId,
            seqId,
            eventVersion,
            streamIdString,
            typeName,
            data,
            metadata,
            eventTimestamp,
            tenantId,
            Tags: null!);
    }

    private static string StreamIdToString(object value) => value switch
    {
        Guid g => g.ToString(),
        _ => value.ToString() ?? string.Empty
    };
}

/// <summary>
///     Pre-computed column ordinals for the optional metadata triple
///     (<c>correlation_id</c>, <c>causation_id</c>, <c>headers</c>). Built
///     once at the top of a read loop from <see cref="EventStoreOptions"/>
///     and passed by value into every <see cref="PcEventsRowReader"/> call
///     in the batch. <c>-1</c> means the column is not projected; the
///     reader skips it without checking the underlying flag.
/// </summary>
internal readonly record struct MetadataSlots(int CorrelationIdx, int CausationIdx, int HeadersIdx,
    int UserNameIdx)
{
    /// <summary>
    ///     Sentinel indicating the column is not in the projected SELECT.
    /// </summary>
    public const int Disabled = -1;

    public static MetadataSlots Compute(EventStoreOptions options)
    {
        // #388: ordinal 10 is bdata; the optional metadata block starts at 11.
        var ordinal = 11;
        var correlation = options.EnableCorrelationId ? ordinal++ : Disabled;
        var causation = options.EnableCausationId ? ordinal++ : Disabled;
        var headers = options.EnableHeaders ? ordinal++ : Disabled;
        var userName = options.EnableUserName ? ordinal : Disabled;
        return new MetadataSlots(correlation, causation, headers, userName);
    }
}

/// <summary>
///     Per-batch single-slot LRU for the <c>resolved-Type → IEventType
///     mapping</c> lookup performed inside <see cref="PcEventsRowReader.ReadEventAsGuid"/>
///     / <see cref="PcEventsRowReader.ReadEventAsString"/>. Streams of
///     events typically have a small set of distinct event types repeated
///     many times — caching the last seen type and its mapping turns N
///     dictionary lookups into 1 per distinct type in the common case.
/// </summary>
/// <remarks>
///     Mutable struct, passed by <c>ref</c>. Live for the lifetime of a
///     single batch read; never crosses thread boundaries.
/// </remarks>
internal struct EventTypeCache
{
    private Type? _lastType;
    private IEventType? _lastMapping;

    public IEventType LookupOrAdd(EventGraph eventGraph, Type resolvedType)
    {
        if (!ReferenceEquals(resolvedType, _lastType))
        {
            _lastMapping = eventGraph.EventMappingFor(resolvedType);
            _lastType = resolvedType;
        }
        return _lastMapping!;
    }
}
