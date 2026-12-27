using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using JasperFx.Descriptors;
using JasperFx.Events;
using Polecat.Metadata;

namespace Polecat.Events.Internal;

/// <summary>
///     Canonical SQL fragment for the <c>pc_events</c> table, and the readers that share it: the opt-in metadata
///     columns (<see cref="ReadMetadata" />) and the <see cref="IEventStore" /> explorer's raw
///     <see cref="EventRecord" /> (<see cref="ReadEventRecord" />). Closes the pc_events half of
///     <see href="https://github.com/JasperFx/polecat/issues/57">polecat#57</see>.
/// </summary>
/// <remarks>
///     <para>
///     <b>Canonical column order is locked here.</b> Every read of <c>pc_events</c> selects through
///     <see cref="ComposeSelectColumns" /> or <see cref="ComposeSelectColumnsWithAlias" />, and reads by the ordinals
///     they lay down. Adding or renaming a <c>pc_events</c> column means updating this file and
///     <see cref="PolecatEventRowReader" />, which turns a row into an <see cref="IEvent" /> for every hydration
///     path (#1279 item 4).
///     </para>
///     <para>
///     <b>Optional metadata columns</b> (<c>correlation_id</c>, <c>causation_id</c>,
///     <c>headers</c>, <c>user_name</c>) are projected when their <see cref="EventStoreOptions"/>
///     flag is on, at the ordinals <see cref="MetadataSlots"/> computes from the same options.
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
    ///     <see cref="PolecatEventRowReader"/>
    ///     this returns a self-contained record (no <see cref="ISerializer"/>
    ///     deserialization; <c>data</c> and <c>headers</c> are surfaced as
    ///     cloned <see cref="JsonElement"/>s).
    /// </summary>
    /// <remarks>
    ///     Same per-batch <see cref="MetadataSlots"/> hoisting as the
    ///     <see cref="IEvent"/> path. The explorer resolves no event type, so it
    ///     never calls <c>EventMappingFor</c>.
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
