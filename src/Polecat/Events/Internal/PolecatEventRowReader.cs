using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Upcasting;
using Polecat.Events.Upcasting;
using Weasel.Storage;

namespace Polecat.Events.Internal;

/// <summary>
///     The one place a <c>pc_events</c> row becomes an <see cref="IEvent" />, on Weasel.Storage's
///     <see cref="EventRowReaderBase" /> (#1279 item 4). Every hydration path reads through it: the stream fetches
///     (and through them live aggregation, <c>FetchForWriting</c>/<c>FetchLatest</c>, compaction and masking), the
///     event LINQ queries, both DCB tag reads and the async daemon's loader. The row has to be in
///     <see cref="PcEventsRowReader.ComposeSelectColumns" />'s order.
/// </summary>
/// <remarks>
///     <para>
///         These were five hand-copied loops, and each fix to one had to be made to the other four (#756, #1257,
///         #1258, #1259 and #1227 all were). The base owns the order of the work: the upcast first (marten#4680), then
///         the type, the body, the envelope and the metadata. Polecat supplies what is its own:
///     </para>
///     <list type="bullet">
///         <item>the stored alias before <c>dotnet_type</c> (#1259), through <see cref="ResolveEventMapping" />;</item>
///         <item>a binary body read off the reader into a pooled buffer (#981), through
///             <see cref="EventRow.BinaryDataOnReader" />;</item>
///         <item>an unreadable body as <see cref="EventDeserializationFailureException" /> carrying the stream and
///             tenant (#1258, marten#6003), through <see cref="DeserializationFailure" />;</item>
///         <item>the opt-in metadata columns (#756), through <see cref="PcEventsRowReader.ReadMetadata" />.</item>
///     </list>
///     <para>
///         <see cref="EventRowReaderBase.Read" /> and <see cref="EventRowReaderBase.ReadAsync" /> answer null for a row
///         whose type nothing resolves, which the daemon's loader turns into a skip or a pause. A session's reads cannot
///         leave an event out, so they go through <see cref="ReadOrThrow" /> and <see cref="ReadOrThrowAsync" /> (#1257).
///     </para>
///     <para>
///         Stateless past its construction, so <see cref="EventGraph.RowReaderFor" /> shares one per serializer.
///     </para>
/// </remarks>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: hydrates IEvent instances via ISerializer.FromJson on the event data column and EventGraph.Wrap. Event types are preserved by EventGraph registration on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.FromJson and Event<T>.MakeGenericType for envelope construction are annotated RDC. AOT consumers supply a source-generator-backed ISerializer impl and register concrete event types.")]
internal sealed class PolecatEventRowReader : EventRowReaderBase
{
    // PcEventsRowReader.CoreSelectColumns
    private const int TypeOrdinal = 5;
    private const int DotNetTypeOrdinal = 8;
    private const int BdataOrdinal = 10;

    private readonly EventGraph _events;
    private readonly MetadataSlots _slots;
    private readonly bool _guidStreams;

    public PolecatEventRowReader(EventGraph events, ISerializer serializer) : base(events)
    {
        _events = events;
        Serializer = serializer;
        _slots = MetadataSlots.Compute(events.EventOptions);
        _guidStreams = events.StreamIdentity == StreamIdentity.AsGuid;
    }

    public ISerializer Serializer { get; }

    /// <summary>
    ///     #1257: <see cref="EventRowReaderBase.Read" /> for a read that cannot leave an event out, so a row whose type
    ///     nothing resolves throws <see cref="UnknownEventTypeException" /> rather than reading as null.
    /// </summary>
    public IEvent ReadOrThrow(DbDataReader reader)
        => Read(reader) ?? throw UnknownEventTypeFor(reader);

    /// <summary>
    ///     <see cref="ReadOrThrow" /> for a read a consumer awaits, so an async-only upcaster is reachable (#561).
    /// </summary>
    /// <remarks>
    ///     Not an <c>async</c> method: a row with no upcast completes synchronously in the base (weasel#975), and an
    ///     <c>async</c> wrapper here would put back the state machine per row that took away.
    /// </remarks>
    public ValueTask<IEvent> ReadOrThrowAsync(DbDataReader reader, CancellationToken token)
    {
        var pending = ReadAsync(reader, token);
        if (pending.IsCompletedSuccessfully)
        {
#pragma warning disable VSTHRD103 // completed successfully, so Result does not block
            return new ValueTask<IEvent>(pending.Result ?? throw UnknownEventTypeFor(reader));
#pragma warning restore VSTHRD103
        }

        return awaitOrThrow(reader, pending);
    }

    private static async ValueTask<IEvent> awaitOrThrow(DbDataReader reader, ValueTask<IEvent?> pending)
        => await pending.ConfigureAwait(false) ?? throw UnknownEventTypeFor(reader);

    /// <summary>
    ///     The exception for a row whose type nothing resolves, named by its <c>dotnet_type</c>, or by its event type
    ///     name when another writer left that NULL or empty (marten#6457).
    /// </summary>
    internal static UnknownEventTypeException UnknownEventTypeFor(DbDataReader reader)
    {
        var dotNetTypeName = reader.IsDBNull(DotNetTypeOrdinal) ? null : reader.GetString(DotNetTypeOrdinal);
        return new UnknownEventTypeException(
            string.IsNullOrEmpty(dotNetTypeName) ? reader.GetString(TypeOrdinal) : dotNetTypeName, reader.GetInt64(0));
    }

    protected override EventRow ReadRow(DbDataReader reader) => new()
    {
        Sequence = reader.GetInt64(0),
        Id = reader.GetGuid(1),
        StreamId = _guidStreams ? reader.GetGuid(2) : Guid.Empty,
        StreamKey = _guidStreams ? null : reader.GetString(2),
        Version = reader.GetInt64(3),
        Json = reader.GetString(4),
        EventTypeName = reader.GetString(TypeOrdinal),
        Timestamp = reader.GetFieldValue<DateTimeOffset>(6),
        TenantId = reader.GetString(7),
        DotNetTypeName = reader.IsDBNull(DotNetTypeOrdinal) ? null : reader.GetString(DotNetTypeOrdinal),
        IsArchived = reader.GetBoolean(9),

        // #981: the bytes stay on the reader, for DeserializeData(Type, EventRow, DbDataReader) to read into a pooled
        // buffer. A non-null bdata is the per-row discriminator (#388).
        BinaryDataOnReader = !reader.IsDBNull(BdataOrdinal)
    };

    // #1259: the stored alias first, then dotnet_type.
    protected override IEventType? ResolveEventMapping(in EventRow row)
        => _events.ResolveStoredEventMapping(row.EventTypeName, row.DotNetTypeName);

    protected override IUpcastPayload CreateUpcastPayload(EventRow row)
        => new PolecatUpcastPayload(row.Json!, Serializer);

    protected override object DeserializeData(Type eventType, EventRow row)
        => Serializer.FromJson(eventType, row.Json!);

    protected override object DeserializeData(Type eventType, EventRow row, DbDataReader reader)
        => _events.DeserializeEventData(eventType, row.Json!, reader, BdataOrdinal, Serializer);

    protected override void ReadMetadata(DbDataReader reader, IEvent @event)
        => PcEventsRowReader.ReadMetadata(reader, @event, _slots, Serializer);

    // #1258 / marten#6003: the row's stream and tenant ride the failure, so a single-stream projection can park the
    // stream it belongs to. The event type name is the stored alias, which is what ShardFailure reports everywhere.
    protected override Exception DeserializationFailure(EventRow row, Exception inner)
        => new EventDeserializationFailureException(row.Sequence, row.EventTypeName, inner)
        {
            StreamId = _guidStreams ? row.StreamId : null,
            StreamKey = row.StreamKey,
            TenantId = row.TenantId
        };
}
