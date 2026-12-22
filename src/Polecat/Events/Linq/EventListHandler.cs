using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using JasperFx.Events;
using Microsoft.Data.SqlClient;
using Polecat.Serialization;
using Polecat.Internal.Sessions;

namespace Polecat.Events.Linq;

/// <summary>
///     Reads IEvent objects from a multi-column result set on pc_events.
///     Column layout: seq_id, id, stream_id, version, data, type, timestamp, tenant_id, dotnet_type,
///     is_archived, bdata (#388), then the optional metadata columns.
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: hydrates IEvent via EventGraph.Wrap (which routes through ISerializer.FromJson). Event types are preserved by EventGraph registration on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.FromJson and Event<T>.MakeGenericType for envelope construction are annotated RDC. AOT consumers register concrete event types ahead of time.")]
internal class EventListHandler
{
    private readonly ISerializer _serializer;
    private readonly EventGraph _events;

    public EventListHandler(ISerializer serializer, EventGraph events)
    {
        _serializer = serializer;
        _events = events;
    }

    public async Task<IReadOnlyList<IEvent>> HandleAsync(DbDataReader reader, CancellationToken token)
    {
        var results = new List<IEvent>();
        var sqlReader = reader.AsSqlDataReader();

        while (await sqlReader.ReadAsync(token).ConfigureAwait(false))
        {
            var seqId = sqlReader.GetInt64(0);
            var eventId = sqlReader.GetGuid(1);
            var streamId = sqlReader.IsDBNull(2) ? (object?)null : sqlReader.GetValue(2);
            var eventVersion = sqlReader.GetInt64(3);
            var json = sqlReader.GetString(4);
            var typeName = sqlReader.GetString(5);
            var eventTimestamp = sqlReader.GetDateTimeOffset(6);
            var tenantId = sqlReader.GetString(7);
            var dotNetTypeName = sqlReader.IsDBNull(8) ? null : sqlReader.GetString(8);
            var isArchived = sqlReader.GetBoolean(9);
            // #388: non-null bdata means the payload is binary, not in the JSON `data` column.
            var isBinary = !sqlReader.IsDBNull(10);

            object data;
            IEventType mapping;

            // #561 / jasperfx#752: upcast FIRST, so the dotnet_type hint below cannot shadow a
            // registered transformation (marten#4680). See EventGraph.TryFindUpcast.
            if (_events.TryFindUpcast(typeName, isBinary, out var transformation))
            {
                data = await _events.UpcastAsync(transformation, json, _serializer, token)
                    .ConfigureAwait(false);
                mapping = _events.EventMappingFor(transformation.EventType);
            }
            else
            {
                // #1257 / #1258 / #1259: as PcEventsRowReader.ReadEventCore
                var resolvedType = _events.ResolveStoredEventTypeOrThrow(typeName, dotNetTypeName, seqId);

                data = _events.DeserializeStoredEvent(resolvedType, json, sqlReader, 10, _serializer, seqId, typeName,
                    streamId, tenantId);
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

            if (_events.StreamIdentity == StreamIdentity.AsGuid && streamId is Guid g)
            {
                @event.StreamId = g;
            }
            else if (streamId != null)
            {
                @event.StreamKey = streamId.ToString();
            }

            // #756: through the shared reader, which also reads headers -- this copy never did.
            Internal.PcEventsRowReader.ReadMetadata(sqlReader, @event,
                Internal.MetadataSlots.Compute(_events.EventOptions), _serializer);

            results.Add(@event);
        }

        return results;
    }
}
