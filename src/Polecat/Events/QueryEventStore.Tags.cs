using JasperFx.Events;
using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Polecat.Internal;
using Polecat.Internal.Sessions;
using Weasel.SqlServer;

namespace Polecat.Events;

// #1179: the read-only DCB tag queries live on the query side, so a plain IQuerySession answers them as a document
// session does (Marten's dcb_tag_queries_on_a_query_session). EventOperations inherits them, which keeps the
// tenant a ForTenant view was opened for.
internal partial class QueryEventStore
{
    public async Task<bool> EventsExistAsync(EventTagQuery query, CancellationToken cancellation = default)
    {
        await using var batch = new SqlBatch();
        var builder = new BatchBuilder(batch);
        EventOperations.WriteEventsExistSql(builder, _events, query, TenantId);
        builder.Compile();

        await using var reader = (await _session.ExecuteReaderAsync(batch, cancellation).ConfigureAwait(false));
        return await reader.ReadAsync(cancellation).ConfigureAwait(false) && reader.GetInt32(0) == 1;
    }

    public async Task<IReadOnlyList<IEvent>> QueryByTagsAsync(EventTagQuery query,
        CancellationToken cancellation = default)
    {
        var conditions = query.Conditions;
        if (conditions.Count == 0)
            throw new ArgumentException("EventTagQuery must have at least one condition.");

        var eventOptions = _events.EventOptions;

        await using var batch = new SqlBatch();
        var builder = new BatchBuilder(batch);
        EventOperations.WriteTagQuerySql(builder, _events, query, TenantId);
        builder.Compile();

        var results = new List<IEvent>();
        await using var dbReader = (await _session.ExecuteReaderAsync(batch, cancellation).ConfigureAwait(false));
        var reader = dbReader.AsSqlDataReader();

        while (await reader.ReadAsync(cancellation).ConfigureAwait(false))
        {
            var seqId = reader.GetInt64(0);
            var eventId = reader.GetGuid(1);
            var rawStreamId = reader.GetValue(2);
            var eventVersion = reader.GetInt64(3);
            var json = reader.GetString(4);
            var typeName = reader.GetString(5);
            var eventTimestamp = reader.GetDateTimeOffset(6);
            var tenantId = reader.GetString(7);
            var dotNetTypeName = reader.IsDBNull(8) ? null : reader.GetString(8);
            var isArchived = reader.GetBoolean(9);
            var isBinary = !reader.IsDBNull(10); // #388

            object data;
            IEventType mapping;

            // #561 / jasperfx#752: upcast FIRST, so the dotnet_type hint below cannot shadow a
            // registered transformation (marten#4680). See EventGraph.TryFindUpcast.
            if (_events.TryFindUpcast(typeName, isBinary, out var transformation))
            {
                data = await _events
                    .UpcastAsync(transformation, json, _session.Serializer, cancellation)
                    .ConfigureAwait(false);
                mapping = _events.EventMappingFor(transformation.EventType);
            }
            else
            {
                // #1257 / #1258 / #1259: as PcEventsRowReader.ReadEventCore
                var resolvedType = _events.ResolveStoredEventTypeOrThrow(typeName, dotNetTypeName, seqId);

                data = _events.DeserializeStoredEvent(resolvedType, json, reader, 10, _session.Serializer, seqId,
                    typeName, rawStreamId, tenantId);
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

            // The stream_id column was selected but never mapped onto the envelope, so every event
            // a DCB tag query returned carried StreamId == Guid.Empty. Hydrated the same way the
            // daemon's event loader does.
            if (_events.StreamIdentity == StreamIdentity.AsGuid && rawStreamId is Guid streamGuid)
            {
                @event.StreamId = streamGuid;
            }
            else
            {
                @event.StreamKey = rawStreamId.ToString();
            }

            // #756: through the shared reader, which also reads user_name -- this copy never did.
            Internal.PcEventsRowReader.ReadMetadata(reader, @event, Internal.MetadataSlots.Compute(eventOptions),
                _session.Serializer);

            results.Add(@event);
        }

        return results;
    }

    /// <summary>
    ///     #1166 (jasperfx#1318): the events a tag query matches, each carrying every tag it holds rather
    ///     than none, when <paramref name="includeTags" /> is true.
    /// </summary>
    public async Task<IReadOnlyList<IEvent>> QueryByTagsAsync(EventTagQuery query, bool includeTags,
        CancellationToken cancellation = default)
    {
        var events = await QueryByTagsAsync(query, cancellation).ConfigureAwait(false);
        if (includeTags)
        {
            await Daemon.EventTagHydrator.HydrateForReadAsync(_session, _events, events, cancellation)
                .ConfigureAwait(false);
        }

        return events;
    }

    public async Task<T?> AggregateByTagsAsync<T>(EventTagQuery query,
        CancellationToken cancellation = default) where T : class
    {
        var events = await QueryByTagsAsync(query, cancellation).ConfigureAwait(false);
        if (events.Count == 0) return default;

        var aggregator = _options.Projections.AggregatorFor<T>();
        return await aggregator.BuildAsync(events, _session, default, cancellation).ConfigureAwait(false);
    }
}
