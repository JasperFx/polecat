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

        await using var batch = new SqlBatch();
        var builder = new BatchBuilder(batch);
        EventOperations.WriteTagQuerySql(builder, _events, query, TenantId);
        builder.Compile();

        var results = new List<IEvent>();
        await using var reader = (await _session.ExecuteReaderAsync(batch, cancellation).ConfigureAwait(false));

        // #1279 item 4: through the reader every hydration path shares
        var rowReader = _events.RowReaderFor(_session.Serializer);
        while (await reader.ReadAsync(cancellation).ConfigureAwait(false))
        {
            results.Add(await rowReader.ReadOrThrowAsync(reader, cancellation).ConfigureAwait(false));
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
