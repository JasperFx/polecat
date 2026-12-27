using System.Data.Common;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Events;
using Polecat.Events.Dcb;
using Polecat.Internal.Operations;
using Polecat.Serialization;
using Weasel.SqlServer;

namespace Polecat.Internal.Batching;

internal class FetchForWritingByTagsBatchItem<T> : IBatchQueryItem where T : class
{
    private readonly EventGraph _eventGraph;
    private readonly EventTagQuery _query;
    private readonly DocumentSessionBase _session;
    private readonly ISerializer _serializer;
    private readonly string _tenantId;
    private readonly TaskCompletionSource<IEventBoundary<T>> _tcs = new();
    private List<(string TagTable, string TagValue)>? _targets;

    private readonly IEventStoreOperations _events;

    public FetchForWritingByTagsBatchItem(EventGraph eventGraph, EventTagQuery query,
        DocumentSessionBase session, ISerializer serializer, string? tenantId = null,
        IEventStoreOperations? events = null)
    {
        _eventGraph = eventGraph;
        _query = query;
        _session = session;
        _serializer = serializer;

        // #1290: a ForTenant() view's batch reads, and appends through the boundary, as the view's tenant
        _tenantId = tenantId ?? session.TenantId;
        _events = events ?? session.Events;
    }

    public Task<IEventBoundary<T>> Result => _tcs.Task;

    public void Fail(Exception failure) => _tcs.FailWith(failure);

    // gh-515: two statements, capture first. The batch runner advances one result set between items, so
    // an item that emits two consumes the extra one itself and leaves the reader on its last set — see
    // ReadResultSetAsync. Ordering is load-bearing: see DcbTagVersionCapture.
    public void WriteSql(ICommandBuilder builder)
    {
        _targets = DcbTagVersionCapture.TargetsFor(_eventGraph, _query);

        // marten#6485: the version rows are *DEFAULT*'s when the events are not conjoined
        DcbTagVersionCapture.WriteSql(builder, _eventGraph, _targets, DcbTagVersionKeys.TenantFor(_eventGraph, _tenantId));

        builder.StartNewCommand();

        EventOperations.WriteTagQuerySql(builder, _eventGraph, _query, _tenantId);
    }

    public async Task ReadResultSetAsync(DbDataReader reader, CancellationToken token)
    {
        var capturedByKey = await DcbTagVersionCapture.ReadAsync(reader, token).ConfigureAwait(false);
        await reader.NextResultAsync(token).ConfigureAwait(false);

        var events = new List<IEvent>();
        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            var @event = EventOperations.ReadEventFromReader(reader, _serializer, _eventGraph);
            if (@event != null) events.Add(@event);
        }

        var lastSeenSequence = events.Count > 0 ? events.Max(e => e.Sequence) : 0;

        T? aggregate = default;
        if (events.Count > 0)
        {
            var aggregator = _session.Options.Projections.AggregatorFor<T>();
            if (aggregator != null)
            {
                aggregate = await aggregator.BuildAsync(events, _session, default, token).ConfigureAwait(false);
            }
        }

        _session.CaptureDcbBoundary(DcbTagVersionCapture.BuildEntries(
            _targets!, capturedByKey, DcbTagVersionKeys.TenantFor(_eventGraph, _tenantId), _query, lastSeenSequence),
            events.Count);

        _tcs.SetResult(new JasperFx.Events.Tags.EventBoundary<T>(_events, _eventGraph, _eventGraph.TagTypes, aggregate, events));
    }
}
