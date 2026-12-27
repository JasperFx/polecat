using System.Data.Common;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Events;
using Weasel.SqlServer;

namespace Polecat.Internal.Batching;

/// <summary>
///     #1227 (marten#6310): the read-only <c>QueryByTagsAsync</c> inside a batch. The same events as the session's:
///     the tag predicate, the session's tenant under conjoined tenancy and no archived events, in sequence order,
///     through <see cref="EventOperations.WriteTagQuerySql" />, the SQL <c>FetchForWritingByTags</c> reads with.
///     Unlike that fetch it captures no tag versions, so the batch adds no boundary for SaveChangesAsync to check,
///     and it works from a query session.
/// </summary>
internal class QueryByTagsBatchItem : IBatchQueryItem
{
    private readonly EventGraph _eventGraph;
    private readonly EventTagQuery _query;
    private readonly QuerySession _session;
    private readonly string _tenantId;
    private readonly TaskCompletionSource<IReadOnlyList<IEvent>> _tcs = new();

    public QueryByTagsBatchItem(EventGraph eventGraph, EventTagQuery query, QuerySession session,
        string? tenantId = null)
    {
        AssertHasConditions(query);

        _eventGraph = eventGraph;
        _query = query;
        _session = session;
        _tenantId = tenantId ?? session.TenantId;
    }

    internal static void AssertHasConditions(EventTagQuery query)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (query.Conditions.Count == 0)
        {
            throw new ArgumentException("EventTagQuery must have at least one condition.", nameof(query));
        }
    }

    public Task<IReadOnlyList<IEvent>> Result => _tcs.Task;

    public void Fail(Exception failure) => _tcs.FailWith(failure);

    public void WriteSql(ICommandBuilder builder)
        => EventOperations.WriteTagQuerySql(builder, _eventGraph, _query, _tenantId);

    public async Task ReadResultSetAsync(DbDataReader reader, CancellationToken token)
    {
        _tcs.SetResult(await ReadEventsAsync(reader, _session, _eventGraph, token).ConfigureAwait(false));
    }

    internal static async Task<IReadOnlyList<IEvent>> ReadEventsAsync(DbDataReader reader, QuerySession session,
        EventGraph eventGraph, CancellationToken token)
    {
        var events = new List<IEvent>();
        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            var @event = EventOperations.ReadEventFromReader(reader, session.Serializer, eventGraph);
            if (@event != null) events.Add(@event);
        }

        return events;
    }
}

/// <summary>
///     #1227 (marten#6310): the read-only <c>AggregateByTagsAsync&lt;T&gt;</c> inside a batch: the events of
///     <see cref="QueryByTagsBatchItem" /> folded by the aggregator for <typeparamref name="T" />, or null when no
///     event matches, as the session's.
/// </summary>
internal class AggregateByTagsBatchItem<T> : IBatchQueryItem where T : class
{
    private readonly EventGraph _eventGraph;
    private readonly EventTagQuery _query;
    private readonly QuerySession _session;
    private readonly string _tenantId;
    private readonly TaskCompletionSource<T?> _tcs = new();

    public AggregateByTagsBatchItem(EventGraph eventGraph, EventTagQuery query, QuerySession session,
        string? tenantId = null)
    {
        QueryByTagsBatchItem.AssertHasConditions(query);

        _eventGraph = eventGraph;
        _query = query;
        _session = session;
        _tenantId = tenantId ?? session.TenantId;
    }

    public Task<T?> Result => _tcs.Task;

    public void Fail(Exception failure) => _tcs.FailWith(failure);

    public void WriteSql(ICommandBuilder builder)
        => EventOperations.WriteTagQuerySql(builder, _eventGraph, _query, _tenantId);

    public async Task ReadResultSetAsync(DbDataReader reader, CancellationToken token)
    {
        var events = await QueryByTagsBatchItem.ReadEventsAsync(reader, _session, _eventGraph, token)
            .ConfigureAwait(false);

        if (events.Count == 0)
        {
            _tcs.SetResult(default);
            return;
        }

        var aggregator = _session.Options.Projections.AggregatorFor<T>()
                         ?? throw new InvalidOperationException(
                             $"Cannot find an aggregator for type '{typeof(T).Name}'. " +
                             "Ensure the type has Apply methods or a registered projection.");

        _tcs.SetResult(await aggregator.BuildAsync(events, _session, default, token).ConfigureAwait(false));
    }
}
