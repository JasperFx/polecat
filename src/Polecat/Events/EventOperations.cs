using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using JasperFx.Core;
using JasperFx.Core.Reflection;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Fetching;
using JasperFx.Events.Protected;
using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Polecat.Events.Dcb;
using Polecat.Events.Fetching;
using Polecat.Events.Operations;
using Polecat.Events.Protected;
using Polecat.Internal;
using Polecat.Internal.Batching;
using Polecat.Internal.Operations;
using Polecat.Projections;
using Polecat.Serialization;
using Weasel.SqlServer;
using Polecat.Internal.Sessions;

namespace Polecat.Events;

/// <summary>
///     Per-session event operations. Wraps raw events and queues StreamActions
///     in the session's WorkTracker for execution on SaveChangesAsync.
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: bridges into JasperFx.Events aggregator/projection infrastructure and the Polecat serializer for event payload (de)serialization. Event and aggregate types are preserved at the EventGraph / projection-registration boundary on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("Trimming", "IL2090:DynamicallyAccessedMembers",
    Justification = "Class-level: FindNaturalKeyDefinition<T> reflects PublicProperties on aggregate type T. T flows in from the natural-key-aware Append API on the caller side and is preserved by projection registration.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: routes through JasperFx.Events generic factories and serializer paths that require runtime code generation. AOT consumers register concrete event types and supply a source-generator-backed ISerializer impl.")]
internal partial class EventOperations : QueryEventStore, IEventOperations, IEventOperationsHost
{
    private readonly DocumentSessionBase _sessionBase;
    private readonly WorkTracker _workTracker;
    private readonly string _tenantId;

    // The seams PolecatStreamCompacting (jasperfx#1048) queues its work through.
    internal DocumentSessionBase Session => _sessionBase;
    internal EventGraph Graph => _events;
    internal string TenantId => _tenantId;

    public EventOperations(DocumentSessionBase session, EventGraph events, StoreOptions options, WorkTracker workTracker, string tenantId)
        : base(session, events, options, tenantId)
    {
        _sessionBase = session;
        _workTracker = workTracker;
        _tenantId = tenantId;
    }

    protected override IQuerySession DocumentReads
        => _tenantId == _sessionBase.TenantId ? _sessionBase : _sessionBase.ForTenant(_tenantId);

    // jasperfx#1047 (polecat#806): StartStream, Append, AppendOptimistic, AppendExclusive, FetchForWriting,
    // FetchForExclusiveWriting, WriteToAggregate and WriteExclusivelyToAggregate are EventOperationsBase's,
    // reached through IEventOperationsHost. What follows are the seams it calls, each stamping the tenant of
    // THIS instance, which under ForTenant is not the session's.
    private EventOperationsBase? _writes;

    EventOperationsBase IEventOperationsHost.Operations => _writes ??= new SharedWrites(this);

    private EventOperationsBase Writes => ((IEventOperationsHost)this).Operations;

    private StreamAction appendCore(Guid stream, object[] events)
    {
        var wrapped = WrapEvents(events);
        foreach (var e in wrapped) e.StreamId = stream;

        if (_workTracker.TryFindStream(stream, _events.StreamIdScope(_tenantId), out var existing))
        {
            existing!.AddEvents(wrapped);
            return existing;
        }

        var action = StreamAction.Append(stream, wrapped);
        action.TenantId = _tenantId;
        _workTracker.AddStream(action);
        return action;
    }

    private StreamAction appendCore(string stream, object[] events)
    {
        var wrapped = WrapEvents(events);
        foreach (var e in wrapped) e.StreamKey = stream;

        if (_workTracker.TryFindStream(stream, _events.StreamIdScope(_tenantId), out var existing))
        {
            existing!.AddEvents(wrapped);
            return existing;
        }

        var action = StreamAction.Append(stream, wrapped);
        action.TenantId = _tenantId;
        _workTracker.AddStream(action);
        return action;
    }

    private StreamAction startStreamCore(Type? aggregateType, Guid id, object[] events)
    {
        var wrapped = WrapEvents(events);
        foreach (var e in wrapped) e.StreamId = id;

        var action = new StreamAction(id, StreamActionType.Start);
        action.AddEvents(wrapped);
        action.TenantId = _tenantId;
        action.AggregateType = aggregateType;
        _workTracker.AddStream(action);
        return action;
    }

    private StreamAction startStreamCore(Type? aggregateType, string streamKey, object[] events)
    {
        var wrapped = WrapEvents(events);
        foreach (var e in wrapped) e.StreamKey = streamKey;

        var action = new StreamAction(streamKey, StreamActionType.Start);
        action.AddEvents(wrapped);
        action.TenantId = _tenantId;
        action.AggregateType = aggregateType;
        _workTracker.AddStream(action);
        return action;
    }

    /// <summary>
    ///     The version AppendOptimistic and AppendExclusive expect. The exclusive read opens the session's
    ///     transaction first and holds the stream row's lock until it commits.
    /// </summary>
    private async Task<long> readStreamVersionCore(object stream, bool exclusive, CancellationToken token)
    {
        if (!exclusive)
        {
            return await ReadVersionFromExistingStream(stream, false, token).ConfigureAwait(false);
        }

        try
        {
            await _sessionBase.BeginTransactionAsync(token).ConfigureAwait(false);
            return await ReadVersionFromExistingStream(stream, true, token).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not JasperFx.Events.StreamLockedException && IsExclusiveLockFailure(e))
        {
            throw new JasperFx.Events.StreamLockedException(stream, FindExclusiveLockFailure(e));
        }
    }

    private sealed class SharedWrites(EventOperations operations) : EventOperationsBase
    {
        protected override StreamIdentity StreamIdentity => operations._events.StreamIdentity;

        protected override IGuidGenerator StreamIdGenerator => operations._events.StreamIdGenerator;

        protected override StreamAction StartStreamCore(Type? aggregateType, Guid id, object[] events)
            => operations.startStreamCore(aggregateType, id, events);

        protected override StreamAction StartStreamCore(Type? aggregateType, string streamKey, object[] events)
            => operations.startStreamCore(aggregateType, streamKey, events);

        protected override StreamAction AppendCore(Guid stream, object[] events)
            => operations.appendCore(stream, events);

        protected override StreamAction AppendCore(string stream, object[] events)
            => operations.appendCore(stream, events);

        protected override Task<long> ReadStreamVersionCore<TId>(TId stream, bool exclusive, CancellationToken token)
            => operations.readStreamVersionCore(stream, exclusive, token);

        protected override Task<IEventStream<T>> FetchForWritingCore<T, TId>(TId id, long? expectedVersion,
            bool exclusive, CancellationToken cancellation)
            => operations.FetchForWritingInternal<T>(id, exclusive, expectedVersion, cancellation);

        protected override Task SaveChangesCore(CancellationToken cancellation)
            => operations._sessionBase.SaveChangesAsync(cancellation);
    }

    /// <summary>
    ///     jasperfx#930 / polecat#712: the many-stream form of <c>FetchForWriting</c>, in a fixed two
    ///     round trips rather than the shared default's two per stream.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Round trip one reads every stream's version; round trip two reads every stream's events.
    ///         Both go through <see cref="BatchedQuery" />, so this adds no SQL and — the part that
    ///         matters — <b>no sixth event hydration path</b>: <see cref="FetchStreamBatchItem" /> already
    ///         hydrates through <c>PolecatEventRowReader</c>, the reader every path shares. See the "Event
    ///         hydration" note in CLAUDE.md for why writing a bespoke multi-stream SELECT here would have
    ///         been the wrong trade.
    ///     </para>
    ///     <para>
    ///         Two round trips rather than one is deliberate: the write cache can only be used as a
    ///         baseline once the stream's version is known, and reading every stream from version 1 to
    ///         save a round trip would throw away a saving that grows with stream length. Taking the
    ///         baselines between the two reads is free — <see cref="takeWriteBaseline{T}" /> is pure
    ///         memory.
    ///     </para>
    /// </remarks>
    public async Task<IReadOnlyList<IEventStream<T>>> FetchManyForWriting<T>(IReadOnlyList<Guid> ids,
        CancellationToken cancellation = default) where T : class
        => await fetchManyForWritingAsync<T>(assertDistinctStreams(ids, nameof(ids)), cancellation).ConfigureAwait(false);

    /// <inheritdoc cref="FetchManyForWriting{T}(IReadOnlyList{Guid}, CancellationToken)" />
    public async Task<IReadOnlyList<IEventStream<T>>> FetchManyForWriting<T>(IReadOnlyList<string> keys,
        CancellationToken cancellation = default) where T : class
        => await fetchManyForWritingAsync<T>(assertDistinctStreams(keys, nameof(keys)), cancellation).ConfigureAwait(false);

    /// <summary>
    ///     Two handles on one stream in one session would race each other's expected version, so a
    ///     repeat is rejected rather than resolved. Matches the contract's own default.
    /// </summary>
    private static object[] assertDistinctStreams<TKey>(IReadOnlyList<TKey> keys, string paramName)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(keys, paramName);

        var seen = new HashSet<TKey>();
        var boxed = new object[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            var key = keys[i];
            if (key is null)
            {
                throw new ArgumentException(
                    $"{nameof(FetchManyForWriting)} was given a null stream identity at position {i}.",
                    paramName);
            }

            if (!seen.Add(key))
            {
                throw new ArgumentException(
                    $"{nameof(FetchManyForWriting)} was given the stream identity '{key}' more than once. Each stream can be fetched for writing once per call, because two handles on one stream would race each other's expected version.",
                    paramName);
            }

            boxed[i] = key;
        }

        return boxed;
    }

    private async Task<IReadOnlyList<IEventStream<T>>> fetchManyForWritingAsync<T>(object[] streamIds,
        CancellationToken cancellation) where T : class
    {
        if (streamIds.Length == 0) return [];

        await _sessionBase.ProvisionEventTenantBeforeHoldingLocksAsync(_tenantId, exclusive: false, cancellation).ConfigureAwait(false);

        // ---- round trip 1: every stream's version ----
        var states = await fetchManyStreamStatesAsync(streamIds, cancellation).ConfigureAwait(false);

        // ---- only for an Async aggregate with a stream that does not exist (polecat#1049) ----
        for (var attempt = 1;
             attempt < MaxFetchAttempts
             && await anyStreamStartedSinceAsync<T>(streamIds, states, cancellation).ConfigureAwait(false);
             attempt++)
        {
            states = await fetchManyStreamStatesAsync(streamIds, cancellation).ConfigureAwait(false);
        }

        // ---- in memory: take each stream's write-cache baseline, so the read below can start from it ----
        var baselines = new AggregateWriteBaseline<T>[streamIds.Length];
        for (var i = 0; i < streamIds.Length; i++)
        {
            if (states[i] is { Version: > 0 } state)
            {
                baselines[i] = takeWriteBaseline<T>(streamIds[i], state.Version, state.IsArchived);
            }
            else
            {
                // polecat#1035: a stream that isn't there takes its entry too, see FetchForWritingInternal
                takeWriteBaseline<T>(streamIds[i], 0, false);
            }
        }

        // ---- round trip 2: every stream's events ----
        var eventBatch = (BatchedQuery)_sessionBase.CreateBatchQuery();
        var eventReads = new Task<IReadOnlyList<IEvent>>?[streamIds.Length];
        for (var i = 0; i < streamIds.Length; i++)
        {
            if (states[i] is { Version: > 0 })
            {
                eventReads[i] = addFetchStreamItem(eventBatch, streamIds[i], baselines[i].FirstVersionToRead);
            }
        }

        await eventBatch.Execute(cancellation).ConfigureAwait(false);

        var events = new IReadOnlyList<IEvent>[streamIds.Length];
        for (var i = 0; i < streamIds.Length; i++)
        {
            events[i] = eventReads[i] is null ? [] : await eventReads[i].ConfigureAwait(false)!;
        }

        // ---- round trip 3, only for a baseline the archiver has outrun ----
        await refetchArchivedBaselinesAsync(streamIds, states, baselines, events, cancellation).ConfigureAwait(false);

        var streams = new IEventStream<T>[streamIds.Length];
        for (var i = 0; i < streamIds.Length; i++)
        {
            var streamExists = states[i] is not null;
            var version = states[i]?.Version ?? 0;

            T? aggregate = null;
            if (streamExists && version > 0)
            {
                // polecat#1049: at the version the events read actually reached
                (aggregate, version) = await foldForWritingAsync(streamIds[i], version, events[i], baselines[i], cancellation).ConfigureAwait(false);
                cacheAggregateInIdentityMap<T>(streamIds[i], aggregate);
            }

            streams[i] = trackForWriting<T>(streamIds[i], version, streamExists, aggregate, cancellation);
        }

        return streams;
    }

    /// <summary>
    ///     polecat#1049 (marten#5799): for an Async aggregate, refuse a snapshot whose stream does not exist,
    ///     and say whether any stream read as missing has been started since, so the versions are read again.
    ///     No round trip at all for any other aggregate, or when every stream exists.
    /// </summary>
    private async Task<bool> anyStreamStartedSinceAsync<T>(object[] streamIds, StreamState?[] states,
        CancellationToken cancellation) where T : class
    {
        List<object>? missing = null;
        for (var i = 0; i < streamIds.Length; i++)
        {
            if (states[i] is null) (missing ??= []).Add(streamIds[i]);
        }

        if (missing is null) return false;

        var snapshots = _sessionBase.AsyncSnapshotProviderFor<T>(missing[0].GetType());
        if (snapshots is null) return false;

        var checks = await _sessionBase.CheckMissingStreamsAsync(snapshots, missing, _tenantId, cancellation)
            .ConfigureAwait(false);

        for (var i = 0; i < checks.Length; i++)
        {
            if (checks[i] == MissingStreamCheck.SnapshotWithoutStream)
            {
                throw new Exceptions.SnapshotWithoutStreamException(typeof(T), missing[i]);
            }
        }

        return checks.Contains(MissingStreamCheck.StartedSince);
    }

    /// <summary>
    ///     Every stream's <see cref="StreamState" /> in one round trip. Null for a stream that does not
    ///     exist yet, which is the version-0 handle <c>FetchForWriting</c> hands back for one.
    /// </summary>
    private async Task<StreamState?[]> fetchManyStreamStatesAsync(object[] streamIds,
        CancellationToken cancellation)
    {
        var batch = (BatchedQuery)_sessionBase.CreateBatchQuery();
        var reads = new Task<StreamState?>[streamIds.Length];
        for (var i = 0; i < streamIds.Length; i++)
        {
            // The tenant is EventOperations' own rather than the session's, which is what a
            // tenant-scoped event store needs and is why these items are built here rather than
            // reached through IBatchedQuery.Events.
            var item = new FetchStreamStateBatchItem(_events, streamIds[i], _tenantId);
            batch.RequireEventStore();
            batch.AddItem(item);
            reads[i] = item.Result;
        }

        await batch.Execute(cancellation).ConfigureAwait(false);

        var states = new StreamState?[streamIds.Length];
        for (var i = 0; i < streamIds.Length; i++)
        {
            states[i] = await reads[i].ConfigureAwait(false);
        }

        return states;
    }

    private Task<IReadOnlyList<IEvent>> addFetchStreamItem(BatchedQuery batch, object streamId, long fromVersion)
    {
        var item = new FetchStreamBatchItem(_events, _sessionBase.Serializer, streamId, _tenantId,
            version: 0, timestamp: null, fromVersion: fromVersion);
        batch.RequireEventStore();
        batch.AddItem(item);
        return item.Result;
    }

    /// <summary>
    ///     The many-stream form of the archival fallback in <see cref="buildForWritingAsync{T}" />: a
    ///     baseline whose later events have been archived is discarded and its stream re-read from
    ///     version 1. Batched like the others, and skipped entirely — no round trip at all — in the
    ///     overwhelmingly common case where no stream needs it.
    /// </summary>
    private async Task refetchArchivedBaselinesAsync<T>(object[] streamIds, StreamState?[] states,
        AggregateWriteBaseline<T>[] baselines, IReadOnlyList<IEvent>[] events, CancellationToken cancellation)
        where T : class
    {
        List<int>? stale = null;
        for (var i = 0; i < streamIds.Length; i++)
        {
            if (states[i] is { } state && baselines[i].NeedsArchivalRefetch(events[i], state.Version))
            {
                (stale ??= []).Add(i);
            }
        }

        if (stale is null) return;

        var batch = (BatchedQuery)_sessionBase.CreateBatchQuery();
        var reads = new Task<IReadOnlyList<IEvent>>[stale.Count];
        for (var n = 0; n < stale.Count; n++)
        {
            baselines[stale[n]] = baselines[stale[n]].WithoutAggregate();
            reads[n] = addFetchStreamItem(batch, streamIds[stale[n]], 1);
        }

        await batch.Execute(cancellation).ConfigureAwait(false);

        for (var n = 0; n < stale.Count; n++)
        {
            events[stale[n]] = await reads[n].ConfigureAwait(false);
        }
    }

    public async ValueTask<T?> ProjectLatest<T>(Guid id, CancellationToken cancellation = default)
        where T : class
    {
        if (!_workTracker.TryFindStream(id, _events.StreamIdScope(_tenantId), out var stream)
            || stream!.Events.Count == 0)
        {
            return await FetchLatest<T>(id, cancellation).ConfigureAwait(false);
        }

        return await projectLatestAsync<T>(id, stream, cancellation).ConfigureAwait(false);
    }

    public async ValueTask<T?> ProjectLatestForCommit<T>(Guid id, CancellationToken cancellation = default)
        where T : class
    {
        if (_workTracker.TryFindStream(id, _events.StreamIdScope(_tenantId), out var stream))
        {
            prepareEventsAsTheCommitWill(stream!);
        }

        return await ProjectLatest<T>(id, cancellation).ConfigureAwait(false);
    }

    public async ValueTask<T?> ProjectLatestForCommit<T>(string key, CancellationToken cancellation = default)
        where T : class
    {
        if (_events.StreamIdentity != StreamIdentity.AsString)
        {
            throw new InvalidOperationException(
                $"ProjectLatestForCommit() takes the stream's id, and this store identifies streams by Guid, so '{key}' " +
                $"can only be a natural key of {typeof(T).FullNameInCode()}, which can't be resolved to the stream's " +
                "pending events before the session commits. Pass the stream's id instead, such as the Id of the stream " +
                "FetchForWriting() returned.");
        }

        if (_workTracker.TryFindStream(key, _events.StreamIdScope(_tenantId), out var stream))
        {
            prepareEventsAsTheCommitWill(stream!);
        }

        return await ProjectLatest<T>(key, cancellation).ConfigureAwait(false);
    }

    // #1145 (marten#6149): the same metadata SaveChangesAsync() gives the stream's pending events, given now. The
    // version has to be known before the commit for that: a new stream starts at 0, and an existing one is at the
    // version the session expects it to be at, which the commit checks.
    private void prepareEventsAsTheCommitWill(StreamAction stream)
    {
        if (stream.Events.Count == 0) return;

        long baseVersion;
        if (stream.ActionType == StreamActionType.Start)
        {
            baseVersion = 0;
        }
        else if (stream.ExpectedVersionOnServer is { } expected)
        {
            baseVersion = expected;
        }
        else
        {
            throw new InvalidOperationException(
                $"ProjectLatestForCommit() can't know the versions of the events pending for stream '{(object?)stream.Key ?? stream.Id}' " +
                "until the session commits. Use FetchForWriting(), StartStream(), or Append() with an expected version.");
        }

        _sessionBase.PrepareEventsAsTheCommitWill(stream, baseVersion);
    }

    public async ValueTask<T?> ProjectLatest<T>(string key, CancellationToken cancellation = default)
        where T : class
    {
        if (!_workTracker.TryFindStream(key, _events.StreamIdScope(_tenantId), out var stream)
            || stream!.Events.Count == 0)
        {
            return await FetchLatest<T>(key, cancellation).ConfigureAwait(false);
        }

        return await projectLatestAsync<T>(key, stream, cancellation).ConfigureAwait(false);
    }

    /// <summary>
    ///     marten#6507: fold the stream's pending events onto the instance the session already holds, as Marten
    ///     does, and let go of it.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         A performance optimization: the session has the committed state in hand, so reading it again would
    ///         cost a round trip or a replay. The instance is, in order, the document an identity session tracks
    ///         for an Inline aggregate, then the aggregate the write handle from <c>FetchForWriting</c> holds. Only
    ///         with neither is there a read, of storage alone (<see cref="QueryEventStore.FetchUncachedForFolding{T}(Guid, CancellationToken)" />).
    ///         An aggregate with void <c>Apply</c> methods is changed in place, so the caller's
    ///         <c>stream.Aggregate</c>, or the document it loaded, shows the pending events.
    ///     </para>
    ///     <para>
    ///         This partly reverses #916 and #1135, which folded onto a fresh instance every time. What they
    ///         protected still holds, because the instance folded onto is let go of before the fold: the write
    ///         handle, the aggregate identity map's entry, the aggregate write cache's registration for the commit
    ///         (#1135, marten#6147) and, for a tracked document, the identity map and the session's tracking. So a
    ///         second read starts from storage again and does not find its own fold, and nothing the commit
    ///         publishes or projects is folded twice. The commit's inline projection reads storage, never the
    ///         session's identity map.
    ///     </para>
    /// </remarks>
    private async ValueTask<T?> projectLatestAsync<T>(object streamId, StreamAction stream,
        CancellationToken cancellation) where T : class
    {
        T? snapshot;
        if (tryFindTrackedInlineDocument<T>(streamId, out var tracked))
        {
            snapshot = tracked;

            // marten#6513: the identity map and the session's tracking only, as Marten's EjectFoldedInstance does. A
            // Store() of the document still pending stays queued; the inline projection's write at the commit lands
            // after it, so its changes are not committed.
            _sessionBase.ForgetTrackedDocument(tracked);
            letGoOfTheWriteHandle<T>(streamId);
        }
        else if (tryFindHeldWriteHandle<T>(streamId, stream, out var held))
        {
            snapshot = held;
            letGoOfTheWriteHandle<T>(streamId);
        }
        else
        {
            snapshot = streamId is Guid id
                ? await FetchUncachedForFolding<T>(id, cancellation).ConfigureAwait(false)
                : await FetchUncachedForFolding<T>((string)streamId, cancellation).ConfigureAwait(false);
        }

        var aggregator = _sessionBase.Options.Projections.AggregatorFor<T>();
        var aggregate = await aggregator.BuildAsync(stream.Events, _sessionBase, snapshot, cancellation)
            .ConfigureAwait(false);

        // #1145: a new stream's aggregate has no stored snapshot to carry its identity, so it's set here, as
        // AggregateStreamAsync sets it
        if (aggregate != null) TrySetIdentity(aggregate, streamId);
        return aggregate;
    }

    /// <summary>
    ///     marten#6507: a Live or Async <c>FetchLatest</c> before the commit, in the session that fetched the stream
    ///     for writing and appended to it, folds the write handle's pending events onto its aggregate once and lets
    ///     go of it, as Marten does. Every read after that answers the committed state. An Inline aggregate answers
    ///     its document as loaded.
    /// </summary>
    protected override async ValueTask<(bool Found, T? Aggregate)> tryFoldTheWriteHandleAsync<T>(object streamId,
        CancellationToken cancellation) where T : class
    {
        if (_sessionBase.Options.Projections.TryFindAggregate(typeof(T), out var projection)
            && projection.Lifecycle == JasperFx.Events.Projections.ProjectionLifecycle.Inline)
        {
            return default;
        }

        if (!findPendingStream(streamId, out var stream) || !tryFindHeldWriteHandle<T>(streamId, stream, out var held))
        {
            return default;
        }

        letGoOfTheWriteHandle<T>(streamId);

        var aggregator = _sessionBase.Options.Projections.AggregatorFor<T>();
        var aggregate = await aggregator.BuildAsync(stream.Events, _sessionBase, held, cancellation)
            .ConfigureAwait(false);
        if (aggregate != null) TrySetIdentity(aggregate, streamId);
        return (true, aggregate);
    }

    private bool findPendingStream(object streamId, [NotNullWhen(true)] out StreamAction? stream)
    {
        var scope = _events.StreamIdScope(_tenantId);
        var found = streamId is Guid id
            ? _workTracker.TryFindStream(id, scope, out stream)
            : _workTracker.TryFindStream((string)streamId, scope, out stream);

        return found && stream!.Events.Count > 0;
    }

    // marten#6507: the write handle's aggregate, while the stream it appends to is still this session's pending work
    private bool tryFindHeldWriteHandle<T>(object streamId, StreamAction stream, [NotNullWhen(true)] out T? aggregate)
        where T : class
    {
        aggregate = null;
        if (!_sessionBase.TryFindHeldWriteHandle(typeof(T), _tenantId, streamId, out var held)
            || !ReferenceEquals(held.Stream, stream))
        {
            return false;
        }

        aggregate = held.Aggregate as T;
        return aggregate != null;
    }

    // marten#6507: an identity session's tracked document for an Inline aggregate, in the session's own tenant
    private bool tryFindTrackedInlineDocument<T>(object streamId, [NotNullWhen(true)] out T? document)
        where T : class
    {
        document = null;
        return UsesAggregateIdentityMap
               && CanReadInlineDocument<T>(streamId.GetType())
               && _sessionBase.TryGetTrackedDocument(streamId, out document);
    }

    /// <summary>
    ///     marten#6507: everything that holds the instance about to be folded onto lets go of it first: the write
    ///     handle, the aggregate identity map, and the aggregate write cache's registration, which would otherwise
    ///     publish the folded instance labelled with the version it was fetched at (#1135, marten#6147).
    /// </summary>
    private void letGoOfTheWriteHandle<T>(object streamId) where T : class
    {
        _sessionBase.ReleaseWriteHandle(typeof(T), _tenantId, streamId);

        if (UsesAggregateIdentityMap) _sessionBase.EvictAggregateFromIdentityMap(typeof(T), streamId);

        if (!ReferenceEquals(_events.AggregateWriteCaching.ResolveCache(typeof(T)), NulloAggregateWriteCache.Instance))
        {
            _sessionBase.AggregateWriteCache.Discard(
                new AggregateCacheKey(typeof(T), databaseIdentifier(), _tenantId, streamId));
        }
    }

    private async Task<long> ReadVersionFromExistingStream(object streamId, bool forUpdate, CancellationToken token)
    {
        if (!await _sessionBase.CouldHaveStreamAsync(streamId, token).ConfigureAwait(false))
        {
            throw new JasperFx.Events.NonExistentStreamException(streamId);
        }

        await using var cmd = new SqlCommand();
        cmd.CommandText = forUpdate
            ? _events.LockedStreamReadSql("version", "id = @id AND tenant_id = @tenant_id", _tenantId, cmd)
            : $"SELECT version FROM {_events.StreamsTableName} WHERE id = @id AND tenant_id = @tenant_id;";
        cmd.Parameters.AddIdParameter("@id", streamId, _events.UnicodeKeys);
        cmd.Parameters.AddKey("@tenant_id", _tenantId, _events.UnicodeKeys);

        long version = 0;
        try
        {
            var result = await _sessionBase.ExecuteScalarAsync(cmd, token).ConfigureAwait(false);
            if (result != null && result != DBNull.Value)
            {
                version = (long)result;
            }
        }
        catch (Exception e) when (forUpdate ? IsExclusiveLockFailure(e) : IsLockFailure(e))
        {
            throw new JasperFx.Events.StreamLockedException(streamId,
                forUpdate ? FindExclusiveLockFailure(e) : FindLockFailure(e));
        }

        if (version == 0)
        {
            throw new JasperFx.Events.NonExistentStreamException(streamId);
        }

        return version;
    }

    /// <summary>
    ///     SQL Server lock timeout (1222) or deadlock victim (1205), wherever it sits in the
    ///     exception chain.
    /// </summary>
    /// <remarks>
    ///     #652: this used to look only at <c>e.InnerException</c>, and the exclusive append path
    ///     hands it an UNWRAPPED <see cref="SqlException" /> — Polly rethrows what the command threw
    ///     and Polecat's default pipeline adds no strategy at all. So every real 1205 walked straight
    ///     past the guard and surfaced as a bare <c>SqlException</c>, which is neither what the docs
    ///     promise nor anything a Wolverine <c>OnException&lt;StreamLockedException&gt;</c> policy can
    ///     match. Walking the chain covers both shapes: the direct throw, and a wrapper added by a
    ///     caller-supplied resilience pipeline.
    ///     <para>
    ///         #832: the walk stops at <see cref="Exceptions.SessionTransactionUnusableException" />.
    ///         Its inner exception can be the deadlock that ended the session, but it says this session
    ///         is finished, not that a stream is locked and worth trying again on the same session.
    ///     </para>
    /// </remarks>
    internal static SqlException? FindLockFailure(Exception e)
    {
        for (var current = e; current != null; current = current.InnerException)
        {
            if (current is Exceptions.SessionTransactionUnusableException) return null;

            // EventGraph.StreamLockFailure: the lock on the id of a stream that doesn't exist yet (#1072)
            if (current is SqlException { Number: 1222 or 1205 or EventGraph.StreamLockFailure } sql)
            {
                return sql;
            }
        }

        return null;
    }

    internal static bool IsLockFailure(Exception e)
    {
        return FindLockFailure(e) != null;
    }

    /// <summary>
    ///     #1256: <see cref="FindLockFailure" />, plus the command timing out (SqlClient's -2), for a read that takes
    ///     the stream's lock and does nothing else. Without a <c>LOCK_TIMEOUT</c> such a read waits on another
    ///     session's lock until the command timeout ends it, and that is the stream being locked, as Marten reports a
    ///     cancelled lock wait. Never used for an unlocked read, where a timeout says nothing about a lock.
    /// </summary>
    internal static SqlException? FindExclusiveLockFailure(Exception e)
    {
        var failure = FindLockFailure(e);
        if (failure != null) return failure;

        for (var current = e; current != null; current = current.InnerException)
        {
            if (current is Exceptions.SessionTransactionUnusableException) return null;
            if (current is SqlException { Number: -2 } timeout) return timeout;
        }

        return null;
    }

    internal static bool IsExclusiveLockFailure(Exception e) => FindExclusiveLockFailure(e) != null;

    // #318: archive / un-archive / tombstone now flow through the shared Weasel.Storage.EventStorage<TId>
    // seam (EventGraph.*Operation) rather than instantiating the operation classes here.
    public void ArchiveStream(Guid streamId)
    {
        _workTracker.Add(_events.ArchiveStreamOperation(streamId, _tenantId, archived: true));
        SetNaturalKeysArchived(streamId, archived: true);
    }

    public void ArchiveStream(string streamKey)
    {
        _workTracker.Add(_events.ArchiveStreamOperation(streamKey, _tenantId, archived: true));
        SetNaturalKeysArchived(streamKey, archived: true);
    }

    public void UnArchiveStream(Guid streamId)
    {
        _workTracker.Add(_events.ArchiveStreamOperation(streamId, _tenantId, archived: false));
        SetNaturalKeysArchived(streamId, archived: false);
    }

    public void UnArchiveStream(string streamKey)
    {
        _workTracker.Add(_events.ArchiveStreamOperation(streamKey, _tenantId, archived: false));
        SetNaturalKeysArchived(streamKey, archived: false);
    }

    /// <summary>
    ///     Carry an explicit archive (or un-archive) through to every natural key lookup table, so a
    ///     key stops resolving to a stream that is no longer live.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #556. Polecat had only ONE of the two routes into an archived lookup row: an
    ///         <see cref="Archived" /> EVENT, which <c>NaturalKeyProjection</c> sees as it goes past.
    ///         The explicit <c>ArchiveStream</c> API queues no event, so its stream's key stayed live
    ///         in the lookup and <c>FetchLatest&lt;T, TKey&gt;</c> went on resolving an archived
    ///         stream. Found by
    ///         <c>NaturalKeyCompliance.an_archived_stream_no_longer_resolves_by_natural_key</c>.
    ///     </para>
    ///     <para>
    ///         Fisher does not have the equivalent gap because it resolves the lookup by JOINing the
    ///         streams table rather than copying the flag onto the lookup row, so both routes are free
    ///         there. Polecat copies the flag — cheaper to read, and this is the cost of it: every
    ///         writer of <c>is_archived</c> on a stream has to write it here too.
    ///     </para>
    /// </remarks>
    private void SetNaturalKeysArchived(object streamIdentity, bool archived)
    {
        foreach (var definition in _events.NaturalKeyDefinitions())
        {
            _workTracker.Add(new Projections.NaturalKeyArchiveOperation(
                _events.NaturalKeyTableName(definition.AggregateType), streamIdentity,
                _events.StreamIdentity == JasperFx.Events.StreamIdentity.AsGuid,
                _events.TenancyStyle == TenancyStyle.Conjoined, _tenantId, archived));
        }
    }

    public void TombstoneStream(Guid streamId)
    {
        _workTracker.Add(_events.TombstoneStreamOperation(streamId, _tenantId));
    }

    public void TombstoneStream(string streamKey)
    {
        _workTracker.Add(_events.TombstoneStreamOperation(streamKey, _tenantId));
    }

    public void OverwriteEvent(IEvent @event)
    {
        // #388: same data/bdata split as the append path — a binary event's masked payload has to go
        // back through its IEventBinarySerializer, not into the JSON column.
        var serializedBdata = _events.SerializeEventBdata(@event);
        var serializedData = serializedBdata is null
            ? _events.ToStorageJson(@event.Data)
            : EventGraph.JsonPlaceholderForBinaryEvent;
        var serializedHeaders = @event.Headers != null
            ? _events.ToStorageJson(@event.Headers)
            : null;
        _workTracker.Add(new Protected.OverwriteEventOperation(
            _events, @event, serializedData, serializedBdata, serializedHeaders, _tenantId));
    }

    public Guid CompletelyReplaceEvent<T>(long sequence, T eventBody) where T : class
    {
        // Register the runtime event type and resolve its mapping so the
        // replacement row carries the right `type` / `dotnet_type` columns —
        // the existing ReplaceEventOperation just persists what we hand it.
        _events.AddEventType(typeof(T));
        var mapping = _events.EventMappingFor(typeof(T));

        // #388: the REPLACEMENT body's type decides the row's format, not the replaced row's.
        var binary = _events.ResolveBinarySerializerFor(typeof(T));
        var serializedBdata = binary?.Serialize(typeof(T), eventBody);
        var serializedData = serializedBdata is null
            ? _events.ToStorageJson(eventBody)
            : EventGraph.JsonPlaceholderForBinaryEvent;
        var op = new Protected.ReplaceEventOperation(
            _events, sequence, serializedData, serializedBdata, mapping.EventTypeName, mapping.DotNetTypeName,
            _tenantId);

        _workTracker.Add(op);
        return op.Id;
    }

    private async Task<IEventStream<T>> FetchForWritingInternal<T>(object streamId, bool forExclusive,
        long? expectedVersion, CancellationToken cancellation) where T : class
    {
        await _sessionBase.ProvisionEventTenantBeforeHoldingLocksAsync(_tenantId, forExclusive, cancellation).ConfigureAwait(false);

        // polecat#1049: an Async aggregate's snapshot is checked for a stream that does not exist
        var snapshots = _sessionBase.AsyncSnapshotProviderFor<T>(streamId.GetType());

        if (forExclusive)
        {
            await _sessionBase.BeginTransactionAsync(cancellation).ConfigureAwait(false);
        }

        // polecat#1035: only an enrolled type reads the archived flag with the version, see buildForWritingAsync
        var cached = _events.AggregateWriteCaching.IsEnabled(typeof(T));

        for (var attempt = 1; ; attempt++)
        {
            var (version, streamExists, archived) = await readVersionForWritingAsync(streamId, forExclusive, cached, cancellation).ConfigureAwait(false);

            // polecat#1049 (marten#5799): a snapshot without its stream is refused, and a stream started since
            // the version read is read again. The exclusive read holds a range lock on a missing stream, so
            // nothing can start it underneath this fetch.
            if (!streamExists && snapshots != null)
            {
                var check = (await _sessionBase.CheckMissingStreamsAsync(snapshots, [streamId], _tenantId,
                    cancellation).ConfigureAwait(false))[0];

                if (check == MissingStreamCheck.SnapshotWithoutStream)
                {
                    throw new Exceptions.SnapshotWithoutStreamException(typeof(T), streamId);
                }

                if (check == MissingStreamCheck.StartedSince && attempt < MaxFetchAttempts) continue;
            }

            // Checked before the events are read, so a stale expectation costs no event read
            assertExpectedVersion<T>(streamId, expectedVersion, version);

            T? aggregate = null;
            if (streamExists && version > 0)
            {
                // polecat#1049: the events read is a separate statement, so an append committed after the
                // version read is in it. The fetch answers at the version it actually reached, aggregate
                // and version together, which is also the version the write cache is given.
                (aggregate, version) = await buildForWritingAsync<T>(streamId, version, archived, cancellation).ConfigureAwait(false);
                assertExpectedVersion<T>(streamId, expectedVersion, version);
                cacheAggregateInIdentityMap<T>(streamId, aggregate);
            }
            else if (cached)
            {
                // polecat#1035 (jasperfx#1050): a stream that isn't there takes its entry as well, which is
                // what removes a tombstoned stream's. Left in place, it outlived the stream and became the
                // baseline of a new stream with the same id once that one got past its version.
                takeWriteBaseline<T>(streamId, 0, false);
            }

            return trackForWriting<T>(streamId, version, streamExists, aggregate, cancellation);
        }
    }

    /// <summary>
    ///     How many times a fetch reads a stream it found missing and then found started (polecat#1049).
    ///     A stream that keeps appearing and disappearing past this is answered as a new stream, and the
    ///     append then fails on its own at <c>SaveChangesAsync</c>.
    /// </summary>
    private const int MaxFetchAttempts = 3;

    private static void assertExpectedVersion<T>(object streamId, long? expectedVersion, long version)
    {
        if (expectedVersion.HasValue && version != expectedVersion.Value)
        {
            throw new EventStreamUnexpectedMaxEventIdException(streamId, typeof(T), expectedVersion.Value, version);
        }
    }

    /// <summary>
    ///     The stream's version for a fetch for writing, locked for an exclusive one (see
    ///     <see cref="EventGraph.LockedStreamReadSql" />).
    /// </summary>
    /// <param name="readArchived">
    ///     polecat#1035: also read <c>is_archived</c>, in the same statement, for an aggregate enrolled in the
    ///     write cache. False for every other type, which reads the version alone as before.
    /// </param>
    private async Task<(long Version, bool StreamExists, bool IsArchived)> readVersionForWritingAsync(object streamId,
        bool forExclusive, bool readArchived, CancellationToken cancellation)
    {
        // #919: a key the column can't hold is a new stream, not the one it collapses onto, and an
        // exclusive fetch has no business locking that one.
        if (!await _sessionBase.CouldHaveStreamAsync(streamId, cancellation).ConfigureAwait(false))
        {
            return (0, false, false);
        }

        var columns = readArchived ? "version, is_archived" : "version";

        await using var cmd = new SqlCommand();
        cmd.CommandText = forExclusive
            ? _events.LockedStreamReadSql(columns, "id = @id AND tenant_id = @tenant_id", _tenantId, cmd)
            : $"SELECT {columns} FROM {_events.StreamsTableName} WHERE id = @id AND tenant_id = @tenant_id;";
        cmd.Parameters.AddIdParameter("@id", streamId, _events.UnicodeKeys);
        cmd.Parameters.AddKey("@tenant_id", _tenantId, _events.UnicodeKeys);

        if (readArchived)
        {
            try
            {
                await using var reader = await _sessionBase.ExecuteReaderAsync(cmd, cancellation).ConfigureAwait(false);
                if (!await reader.ReadAsync(cancellation).ConfigureAwait(false)) return (0, false, false);

                var version = await reader.GetFieldValueAsync<long>(0, cancellation).ConfigureAwait(false);
                var archived = await reader.GetFieldValueAsync<bool>(1, cancellation).ConfigureAwait(false);
                return (version, true, archived);
            }
            // #652, as below
            catch (Exception e) when (forExclusive && IsExclusiveLockFailure(e))
            {
                throw new JasperFx.Events.StreamLockedException(streamId, FindExclusiveLockFailure(e));
            }
        }

        object? result;
        try
        {
            result = await _sessionBase.ExecuteScalarAsync(cmd, cancellation).ConfigureAwait(false);
        }
        // #652: the UPDLOCK/HOLDLOCK read is the one statement here that can lose a deadlock or
        // time out waiting on a lock, and this path had no guard at all — so
        // FetchForExclusiveWriting raised a bare SqlException where AppendExclusive raised
        // StreamLockedException, for the identical cause. Only the exclusive read is
        // reinterpreted; an unlocked read cannot be a lock failure.
        catch (Exception e) when (forExclusive && IsExclusiveLockFailure(e))
        {
            throw new JasperFx.Events.StreamLockedException(streamId, FindExclusiveLockFailure(e));
        }

        return result != null && result != DBNull.Value ? ((long)result, true, false) : (0, false, false);
    }

    /// <summary>
    ///     Cache a just-built aggregate in the session-level aggregate identity map, when that
    ///     optimization is enabled.
    /// </summary>
    private void cacheAggregateInIdentityMap<T>(object streamId, T? aggregate) where T : class
    {
        if (aggregate == null || !_events.UseIdentityMapForAggregates || !UsesAggregateIdentityMap) return;

        if (streamId is Guid gid)
        {
            _sessionBase.StoreAggregateInIdentityMap<T, Guid>(gid, aggregate);
        }
        else if (streamId is string skey)
        {
            _sessionBase.StoreAggregateInIdentityMap<T, string>(skey, aggregate);
        }
    }

    /// <summary>
    ///     Register one stream's <see cref="StreamAction" /> with the unit of work at the version it was
    ///     read at, and hand back the <see cref="IEventStream{T}" /> that appends to it.
    /// </summary>
    /// <remarks>
    ///     Shared by <c>FetchForWriting</c> and <c>FetchManyForWriting</c>, and it is the whole reason
    ///     the many-stream form guards each stream separately: the expected version travels on the
    ///     per-stream action rather than on the session, so a commit asserts every stream it appended
    ///     to at the version THAT stream was read at.
    /// </remarks>
    private IEventStream<T> trackForWriting<T>(object streamId, long version, bool streamExists, T? aggregate,
        CancellationToken cancellation) where T : class
    {
        StreamAction action;

        // #1115 (marten#6094): a new stream this session already started, by an earlier fetch of it or by
        // StartStream, gets the same Start action. A second one started the stream twice: Events.Append(id, ...)
        // found the first, this fetch's handle wrote to the second, and SaveChangesAsync failed.
        if (!streamExists && tryFindStartedStream(streamId, out var started))
        {
            action = started;
        }
        else
        {
            var actionType = streamExists ? StreamActionType.Append : StreamActionType.Start;

            action = streamId is Guid guidId
                ? new StreamAction(guidId, actionType)
                : new StreamAction((string)streamId, actionType);

            action.TenantId = _tenantId;
            _workTracker.AddStream(action);
        }

        action.ExpectedVersionOnServer = streamExists ? version : 0;
        action.AggregateType = typeof(T);

        // marten#6507: kept for the session's next read, whatever UseIdentityMapForAggregates says
        _sessionBase.HoldWriteHandle(typeof(T), _tenantId, streamId, aggregate, action);

        return streamId is Guid gId
            ? new EventStream<T>(_sessionBase, _events, gId, aggregate, cancellation, action)
            : new EventStream<T>(_sessionBase, _events, (string)streamId, aggregate, cancellation, action);
    }

    // #1115: the Start action this session holds for the stream in this instance's tenant, if any
    private bool tryFindStartedStream(object streamId, [NotNullWhen(true)] out StreamAction? started)
    {
        var scope = _events.StreamIdScope(_tenantId);
        var found = streamId is Guid id
            ? _workTracker.TryFindStream(id, scope, out started)
            : _workTracker.TryFindStream((string)streamId, scope, out started);

        if (found && started!.ActionType == StreamActionType.Start) return true;

        started = null;
        return false;
    }

    /// <summary>
    ///     Rebuild the aggregate a <c>FetchForWriting</c> hands back, using the second-level
    ///     aggregate write cache (#478 / jasperfx#674) as a <b>baseline</b> when one is available.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Polecat's <c>FetchForWriting</c> live-aggregates rather than loading a stored
    ///         snapshot, so what a cache hit removes here is the re-read of every event in the
    ///         stream from version 1 — it collapses to reading only the events committed after the
    ///         cached baseline. That is a bigger saving than the snapshot load the contract
    ///         describes, and it is the same saving in kind: reads per second, not bytes per read.
    ///     </para>
    ///     <para>
    ///         <b>Grade 1 semantics and nothing more.</b> The stream version above was already read
    ///         from the database on this very call and the concurrency assertion on append is
    ///         untouched, so a stale entry costs a larger delta query and can never produce a wrong
    ///         aggregate or suppress a concurrency failure.
    ///     </para>
    ///     <para>
    ///         Every path that cannot trust the baseline discards it and refetches from version 1 —
    ///         an entry ahead of the stream (a restore or a rollback), an archived stream, and a stream
    ///         whose events have been archived out from under a baseline. Discarding is always sound
    ///         because <see cref="IAggregateWriteCache.TryTake" /> has already removed the entry.
    ///     </para>
    /// </remarks>
    private async Task<(T? Aggregate, long Version)> buildForWritingAsync<T>(object streamId, long version,
        bool archived, CancellationToken cancellation)
        where T : class
    {
        var baseline = takeWriteBaseline<T>(streamId, version, archived);

        // With no baseline this is `fromVersion: 1`, which is the whole stream -- the uncached behavior,
        // unchanged.
        var events = await fetchForWritingEventsAsync(streamId, baseline.FirstVersionToRead, cancellation).ConfigureAwait(false);

        if (baseline.NeedsArchivalRefetch(events, version))
        {
            baseline = baseline.WithoutAggregate();
            events = await fetchForWritingEventsAsync(streamId, 1, cancellation).ConfigureAwait(false);
        }

        return await foldForWritingAsync(streamId, version, events, baseline, cancellation).ConfigureAwait(false);
    }

    /// <summary>
    ///     The second-level aggregate write cache's read side for one stream (#478 / jasperfx#674):
    ///     resolve the cache, and take the baseline if there is a usable one. Purely in-memory, which
    ///     is what lets <c>FetchManyForWriting</c> take every stream's baseline before it issues its
    ///     one event read.
    /// </summary>
    /// <param name="version">The stream's version, zero for a stream that does not exist.</param>
    /// <param name="archived">
    ///     polecat#1035 (marten#5225): the stream is archived. Its events are left out of the read, so the
    ///     uncached fetch answers with no aggregate, and the cached one must not bring it back. Without this
    ///     an entry at the stream's current version had no delta to read and was served as it was.
    /// </param>
    private AggregateWriteBaseline<T> takeWriteBaseline<T>(object streamId, long version, bool archived)
        where T : class
    {
        // Nullo for any type nobody enrolled, so there is no `if (caching enabled)` branch here:
        // every take simply misses. The early return keeps the key construction and the tenancy lookup
        // off the overwhelmingly common uncached path; `default` registers nothing.
        var cache = _events.AggregateWriteCaching.ResolveCache(typeof(T));
        if (ReferenceEquals(cache, NulloAggregateWriteCache.Instance))
        {
            return default;
        }

        var key = new AggregateCacheKey(typeof(T), databaseIdentifier(), _tenantId, streamId);

        // Take-on-read, through the session (jasperfx#1050): the entry is removed in the same atomic step,
        // so exactly one caller can ever win it, and one ahead of the stream (a restore, a rollback) or at
        // version zero is refused. The claim has already removed it, so refusing it is all the healing
        // required, and the fetch still writes back.
        var baseline = _sessionBase.AggregateWriteCache.TakeBaseline<T>(cache, key, version);

        return archived ? baseline.WithoutAggregate() : baseline;
    }

    /// <summary>
    ///     Fold one stream's events onto its baseline, stamp the identity, and register the write-cache
    ///     entry. No I/O beyond the aggregator itself, so both the one-stream and many-stream forms
    ///     finish a stream the same way.
    /// </summary>
    private async Task<(T? Aggregate, long Version)> foldForWritingAsync<T>(object streamId, long version,
        IReadOnlyList<IEvent> events, AggregateWriteBaseline<T> baseline, CancellationToken cancellation) where T : class
    {
        // polecat#1049 (marten#5799): the version read and the events read are separate statements, so an
        // append committed between them is in the events. The aggregate reflects it, so the version this
        // fetch answers with, and the write cache stores, is the newest the two reads saw. Claiming the
        // version read first would have the next cache hit apply those events again.
        foreach (var @event in events)
        {
            if (@event.Version > version) version = @event.Version;
        }

        T? aggregate;
        if (events.Count > 0)
        {
            var aggregator = _sessionBase.Options.Projections.AggregatorFor<T>();
            aggregate = await aggregator.BuildAsync(events, _sessionBase, baseline.Aggregate, cancellation).ConfigureAwait(false);
        }
        else
        {
            // No delta to fold. With a baseline that is the aggregate; without one the stream has no
            // readable events and the answer is null, as it was before.
            aggregate = baseline.Aggregate;
        }

        if (aggregate != null)
        {
            if (streamId is Guid guidId)
            {
                QueryEventStore.TrySetIdentity(aggregate, guidId);
            }
            else
            {
                QueryEventStore.TrySetIdentity(aggregate, (string)streamId);
            }
        }

        // Deferred to the commit, and stored at the version the instance actually reflects --
        // `version`, the newest version this fetch's reads saw (see above), NOT the version the
        // commit lands on. Polecat does not apply appended events to the instance it handed out
        // (an inline projection writes its own document rather than mutating this one), so
        // claiming the committed version would silently skip every event this session appended
        // the next time the entry was used as a baseline.
        //
        // Deferring is what makes take-on-read work: storing at fetch time would republish the
        // very instance this caller is still holding, and a concurrent fetch could then take it.
        // The commit is the point at which this caller is done with it. It also means a rolled
        // back commit leaves no entry at all rather than a poisoned one. A null aggregate, or a
        // type nobody enrolled (a default baseline), registers nothing.
        _sessionBase.AggregateWriteCache.Register(baseline, aggregate, version);

        return (aggregate, version);
    }

    private Task<IReadOnlyList<IEvent>> fetchForWritingEventsAsync(object streamId, long fromVersion,
        CancellationToken cancellation)
        => streamId is Guid guidId
            ? FetchStreamAsync(guidId, fromVersion: fromVersion, token: cancellation)
            : FetchStreamAsync((string)streamId, fromVersion: fromVersion, token: cancellation);

    /// <summary>
    ///     The physical database this session reads from, for the aggregate cache key.
    /// </summary>
    /// <remarks>
    ///     In the key because database-per-tenant deployments genuinely have the same tenant id and
    ///     the same stream id in more than one physical database, and a cache shared between them
    ///     would otherwise hand one database's aggregate to the other. Resolved only for an enrolled
    ///     type, so the tenancy lookup never runs on the uncached path.
    /// </remarks>
    private string databaseIdentifier()
        => _sessionBase.Options.Tenancy?.GetDatabase(_tenantId).Identifier ?? "Polecat";

    public async Task CompactStreamAsync<T>(Guid streamId, Action<StreamCompactingRequest<T>>? configure = null)
        where T : class
    {
        // marten#5244's Polecat twin: StreamCompactingExecution branches on the store's configured
        // StreamIdentity, not on which overload was called. Without this guard, the Guid overload
        // against a string-identified store takes the AsString branch, reads a null StreamKey,
        // matches no stream, and returns at the empty-events guard — compaction silently did
        // NOTHING while looking like it succeeded, with no way to tell a no-op from a completed
        // compaction of a destructive operation.
        _events.EnsureAsGuidStorage();

        // #1250 (StreamIdentityGuardCompliance): refused naming the caller's own argument, not the request built from it
        if (streamId == Guid.Empty)
        {
            throw new ArgumentOutOfRangeException(nameof(streamId), "The empty Guid identifies no stream to compact.");
        }

        var request = new StreamCompactingRequest<T>(streamId);
        configure?.Invoke(request);
        await PolecatStreamCompacting.Instance.ExecuteAsync(request, this).ConfigureAwait(false);
    }

    public async Task CompactStreamAsync<T>(string streamKey, Action<StreamCompactingRequest<T>>? configure = null)
        where T : class
    {
        // The mirror case of the Guid overload above: on a Guid-identified store the request
        // carries a null StreamId into ExecuteAsync, and the caller got "Nullable object must have
        // a value" — an error that names nothing the caller can act on.
        _events.EnsureAsStringStorage();

        // #1250 (StreamIdentityGuardCompliance): refused naming the caller's own argument, not the request built from it
        if (string.IsNullOrEmpty(streamKey))
        {
            throw new ArgumentOutOfRangeException(nameof(streamKey), "An empty or null key identifies no stream to compact.");
        }

        var request = new StreamCompactingRequest<T>(streamKey);
        configure?.Invoke(request);
        await PolecatStreamCompacting.Instance.ExecuteAsync(request, this).ConfigureAwait(false);
    }

    public IEvent BuildEvent(object data) => _events.BuildEvent(data);

    public async Task<IEventBoundary<T>> FetchForWritingByTags<T>(EventTagQuery query,
        CancellationToken cancellation = default) where T : class
    {
        if (query.Conditions.Count == 0)
            throw new ArgumentException("EventTagQuery must have at least one condition.");

        await _sessionBase.EnsureEventStoreSchemaAsync(cancellation).ConfigureAwait(false);

        // gh-515: capture the tag versions FIRST, ahead of the events read. See DcbTagVersionCapture
        // for why the order is load-bearing and not an accident of how this method grew.
        var targets = DcbTagVersionCapture.TargetsFor(_events, query);

        // marten#6485: the version rows are *DEFAULT*'s when the events are not conjoined
        var versionTenant = DcbTagVersionKeys.TenantFor(_events, _tenantId);
        Dictionary<(string, string), long> capturedByKey;
        await using (var capture = new SqlBatch())
        {
            var builder = new BatchBuilder(capture);
            DcbTagVersionCapture.WriteSql(builder, _events, targets, versionTenant);
            builder.Compile();

            await using var captureReader = (await _sessionBase.ExecuteReaderAsync(capture, cancellation).ConfigureAwait(false));
            capturedByKey = await DcbTagVersionCapture.ReadAsync(captureReader, cancellation).ConfigureAwait(false);
        }

        var events = await QueryByTagsAsync(query, cancellation).ConfigureAwait(false);
        var lastSeenSequence = events.Count > 0 ? events.Max(e => e.Sequence) : 0;

        T? aggregate = default;
        if (events.Count > 0)
        {
            var aggregator = _sessionBase.Options.Projections.AggregatorFor<T>();
            aggregate = await aggregator.BuildAsync(events, _sessionBase, default, cancellation).ConfigureAwait(false);
        }

        // Handed to the session rather than queued as an operation: a boundary only belongs in the unit
        // of work if the session actually appends something. See DocumentSessionBase.CaptureDcbBoundary.
        _sessionBase.CaptureDcbBoundary(
            DcbTagVersionCapture.BuildEntries(targets, capturedByKey, versionTenant, query, lastSeenSequence),
            events.Count);

        // jasperfx#1044: the shared boundary appends through THESE operations, which stamp the tenant they
        // were opened for, so a boundary fetched through ForTenant appends under that tenant.
        return new JasperFx.Events.Tags.EventBoundary<T>(this, _events, _events.TagTypes, aggregate, events);
    }

    public void AssignTagWhere(Expression<Func<IEvent, bool>> expression, object tag)
    {
        if (expression == null) throw new ArgumentNullException(nameof(expression));
        if (tag == null) throw new ArgumentNullException(nameof(tag));

        var tagType = tag.GetType();
        var registration = _events.FindTagType(tagType)
                           ?? throw new InvalidOperationException(
                               $"Tag type '{tagType.Name}' is not registered. Call RegisterTagType<{tagType.Name}>() first.");

        var value = registration.ExtractValue(tag);

        var parser = new EventWhereClauseParser();
        var whereFragment = parser.Parse(expression.Body);

        var isConjoined = _events.TenancyStyle == TenancyStyle.Conjoined;
        var op = new AssignTagWhereOperation(
            _events, registration, value, whereFragment, _tenantId, isConjoined,
            useArchivedPartitioning: _events.UseArchivedStreamPartitioning,
            tenantOrdinalColumn: _events.UseTenantPartitionedEvents
                ? _events.TenantPartitionManager.Column
                : null,
            unicode: _events.UnicodeKeys);
        _workTracker.Add(op);
    }

    private IEvent[] WrapEvents(object[] events)
    {
        var wrapped = new IEvent[events.Length];
        for (var i = 0; i < events.Length; i++)
        {
            wrapped[i] = _events.BuildEvent(events[i]);
        }

        return wrapped;
    }

    /// <summary>
    /// Build the events a tag query matches into a command builder, in sequence order, each exactly
    /// once. Shared between direct queries and batch queries.
    /// </summary>
    internal static void WriteTagQuerySql(ICommandBuilder builder, EventGraph eventGraph, EventTagQuery query, string? tenantId = null)
    {
        // #388: composed by PcEventsRowReader rather than spelled out here — this projection has to
        // stay in lockstep with the canonical one (which now carries bdata at ordinal 10), and two
        // hand-written copies of the same column list is exactly how that stops being true.
        var selectColumns = Internal.PcEventsRowReader.ComposeSelectColumnsWithAlias(eventGraph.EventOptions, "e");

        builder.Append($"SELECT {selectColumns} FROM (");
        TagConditionSql.AppendEventKeys(builder, eventGraph, query, tenantId);
        builder.Append($") m INNER JOIN {eventGraph.EventsTableName} e ON {eventGraph.TagToEventJoin("m", "e")}");
        builder.Append(" WHERE e.is_archived = 0 ORDER BY e.seq_id");
    }

    /// <summary>
    /// How many of the events a boundary read are still there at save time. See
    /// <see cref="DcbTagVersionCapture.ReadFor" />.
    /// </summary>
    internal static void WriteTagQueryCountSql(ICommandBuilder builder, EventGraph eventGraph, EventTagQuery query,
        string tenantId, long lastSeenSequence)
    {
        builder.Append("SELECT COUNT(*) FROM (");
        TagConditionSql.AppendEventKeys(builder, eventGraph, query, tenantId);
        builder.Append($") m INNER JOIN {eventGraph.EventsTableName} e ON {eventGraph.TagToEventJoin("m", "e")}");
        builder.Append(" WHERE e.is_archived = 0 AND e.seq_id <= ");
        builder.AppendParameter(lastSeenSequence, System.Data.SqlDbType.BigInt);
    }

    /// <summary>
    /// Build the existence check for a tag query into a command builder.
    /// Shared between direct queries and batch queries.
    /// </summary>
    internal static void WriteEventsExistSql(ICommandBuilder builder, EventGraph eventGraph, EventTagQuery query,
        string tenantId)
    {
        if (query.Conditions.Count == 0)
            throw new ArgumentException("EventTagQuery must have at least one condition.");

        builder.Append("SELECT CASE WHEN EXISTS (");
        TagConditionSql.AppendLiveMatches(builder, eventGraph, query, tenantId);
        builder.Append(") THEN 1 ELSE 0 END");
    }

    /// <summary>
    /// Read a single event from the current reader row. Column layout must match WriteTagQuerySql.
    /// </summary>
    /// <remarks>
    /// The BATCHED DCB read, whose result is materialized synchronously inside the batch's own reader walk, so an
    /// async-only upcaster correctly throws here rather than being silently downgraded (#561).
    /// </remarks>
    internal static IEvent ReadEventFromReader(DbDataReader reader, ISerializer serializer, EventGraph eventGraph)
        => eventGraph.RowReaderFor(serializer).ReadOrThrow(reader);
}
