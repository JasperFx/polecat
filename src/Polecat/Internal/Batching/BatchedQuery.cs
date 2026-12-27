using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Polecat.Batching;
using Polecat.Events;
using Polecat.Events.Dcb;
using Polecat.Linq;
using Weasel.SqlServer;

namespace Polecat.Internal.Batching;

internal class BatchedQuery : IBatchedQuery
{
    private readonly QuerySession _session;
    private readonly DocumentProviderRegistry _providers;
    private readonly DocumentTableEnsurer _tableEnsurer;
    private readonly List<IBatchQueryItem> _items = [];
    private readonly HashSet<DocumentProvider> _involvedProviders = [];

    private readonly string? _tenantId;
    private readonly Weasel.Storage.IStorageSession? _storageScope;

    public BatchedQuery(QuerySession session, DocumentProviderRegistry providers,
        DocumentTableEnsurer tableEnsurer)
    {
        _session = session;
        _providers = providers;
        _tableEnsurer = tableEnsurer;
    }

    /// <summary>
    ///     #1290: the batch of a <c>ForTenant(tenantId)</c> view. It runs on the parent session's connection, as the
    ///     view's direct reads do, and reads as the view's tenant: its documents through the view's storage scope (and
    ///     so its identity map), its events and tags through the view's event operations.
    /// </summary>
    public BatchedQuery(QuerySession session, DocumentProviderRegistry providers, DocumentTableEnsurer tableEnsurer,
        string tenantId, Weasel.Storage.IStorageSession storageScope, Polecat.Events.EventOperations events)
        : this(session, providers, tableEnsurer)
    {
        _tenantId = tenantId;
        _storageScope = storageScope;
        ScopedEvents = events;
    }

    /// <summary>The tenant this batch reads as: the session's own, or a <c>ForTenant()</c> view's (#1290).</summary>
    internal string TenantId => _tenantId ?? _session.TenantId;

    /// <summary>The event operations of the <c>ForTenant()</c> view this batch came from, or null (#1290).</summary>
    internal Polecat.Events.EventOperations? ScopedEvents { get; }

    private Weasel.Storage.IStorageSession LoadSession => _storageScope ?? _session;

    public IQuerySession Parent => _session;

    /// <summary>
    ///     The QueryOnly select clause of a whole-document batched LINQ query, so its rows materialize through the
    ///     same closed-shape selector as <c>session.Query&lt;T&gt;()</c>, metadata binders and the
    ///     <see cref="JasperFx.IBinaryDocument" /> payload included (port of marten#6351).
    /// </summary>
    internal Weasel.Storage.ISelectClause QueryOnlySelectClauseFor<T>() where T : class
        => _providers.ClosedShapeGraph.QueryOnlySelectClauseFor(typeof(T));

    internal Weasel.Storage.IStorageSession StorageSession => _session;

    // #370: lazily built so a batch that never touches the event store pays nothing for it.
    public IBatchEvents Events => _events ??= new BatchEvents(this, _session);
    private IBatchEvents? _events;

    internal void AddItem(IBatchQueryItem item) => _items.Add(item);

    // #219 create-on-first-use: the standalone FetchStream/FetchStreamState calls ensure the event store
    // schema before reading. A batched fetch has to do the same, or the very first event read against a
    // fresh store fails on a missing table. Flagged rather than ensured eagerly so a document-only batch
    // never pays for it.
    internal void RequireEventStore() => _needsEventStore = true;
    private bool _needsEventStore;

    private bool _executed;

    /// <summary>
    ///     #1131: a batched <c>FetchForWriting</c> provisions the tenant's event partition first, as the standalone
    ///     fetch does, and a batched <c>FetchForExclusiveWriting</c> also opens the session's transaction, so that
    ///     its stream stays locked until the session commits.
    /// </summary>
    internal void RequireEventTenant(string tenantId, bool exclusive, object id)
    {
        _eventTenant = tenantId;
        if (exclusive)
        {
            _exclusiveId ??= id;
        }
    }

    private string? _eventTenant;
    private object? _exclusiveId;

    internal void TrackProvider(DocumentProvider provider) => _involvedProviders.Add(provider);

    public Task<bool> CheckExists<T>(Guid id) where T : class => AddCheckExists<T>(id);
    public Task<bool> CheckExists<T>(string id) where T : class => AddCheckExists<T>(id);
    public Task<bool> CheckExists<T>(int id) where T : class => AddCheckExists<T>(id);
    public Task<bool> CheckExists<T>(long id) where T : class => AddCheckExists<T>(id);

    public Task<T?> Load<T>(Guid id) where T : class => AddLoad<T>(id);
    public Task<T?> Load<T>(string id) where T : class => AddLoad<T>(id);
    public Task<T?> Load<T>(int id) where T : class => AddLoad<T>(id);
    public Task<T?> Load<T>(long id) where T : class => AddLoad<T>(id);

    // #1247: the id column of a DateOnly-keyed document is a date, raw or wrapped, so the raw date binds as one
    public Task<T?> Load<T>(DateOnly id) where T : class => AddLoad<T>(id);

    public Task<IReadOnlyList<T>> LoadMany<T>(params Guid[] ids) where T : class
        => AddLoadMany<T>(ids.Cast<object>().ToArray());

    public Task<IReadOnlyList<T>> LoadMany<T>(params string[] ids) where T : class
        => AddLoadMany<T>(ids.Cast<object>().ToArray());

    public IBatchedQueryable<T> Query<T>() where T : class
    {
        var provider = _providers.GetProvider<T>();
        _involvedProviders.Add(provider);
        return new BatchedQueryable<T>(this, provider, _session.Options, TenantId, _session.Serializer)
        {
            // A ForTenant() view names its tenant explicitly, so the session's own scope doesn't apply (#1290)
            TenantScope = _tenantId == null ? _session.TenantScope : null
        };
    }

    public Task<IReadOnlyList<T>> Query<T>(string sql, params object[] parameters)
        => Query<T>(RawSqlPlaceholders.Default, sql, parameters);

    public Task<IReadOnlyList<T>> Query<T>(char placeholder, string sql, params object[] parameters)
    {
        // No provider tracked and no table ensured: the caller wrote this SQL, so there is nothing for
        // Execute() to provision on its behalf. Same contract as IAdvancedSql.
        var item = new AdvancedSqlBatchItem<T>(sql, placeholder, parameters, _session.Serializer, _providers);
        AddItem(item);
        return item.Result;
    }

    public Task<T> QueryByPlan<T>(IBatchQueryPlan<T> plan)
    {
        return plan.Fetch(this);
    }

    /// <summary>
    ///     Register an IQueryable as a deferred list query in this batch.
    ///     Used by QueryListPlan to integrate with batched execution.
    /// </summary>
    internal Task<IReadOnlyList<T>> AddQueryableList<T>(IQueryable<T> queryable) where T : class
    {
        if (queryable.Provider is not PolecatLinqQueryProvider provider)
            throw new InvalidOperationException(
                "QueryListPlan can only be used with Polecat queryables from session.Query<T>().");

        var statement = provider.BuildBatchedStatement(queryable.Expression, TenantId);
        var item = new QueryListBatchItem<T>(statement, _session.Serializer);
        AddItem(item);
        return item.Result;
    }

    public Task<bool> EventsExist(EventTagQuery query)
    {
        var eventGraph = _session is DocumentSessionBase docSession
            ? docSession.Options.EventGraph
            : throw new InvalidOperationException("EventsExist requires a document session.");

        var tenantId = _tenantId ?? (_session is DocumentSessionBase ds ? ds.TenantId : JasperFx.StorageConstants.DefaultTenantId);
        var item = new EventsExistBatchItem(eventGraph, query, tenantId);
        _items.Add(item);
        return item.Result;
    }

    public Task<IEventBoundary<T>> FetchForWritingByTags<T>(EventTagQuery query) where T : class
    {
        if (_session is not DocumentSessionBase docSession)
            throw new InvalidOperationException("FetchForWritingByTags requires a document session, not a query session.");

        var eventGraph = docSession.Options.EventGraph;
        var item = new FetchForWritingByTagsBatchItem<T>(eventGraph, query, docSession, _session.Serializer, TenantId,
            ScopedEvents);
        _items.Add(item);
        return item.Result;
    }

    public async Task Execute(CancellationToken token = default)
    {
        if (_items.Count == 0) return;

        try
        {
            // #916: inside the try, so an item added since the first Execute faults rather than hangs
            if (_executed)
            {
                throw new InvalidOperationException(
                    "This batch has already been executed, and a batch runs once. Create a new one with CreateBatchQuery() to read again.");
            }

            _executed = true;
            await ExecuteItemsAsync(token).ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            // #849: a caller holding an item's task is waiting on this method and nothing else, so an
            // item left unfinished here waits forever. One that already read its result keeps it.
            foreach (var item in _items)
            {
                item.Fail(failure);
            }

            throw;
        }
    }

    private async Task ExecuteItemsAsync(CancellationToken token)
    {
        // Ensure tables exist for all involved document types
        await _tableEnsurer.EnsureTablesAsync(_involvedProviders, _session.HasOpenTransaction, token).ConfigureAwait(false);

        if (_needsEventStore)
        {
            await _tableEnsurer.EnsureEventStoreSchemaAsync(_session.HasOpenTransaction, token).ConfigureAwait(false);
        }

        if (_eventTenant != null && _session is DocumentSessionBase documents)
        {
            var exclusive = _exclusiveId != null;
            await documents.ProvisionEventTenantBeforeHoldingLocksAsync(_eventTenant, exclusive, token)
                .ConfigureAwait(false);

            if (exclusive)
            {
                await documents.BeginTransactionAsync(token).ConfigureAwait(false);
            }
        }

        // Build the combined batch (connection-less; lifetime sets it at execution)
        await using var batch = new SqlBatch();
        var builder = new BatchBuilder(batch);
        for (var i = 0; i < _items.Count; i++)
        {
            if (i > 0) builder.StartNewCommand();
            _items[i].WriteSql(builder);
        }

        builder.Compile();

        try
        {
            await using var reader = (await _session.ExecuteReaderAsync(batch, token).ConfigureAwait(false));

            // Process each result set
            for (var i = 0; i < _items.Count; i++)
            {
                if (i > 0)
                {
                    await reader.NextResultAsync(token).ConfigureAwait(false);
                }

                await _items[i].ReadResultSetAsync(reader, token).ConfigureAwait(false);
            }
        }
        // #1131, as FetchForExclusiveWriting standalone (#652): a lock that couldn't be had is StreamLockedException
        catch (Exception e) when (_exclusiveId != null && EventOperations.IsExclusiveLockFailure(e))
        {
            throw new JasperFx.Events.StreamLockedException(_exclusiveId, EventOperations.FindExclusiveLockFailure(e));
        }
    }

    private Task<bool> AddCheckExists<T>(object id) where T : class
    {
        var provider = _providers.GetProvider<T>();
        _involvedProviders.Add(provider);
        var item = new CheckExistsBatchQueryItem<T>(id, provider, TenantId);
        _items.Add(item);
        return item.Result;
    }

    private Task<T?> AddLoad<T>(object id) where T : class
    {
        // Track the bespoke provider so the shared table gets ensured; compose the read via the
        // closed-shape QueryOnly storage (#273 doc-side convergence).
        _involvedProviders.Add(_providers.GetProvider<T>());
        var storage = ClosedShapeLoadStorageFor<T>();
        var item = new LoadBatchQueryItem<T>(id, storage, LoadSession, TenantId);
        _items.Add(item);
        return item.Result;
    }

    private Task<IReadOnlyList<T>> AddLoadMany<T>(object[] ids) where T : class
    {
        _involvedProviders.Add(_providers.GetProvider<T>());
        var storage = ClosedShapeLoadStorageFor<T>();
        var item = new LoadManyBatchQueryItem<T>(ids, storage, LoadSession, TenantId);
        _items.Add(item);
        return item.Result;
    }

    private Storage.ClosedShape.IPolecatBatchLoadStorage<T> ClosedShapeLoadStorageFor<T>() where T : class
        => (Storage.ClosedShape.IPolecatBatchLoadStorage<T>)_providers.ClosedShapeGraph.StorageFor<T>().QueryOnly;
}
