using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using JasperFx;
using Microsoft.Data.SqlClient;
using Polly;
using Polecat.Batching;
using Polecat.Events;
using Polecat.Internal.Batching;
using Polecat.Internal.Sessions;
using Polecat.Linq;
using Polecat.Logging;
using Polecat.Metadata;
using Polecat.Serialization;

namespace Polecat.Internal;

/// <summary>
///     Read-only query session. All SQL execution flows through Polly-wrapped
///     centralized methods backed by IConnectionLifetime.
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level (all partials): routes load/query operations through ISerializer.FromJson and per-document DocumentProvider reflection. Document types T flow in from caller registration (Schema.For<T>() / session.Load<T>) and are preserved per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level (all partials): ISerializer.FromJson is annotated RDC; AOT consumers supply a source-generator-backed ISerializer impl.")]
internal partial class QuerySession : IQuerySession, JasperFx.Events.IEventTenancySource
{
    internal readonly IConnectionLifetime _lifetime;
    private readonly ResiliencePipeline _resilience;
    protected readonly DocumentProviderRegistry _providers;
    protected readonly DocumentTableEnsurer _tableEnsurer;
    protected readonly EventGraph _eventGraph;
    private QueryEventStore? _events;

    // Session-level aggregate identity map used when UseIdentityMapForAggregates is enabled.
    // Mirrors Marten's ItemMap pattern: Dictionary<Type, object> where each value is
    // a Dictionary<TId, TDoc> for the specific aggregate/id types.
    internal Dictionary<Type, object> AggregateIdentityMap { get; } = new();

    internal void StoreAggregateInIdentityMap<TDoc, TId>(TId id, TDoc document)
        where TDoc : class where TId : notnull
    {
        if (AggregateIdentityMap.TryGetValue(typeof(TDoc), out var raw))
        {
            if (raw is Dictionary<TId, TDoc> typedDict)
            {
                typedDict[id] = document;
            }
            // else: The identity map was created with a different key type (e.g., a strong-typed ID
            // like PaymentId while TId is Guid). The document is already stored by the inline
            // projection under the strong-typed key, so we skip storing it again to avoid
            // replacing the dictionary with an incompatible key type.
        }
        else
        {
            var dict = new Dictionary<TId, TDoc> { [id] = document };
            AggregateIdentityMap[typeof(TDoc)] = dict;
        }
    }

    /// <summary>
    ///     Drop a session-level aggregate identity map entry by runtime type and id (#478).
    /// </summary>
    /// <remarks>
    ///     Non-generic because the caller is the aggregate write cache write-back, which holds an
    ///     <see cref="JasperFx.Events.Fetching.AggregateCacheKey" /> — a <see cref="Type" /> and a
    ///     boxed id, not a type pair. <c>Dictionary&lt;TId, TDoc&gt;</c> implements the non-generic
    ///     <see cref="System.Collections.IDictionary" />, whose <c>Remove</c> is a no-op for a key of
    ///     the wrong type, which is the right answer for the strong-typed-id case the generic
    ///     <see cref="StoreAggregateInIdentityMap{TDoc,TId}" /> already sidesteps.
    /// </remarks>
    internal void EvictAggregateFromIdentityMap(Type documentType, object id)
    {
        if (AggregateIdentityMap.TryGetValue(documentType, out var raw)
            && raw is System.Collections.IDictionary dictionary)
        {
            dictionary.Remove(id);
        }
    }

    /// <summary>
    ///     Drop every aggregate identity map entry for one stream, whatever the aggregate type (#1094).
    /// </summary>
    internal void EvictStreamFromAggregateIdentityMap(object streamId)
    {
        foreach (var raw in AggregateIdentityMap.Values)
        {
            if (raw is System.Collections.IDictionary dictionary)
            {
                dictionary.Remove(streamId);
            }
        }
    }

    internal bool TryGetAggregateFromIdentityMap<TDoc, TId>(TId id, out TDoc? document)
        where TDoc : class where TId : notnull
    {
        document = default;
        if (!_eventGraph.UseIdentityMapForAggregates) return false;

        if (AggregateIdentityMap.TryGetValue(typeof(TDoc), out var raw)
            && raw is Dictionary<TId, TDoc> dict
            && dict.TryGetValue(id, out var cached))
        {
            document = cached;
            return true;
        }

        return false;
    }

    public QuerySession(
        StoreOptions options,
        IConnectionLifetime lifetime,
        DocumentProviderRegistry providers,
        DocumentTableEnsurer tableEnsurer,
        EventGraph eventGraph,
        string tenantId)
    {
        Options = options;
        Serializer = options.Serializer;
        TenantId = tenantId;
        _lifetime = lifetime;
        _resilience = options.ResiliencePipeline;
        _providers = providers;
        _tableEnsurer = tableEnsurer;
        _eventGraph = eventGraph;
        AssertTenantFits(tenantId);
        Logger = options.Logger.StartSession(this);

        // #239: seed correlation/causation from the ambient Activity so distributed-tracing context
        // flows onto events (and metadata columns) with zero app code, mirroring Marten's
        // DocumentStore session wiring. A caller can still override either after construction; the
        // ??= leaves any pre-seeded value untouched.
        CorrelationId ??= Activity.Current?.RootId;
        CausationId ??= Activity.Current?.ParentId;
    }

    internal StoreOptions Options { get; }

    /// <summary>
    ///     What this session's commands connect through: the tenant's database, not necessarily the
    ///     one behind <see cref="StoreOptions.ConnectionString" /> (#846).
    /// </summary>
    internal ConnectionFactory ConnectionFactory => _lifetime.ConnectionFactory;

    /// <summary>
    ///     The event store's tenancy style, for the shared single-stream projection base.
    /// </summary>
    /// <remarks>
    ///     <b>gh-526.</b> <c>JasperFxSingleStreamProjectionBase.BuildSlicer</c> reads this to decide
    ///     whether to set <c>ForceSingleTenancy</c> on the slicer it builds. On a single-tenanted store,
    ///     events whose <c>tenant_id</c> values disagree must still fold into one aggregate rather than
    ///     being sliced per tenant — wolverine#2053 / marten#4085, which only ever bit the async daemon.
    ///     Marten got that fix by overriding <c>BuildSlicer</c> in its own subclass; ours is an empty
    ///     class body, so we went without it until jasperfx#723 moved the decision into the base.
    ///     Answering here is the whole of our side.
    /// </remarks>
    public TenancyStyle EventTenancyStyle => Options.Events.TenancyStyle;

    internal DocumentProviderRegistry Providers => _providers;
    public string TenantId { get; }
    public ISerializer Serializer { get; }
    public string? CorrelationId { get; set; }
    public string? CausationId { get; set; }
    public string? LastModifiedBy { get; set; }

    // #240: session-level header bag, lazily created on first SetHeader.
    public Dictionary<string, object>? Headers { get; private set; }

    public void SetHeader(string key, object value)
    {
        Headers ??= new Dictionary<string, object>();
        Headers[key] = value;
    }

    public object? GetHeader(string key)
    {
        if (Headers != null && Headers.TryGetValue(key, out var value))
        {
            return value;
        }

        return null;
    }

    public int RequestCount { get; internal set; }

    /// <summary>
    ///     polecat#1048: which tenants this session reads for conjoined documents and events when a query does
    ///     not say. Null, the normal case, is the session's own tenant.
    /// </summary>
    internal SessionTenantScope? TenantScope { get; init; }
    public IPolecatSessionLogger Logger { get; set; }

    public IQueryEventStore Events => _events ??= new QueryEventStore(this, _eventGraph, Options);

    // ── Centralized Polly-wrapped execution methods ──────────────────────

    private record CommandExecution(SqlCommand Command, IConnectionLifetime Lifetime);
    private record BatchExecution(SqlBatch Batch, IConnectionLifetime Lifetime);

    internal async Task<int> ExecuteAsync(SqlCommand command, CancellationToken token)
    {
        assertNotDisposed();
        RequestCount++;
        if (BeforeExecuteAsync != null) await BeforeExecuteAsync(command.CommandText, token).ConfigureAwait(false);
        var started = Stopwatch.GetTimestamp();
        try
        {
            return await _resilience.ExecuteAsync(
                static (state, t) => new ValueTask<int>(state.Lifetime.ExecuteAsync(state.Command, t)),
                new CommandExecution(command, _lifetime), token).ConfigureAwait(false);
        }
        finally
        {
            RecordQueryDuration(started);
        }
    }

    internal async Task<object?> ExecuteScalarAsync(SqlCommand command, CancellationToken token)
    {
        assertNotDisposed();
        RequestCount++;
        if (BeforeExecuteAsync != null) await BeforeExecuteAsync(command.CommandText, token).ConfigureAwait(false);
        var started = Stopwatch.GetTimestamp();
        try
        {
            return await _resilience.ExecuteAsync(
                static (state, t) => new ValueTask<object?>(state.Lifetime.ExecuteScalarAsync(state.Command, t)),
                new CommandExecution(command, _lifetime), token).ConfigureAwait(false);
        }
        finally
        {
            RecordQueryDuration(started);
        }
    }

    internal async Task<DbDataReader> ExecuteReaderAsync(SqlCommand command, CancellationToken token)
    {
        assertNotDisposed();
        RequestCount++;
        if (BeforeExecuteAsync != null) await BeforeExecuteAsync(command.CommandText, token).ConfigureAwait(false);
        var started = Stopwatch.GetTimestamp();
        try
        {
            return await _resilience.ExecuteAsync(
                static (state, t) => new ValueTask<DbDataReader>(state.Lifetime.ExecuteReaderAsync(state.Command, t)),
                new CommandExecution(command, _lifetime), token).ConfigureAwait(false);
        }
        finally
        {
            RecordQueryDuration(started);
        }
    }

    internal async Task<DbDataReader> ExecuteReaderAsync(SqlBatch batch, CancellationToken token)
    {
        assertNotDisposed();
        RequestCount++;
        if (BeforeExecuteAsync != null) await runBeforeExecuteAsync(batch, token).ConfigureAwait(false);
        var started = Stopwatch.GetTimestamp();
        try
        {
            return await _resilience.ExecuteAsync(
                static (state, t) => new ValueTask<DbDataReader>(state.Lifetime.ExecuteReaderAsync(state.Batch, t)),
                new BatchExecution(batch, _lifetime), token).ConfigureAwait(false);
        }
        finally
        {
            RecordQueryDuration(started);
        }
    }

    private Task runBeforeExecuteAsync(SqlBatch batch, CancellationToken token)
        => BeforeExecuteAsync!(string.Join(Environment.NewLine, batch.BatchCommands.Cast<SqlBatchCommand>().Select(x => x.CommandText)), token);

    // Free when nothing listens: the histogram reports Enabled only while a MeterListener subscribes to it.
    private static void RecordQueryDuration(long started)
    {
        var histogram = Polecat.Internal.OpenTelemetry.PolecatTracing.QueryDuration;
        if (histogram.Enabled) histogram.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
    }

    // ── Existence check operations ──────────────────────────────────────

    public Task<bool> CheckExistsAsync<T>(Guid id, CancellationToken token = default) where T : class
        => CheckExistsInternalAsync<T>(id, TenantId, token);

    public Task<bool> CheckExistsAsync<T>(string id, CancellationToken token = default) where T : class
        => CheckExistsInternalAsync<T>(id, TenantId, token);

    public Task<bool> CheckExistsAsync<T>(int id, CancellationToken token = default) where T : class
        => CheckExistsInternalAsync<T>(id, TenantId, token);

    /// <summary>
    ///     #219: ensure the event store schema exists on the fly before an event read/write.
    /// </summary>
    internal Task EnsureEventStoreSchemaAsync(CancellationToken token)
        => _tableEnsurer.EnsureEventStoreSchemaAsync(HasOpenTransaction, token);

    /// <summary>#1131: see <see cref="DocumentTableEnsurer.ForgetEventStoreSchema" />.</summary>
    internal void ForgetEventStoreSchema() => _tableEnsurer.ForgetEventStoreSchema();

    /// <summary>
    ///     Whether this session has a transaction open, which is what decides whether a schema ensure on
    ///     its behalf may wait for the migration lock (#868).
    /// </summary>
    internal bool HasOpenTransaction => _lifetime.HasOpenTransaction;

    /// <summary>
    ///     Provision a document's table on demand for a read that does not go through LINQ or the
    ///     storage path — today that is vector search, which composes its own statement over the
    ///     persisted computed column and so would otherwise meet "Invalid column name" on a store
    ///     whose first act is a search. Honours AutoCreate.None exactly as every other caller does,
    ///     because the ensurer checks it rather than this method.
    /// </summary>
    internal Task EnsureDocumentTableAsync(Type documentType, CancellationToken token)
        => _tableEnsurer.EnsureTableAsync(_providers.GetProvider(documentType), HasOpenTransaction, token);

    /// <summary>
    ///     The closed-shape QueryOnly storage a batched load reads through, for a read composed outside
    ///     <see cref="Batching.BatchedQuery" />: an Inline aggregate fetched by its natural key (#1131).
    /// </summary>
    internal Storage.ClosedShape.IPolecatBatchLoadStorage<T> BatchLoadStorageFor<T>() where T : class
        => (Storage.ClosedShape.IPolecatBatchLoadStorage<T>)_providers.ClosedShapeGraph.StorageFor<T>().QueryOnly;

    public Task<bool> CheckExistsAsync<T>(long id, CancellationToken token = default) where T : class
        => CheckExistsInternalAsync<T>(id, TenantId, token);

    /// <summary>
    ///     polecat#548: existence check against an explicit tenant. A ForTenant() view must not
    ///     answer this from the parent session's tenant — see NestedTenantSession.
    /// </summary>
    internal Task<bool> CheckExistsForTenantAsync<T>(object id, string tenantId, CancellationToken token)
        where T : class
        => CheckExistsInternalAsync<T>(id, tenantId, token);

    private async Task<bool> CheckExistsInternalAsync<T>(object id, string tenantId, CancellationToken token)
        where T : class
    {
        assertNotDisposed();
        var provider = _providers.GetProvider<T>();
        await _tableEnsurer.EnsureTableAsync(provider, HasOpenTransaction, token).ConfigureAwait(false);
        if (!await CouldHaveIdAsync(provider.Mapping, id, token).ConfigureAwait(false)) return false;

        await using var cmd = new SqlCommand();

        var softDeleteFilter = provider.Mapping.DeleteStyle == DeleteStyle.SoftDelete
            ? " AND is_deleted = 0"
            : "";

        // #234: tenant_id predicate is conjoined-only. polecat#1048: or the session's tenant scope.
        var tenantFilter = tenantFilterFor(provider.Mapping, tenantId, cmd);
        cmd.CommandText = $"SELECT CAST(CASE WHEN EXISTS(SELECT 1 FROM {provider.Mapping.QualifiedTableName} WHERE id = @id{tenantFilter}{softDeleteFilter}) THEN 1 ELSE 0 END AS BIT);";
        cmd.Parameters.AddIdParameter("@id", id, Options.Advanced.UseUnicodeKeys);

        Logger.OnBeforeExecute(cmd.CommandText);
        try
        {
            var result = await ExecuteScalarAsync(cmd, token).ConfigureAwait(false);
            Logger.LogSuccess(cmd.CommandText);
            return result is true;
        }
        catch (Exception ex)
        {
            Logger.LogFailure(cmd.CommandText, ex);
            throw;
        }
    }

    // ── Load operations ─────────────────────────────────────────────────

    public async Task<T?> LoadAsync<T>(Guid id, CancellationToken token = default) where T : notnull
    {
        return await LoadInternalAsync<T>(id, token).ConfigureAwait(false);
    }

    public async Task<T?> LoadAsync<T>(string id, CancellationToken token = default) where T : notnull
    {
        return await LoadInternalAsync<T>(id, token).ConfigureAwait(false);
    }

    public async Task<T?> LoadAsync<T>(int id, CancellationToken token = default) where T : class
    {
        return await LoadInternalAsync<T>(id, token).ConfigureAwait(false);
    }

    public async Task<T?> LoadAsync<T>(long id, CancellationToken token = default) where T : class
    {
        return await LoadInternalAsync<T>(id, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     polecat#472 / jasperfx#665: the runtime-typed identity overload, the only spelling of a
    ///     by-id load available to a document keyed by a strong-typed identifier.
    /// </summary>
    /// <remarks>
    ///     It does not open a second load path — <see cref="DocumentMapping.UnwrapIdentity" /> reduces
    ///     the boxed value to the same inner scalar the typed overloads pass, so this becomes the
    ///     identical call, identity map included. A boxed Guid/string/int/long therefore resolves
    ///     exactly as its own overload would, which the shared compliance suite asserts directly.
    /// </remarks>
    public async Task<T?> LoadAsync<T>(object id, CancellationToken token = default) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(id);
        assertNotDisposed();

        var mapping = _providers.GetProvider<T>().Mapping;
        return await LoadInternalAsync<T>(mapping.UnwrapIdentity(id, nameof(id)), token).ConfigureAwait(false);
    }

    protected virtual async Task<T?> LoadInternalAsync<T>(object id, CancellationToken token) where T : notnull
    {
        assertNotDisposed();
        var provider = _providers.GetProvider<T>();
        await _tableEnsurer.EnsureTableAsync(provider, HasOpenTransaction, token).ConfigureAwait(false);
        if (!await CouldHaveIdAsync(provider.Mapping, id, token).ConfigureAwait(false)) return default;

        // polecat#1048: across the session's tenant scope. Two tenants sharing an id answer with one of them.
        if (readsAcrossTenantScope(provider.Mapping, TenantId))
        {
            return (await loadAcrossTenantScopeAsync<T>(provider.Mapping, [id], token).ConfigureAwait(false))
                .FirstOrDefault();
        }

        // #273 E2a/E2e: all document loads route through the closed-shape storage layer
        // (shared selectors + dialect commands over the descriptor); subclass types resolve
        // a SubClassPolecatStorage wrapping the hierarchy root's storage.
        var storage = (Polecat.Storage.ClosedShape.IPolecatObjectStorage<T>)
            ((Weasel.Storage.IStorageSession)this).StorageFor<T>();
        return await storage.LoadByObjectIdAsync(id, this, token).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<T>> LoadManyAsync<T>(IEnumerable<Guid> ids, CancellationToken token = default)
        where T : notnull
    {
        return await LoadManyInternalAsync<T>(ids.Cast<object>().ToList(), token).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<T>> LoadManyAsync<T>(IEnumerable<string> ids, CancellationToken token = default)
        where T : notnull
    {
        return await LoadManyInternalAsync<T>(ids.Cast<object>().ToList(), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     polecat#548: by-id load against an explicit tenant, for ForTenant() views. Routes through
    ///     the closed-shape storage's explicit-tenant overload, which binds the given tenant to the
    ///     SELECT and bypasses the session's identity-map flavor logic — so a cross-tenant read
    ///     cannot be answered out of (or poison) the parent session's tenant-blind ItemMap, which is
    ///     the collision marten#4801 fixed on the Marten side.
    /// </summary>
    /// <param name="state">
    ///     The storage session the read's identity-map/version bookkeeping runs against — the
    ///     ForTenant view's own tenant scope, so a cross-tenant read cannot answer from, or write
    ///     into, the parent's tenant-blind ItemMap (marten#4801).
    /// </param>
    internal async Task<T?> LoadForTenantAsync<T>(object id, string tenantId,
        Weasel.Storage.IStorageSession state, CancellationToken token)
        where T : notnull
    {
        assertNotDisposed();
        var provider = _providers.GetProvider<T>();
        await _tableEnsurer.EnsureTableAsync(provider, HasOpenTransaction, token).ConfigureAwait(false);
        if (!await CouldHaveIdAsync(provider.Mapping, id, token).ConfigureAwait(false)) return default;

        var storage = (Polecat.Storage.ClosedShape.IPolecatObjectStorage<T>)
            ((Weasel.Storage.IStorageSession)this).StorageFor<T>();

        // #1293: what the view's identity map holds first, which includes a Store through the view not yet committed
        if (storage.TryGetMapped(id, state, out var mapped)) return mapped;

        return await storage.LoadByObjectIdAsync(id, state, tenantId, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     #916: a by-id load that neither answers from nor adds to anything the session holds, through
    ///     the same QueryOnly storage a projection reads with, so the instance belongs to the caller.
    /// </summary>
    internal async Task<T?> LoadUntrackedAsync<T>(object id, string tenantId, CancellationToken token)
        where T : notnull
    {
        assertNotDisposed();
        var provider = _providers.GetProvider<T>();
        await _tableEnsurer.EnsureTableAsync(provider, HasOpenTransaction, token).ConfigureAwait(false);
        if (!await CouldHaveIdAsync(provider.Mapping, id, token).ConfigureAwait(false)) return default;

        var storage = (Polecat.Storage.ClosedShape.IPolecatObjectStorage<T>)
            _providers.ClosedShapeGraph.StorageFor<T>().QueryOnly;
        return await storage.LoadByObjectIdAsync(id, this, tenantId, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     polecat#548: batched by-id load against an explicit tenant. See <see cref="LoadForTenantAsync{T}" />.
    /// </summary>
    internal async Task<IReadOnlyList<T>> LoadManyForTenantAsync<T>(
        List<object> ids, string tenantId, Weasel.Storage.IStorageSession state, CancellationToken token)
        where T : notnull
    {
        assertNotDisposed();
        if (ids.Count == 0) return [];

        var provider = _providers.GetProvider<T>();
        await _tableEnsurer.EnsureTableAsync(provider, HasOpenTransaction, token).ConfigureAwait(false);

        ids = await IdsThatCouldBeStoredAsync(provider.Mapping, ids, token).ConfigureAwait(false);
        if (ids.Count == 0) return [];

        var storage = (Polecat.Storage.ClosedShape.IPolecatObjectStorage<T>)
            ((Weasel.Storage.IStorageSession)this).StorageFor<T>();

        // #1293: mapped documents first, as Weasel's own identity-map load does, then the ones read
        var results = new List<T>();
        var missing = new List<object>();
        foreach (var id in ids)
        {
            if (storage.TryGetMapped(id, state, out var mapped) && mapped is not null) results.Add(mapped);
            else missing.Add(id);
        }

        if (missing.Count == 0) return results;
        if (results.Count == 0)
        {
            return await storage.LoadManyByObjectIdsAsync(ids, state, tenantId, token).ConfigureAwait(false);
        }

        results.AddRange(await storage.LoadManyByObjectIdsAsync(missing, state, tenantId, token).ConfigureAwait(false));
        return results;
    }

    protected virtual async Task<IReadOnlyList<T>> LoadManyInternalAsync<T>(
        List<object> ids, CancellationToken token) where T : notnull
    {
        assertNotDisposed();
        if (ids.Count == 0) return [];

        var provider = _providers.GetProvider<T>();
        await _tableEnsurer.EnsureTableAsync(provider, HasOpenTransaction, token).ConfigureAwait(false);

        ids = await IdsThatCouldBeStoredAsync(provider.Mapping, ids, token).ConfigureAwait(false);
        if (ids.Count == 0) return [];

        // polecat#1048: across the session's tenant scope
        if (readsAcrossTenantScope(provider.Mapping, TenantId))
        {
            return await loadAcrossTenantScopeAsync<T>(provider.Mapping, ids, token).ConfigureAwait(false);
        }

        // #273 E2a/E2e: all document loads route through the closed-shape storage layer.
        var storage = (Polecat.Storage.ClosedShape.IPolecatObjectStorage<T>)
            ((Weasel.Storage.IStorageSession)this).StorageFor<T>();
        return await storage.LoadManyByObjectIdsAsync(ids, this, token).ConfigureAwait(false);
    }

    public IPolecatQueryable<T> Query<T>() where T : notnull
    {
        assertNotDisposed();
        var provider = new PolecatLinqQueryProvider(this, _providers, _tableEnsurer);
        return new PolecatLinqQueryable<T>(provider);
    }

    /// <summary>
    ///     polecat#548: LINQ scoped to an explicit tenant, for ForTenant() views. The implicit
    ///     tenant_id filter the provider adds to every conjoined query is built from this tenant
    ///     rather than the session's own.
    /// </summary>
    internal IPolecatQueryable<T> QueryForTenant<T>(string tenantId) where T : notnull
    {
        assertNotDisposed();
        var provider = new PolecatLinqQueryProvider(this, _providers, _tableEnsurer, tenantId);
        return new PolecatLinqQueryable<T>(provider);
    }

    public IBatchedQuery CreateBatchQuery()
    {
        assertNotDisposed();
        return new BatchedQuery(this, _providers, _tableEnsurer);
    }

    /// <summary>#1290: the batch of a <c>ForTenant(tenantId)</c> view, reading as that tenant.</summary>
    internal IBatchedQuery CreateBatchQueryForTenant(string tenantId, Weasel.Storage.IStorageSession storageScope,
        Polecat.Events.EventOperations events)
    {
        assertNotDisposed();
        return new BatchedQuery(this, _providers, _tableEnsurer, tenantId, storageScope, events);
    }

    public Task<T> QueryByPlanAsync<T>(IQueryPlan<T> plan, CancellationToken token = default)
    {
        return plan.Fetch(this, token);
    }

    public Task<string?> LoadJsonAsync<T>(Guid id, CancellationToken token = default) where T : class
        => LoadJsonInternalAsync<T>(id, TenantId, token);

    public Task<string?> LoadJsonAsync<T>(string id, CancellationToken token = default) where T : class
        => LoadJsonInternalAsync<T>(id, TenantId, token);

    public Task<string?> LoadJsonAsync<T>(int id, CancellationToken token = default) where T : class
        => LoadJsonInternalAsync<T>(id, TenantId, token);

    public Task<string?> LoadJsonAsync<T>(long id, CancellationToken token = default) where T : class
        => LoadJsonInternalAsync<T>(id, TenantId, token);

    /// <summary>
    ///     polecat#548: raw-JSON load against an explicit tenant, for ForTenant() views.
    /// </summary>
    internal Task<string?> LoadJsonForTenantAsync<T>(object id, string tenantId, CancellationToken token)
        where T : class
        => LoadJsonInternalAsync<T>(id, tenantId, token);

    private async Task<string?> LoadJsonInternalAsync<T>(object id, string tenantId, CancellationToken token)
        where T : class
    {
        assertNotDisposed();
        var provider = _providers.GetProvider<T>();
        await _tableEnsurer.EnsureTableAsync(provider, HasOpenTransaction, token).ConfigureAwait(false);
        if (!await CouldHaveIdAsync(provider.Mapping, id, token).ConfigureAwait(false)) return null;

        await using var cmd = new SqlCommand();

        var softDeleteFilter = provider.Mapping.DeleteStyle == DeleteStyle.SoftDelete
            ? " AND is_deleted = 0"
            : "";

        // #234: tenant_id predicate is conjoined-only. polecat#1048: or the session's tenant scope.
        var tenantFilter = tenantFilterFor(provider.Mapping, tenantId, cmd);
        cmd.CommandText = $"SELECT data FROM {provider.Mapping.QualifiedTableName} WHERE id = @id{tenantFilter}{softDeleteFilter};";
        cmd.Parameters.AddIdParameter("@id", id, Options.Advanced.UseUnicodeKeys);

        Logger.OnBeforeExecute(cmd.CommandText);
        try
        {
            var result = await ExecuteScalarAsync(cmd, token).ConfigureAwait(false);
            Logger.LogSuccess(cmd.CommandText);
            return result is string json ? json : null;
        }
        catch (Exception ex)
        {
            Logger.LogFailure(cmd.CommandText, ex);
            throw;
        }
    }

    public string ToSql<T>(IQueryable<T> queryable) where T : class
    {
        if (queryable.Provider is not PolecatLinqQueryProvider polecatProvider)
        {
            throw new InvalidOperationException(
                "ToSql can only be used with Polecat IQueryable instances.");
        }

        return polecatProvider.BuildSql(queryable.Expression, TenantId);
    }

    // gh-1018 (marten#5916): the terminal is composed onto the expression exactly as the async operator
    // composes it for execution, and rendered by the same BuildSql
    public string ToSql<T>(IQueryable<T> queryable, FetchType fetchType)
        => previewProviderFor(queryable)
            .BuildSql(PreviewTerminals.Compose(queryable.Expression, typeof(T), fetchType), TenantId);

    public string ToSql<T, TResult>(IQueryable<T> queryable, Expression<Func<IQueryable<T>, TResult>> terminal)
        => previewProviderFor(queryable)
            .BuildSql(PreviewTerminals.Compose(queryable.Expression, terminal), TenantId);

    private static PolecatLinqQueryProvider previewProviderFor<T>(IQueryable<T> queryable)
    {
        return queryable.Provider as PolecatLinqQueryProvider
               ?? throw new InvalidOperationException("ToSql can only be used with Polecat IQueryable instances.");
    }

    // ── Disposal ────────────────────────────────────────────────────────

    private bool _disposed;

    /// <summary>
    ///     #462: guard every session entry point against use-after-dispose. Polecat re-establishes
    ///     its connection lifetime lazily, so without a flag a disposed session went on accepting
    ///     writes and <em>committing them successfully</em> -- silently, and past the scope that
    ///     owned the transaction boundary. Mirrors Marten's
    ///     <c>QuerySession.Disposal.assertNotDisposed()</c>.
    /// </summary>
    protected void assertNotDisposed()
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(GetType().FullName, "This session has been disposed");
        }
    }

    public virtual async ValueTask DisposeAsync()
    {
        // Idempotent: disposing twice is legal and must not re-dispose the lifetime.
        if (_disposed) return;

        _disposed = true;
        await _lifetime.DisposeAsync().ConfigureAwait(false);
    }
}
