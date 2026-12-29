using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Reflection;
using JasperFx;
using JasperFx.Core.Reflection;
using JasperFx.Descriptors;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Daemon.HighWater;
using JasperFx.Events.Descriptors;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Polly;
using Polecat.Events;
using Polecat.Events.Daemon;
using Polecat.Projections;
using Polecat.Storage;
using Polecat.Subscriptions;

using Polecat.Internal;
using Polecat.Internal.OpenTelemetry;
using Polecat.Internal.Sessions;
namespace Polecat;

public partial class DocumentStore : IEventStore<IDocumentSession, IQuerySession>,
    ISubscriptionRunner<ISubscription>
{

    IEventRegistry IEventStore<IDocumentSession, IQuerySession>.Registry => Events;

    string IEventStore<IDocumentSession, IQuerySession>.DefaultDatabaseName => Database.Identifier;

    ErrorHandlingOptions IEventStore<IDocumentSession, IQuerySession>.ContinuousErrors =>
        Options.Projections.Errors;

    ErrorHandlingOptions IEventStore<IDocumentSession, IQuerySession>.RebuildErrors =>
        Options.Projections.RebuildErrors;

    IReadOnlyList<AsyncShard<IDocumentSession, IQuerySession>>
        IEventStore<IDocumentSession, IQuerySession>.AllShards() =>
        Options.Projections.AllShards();

    TimeProvider IEventStore<IDocumentSession, IQuerySession>.TimeProvider => Events.TimeProvider;

    // jasperfx#1256: the daemon builds each projection batch through this, so a transient failure (a pool timeout
    // under a load spike) builds the batch again instead of pausing the shard. The daemon's own pipeline, not
    // Options.ResiliencePipeline, because the commands a batch build runs already go through that one.
    ResiliencePipeline IEventStore<IDocumentSession, IQuerySession>.ResiliencePipeline =>
        Options.DaemonResiliencePipeline;

    AutoCreate IEventStore<IDocumentSession, IQuerySession>.AutoCreateSchemaObjects =>
        Options.AutoCreateSchemaObjects;

    Meter IEventStore.Meter => PolecatTracing.Meter;

    ActivitySource IEventStore.ActivitySource => PolecatTracing.ActivitySource;

    string IEventStore.MetricsPrefix => "polecat";

    // #768: the gate jasperfx#537 put on the async daemon's ExtendedProgressionWriter. It reads this
    // flag live on every ShardState publication and drops the publication when it is false, which is
    // the interface default. Polecat never overrode it, so a running Polecat daemon with
    // EnableExtendedProgressionTracking on created the extended columns and then never wrote to them:
    // heartbeat, agent_status, pause_reason, running_on_node and the failure_* columns stayed NULL.
    // The direct WriteExtendedProgressionAsync tests could not see it, because they call the database
    // write themselves. Mirrors Marten's DocumentStore.EventStore.cs.
    bool IEventStore.ExtendedProgressionEnabled => Options.Events.EnableExtendedProgressionTracking;

    DatabaseCardinality IEventStore.DatabaseCardinality =>
        Options.Tenancy?.Cardinality ?? DatabaseCardinality.Single;

    /// <summary>
    ///     jasperfx#1282 (#1130, marten#6152): every aggregate type this store knows, each once. Read alongside
    ///     <see cref="IEventDatabase.FetchAggregateStreamStatsAsync" />, which reports the types found on stored
    ///     streams, including types started with no projection registered for them.
    /// </summary>
    IReadOnlyList<Type> IEventStore.RegisteredAggregateTypes() =>
        Options.Projections.AllAggregateTypes()
            .Concat(Options.Projections.AggregateTypesRegisteredAfterBuild())
            .Distinct()
            .ToList();

    /// <summary>
    ///     jasperfx#1575: the definition of every registered projection, inline and async, for
    ///     <c>projections fingerprint</c>. The interface default reads the async shards alone, so it leaves the inline
    ///     projections out. This reads types and assembly attributes only and never opens the database.
    /// </summary>
    IReadOnlyList<JasperFx.Events.Projections.Definitions.ProjectionDefinition> IEventStore.ProjectionDefinitions() =>
        Options.Projections.ProjectionDefinitions();

    /// <summary>
    ///     jasperfx#914 — true when this store has an event store: any registered event type, or any
    ///     projection or subscription (Marten's <c>EventGraph.IsActive</c>, which Polecat had no twin of).
    ///     Computed on every read, never cached: an event type registered lazily on first append makes a
    ///     store that started document-only active.
    /// </summary>
    bool IEventStore.HasEventStore => Events.AllKnownEventTypes().Count > 0 || Options.Projections.IsActive();

    bool IEventStore.HasMultipleTenants =>
        Options.Events.TenancyStyle == TenancyStyle.Conjoined
        || Options.Tenancy?.Cardinality == DatabaseCardinality.StaticMultiple;

    /// <summary>
    ///     #697 — does this store run one projection agent PER TENANT rather than one store-global
    ///     agent per shard? True exactly when events are sequenced per tenant, because that is what
    ///     makes a single store-global agent unable to represent the store: under
    ///     <c>UseTenantPartitionedEvents</c> each tenant has its own seq_id space, so there is no one
    ///     ordering for a single agent to follow. Mirrors Marten's answer.
    /// </summary>
    /// <remarks>
    ///     The interface default is <c>false</c>, and false is not a harmless "not supported" here —
    ///     it is the answer that makes everything downstream fan out store-globally. Wolverine's
    ///     <c>EventStoreAgents.SupportedAgentsAsync</c> and JasperFx's
    ///     <c>PerTenantShardExpansion</c> both gate on this property, so while it read false a
    ///     tenant-partitioned store started exactly one agent for the whole store and every tenant's
    ///     projections silently never advanced.
    ///     <para>
    ///         Distinct from <see cref="IEventStore.HasMultipleTenants" /> just above, which is true
    ///         for any conjoined or database-per-tenant store. Conjoined WITHOUT per-tenant event
    ///         sequencing keeps one global seq_id, and there a single agent is correct.
    ///     </para>
    /// </remarks>
    bool IEventStore.DistributesAgentsPerTenant => Events.UseTenantPartitionedEvents;

    // Vary the identity Name by the logical store name so multiple Polecat stores (primary + ancillary)
    // are distinguishable — mirrors Marten's `new(Options.StoreName.ToLowerInvariant(), "marten")`. The
    // Type stays the provider ("SqlServer"). See polecat#207.
    EventStoreIdentity IEventStore.Identity => new(Options.StoreName.ToLowerInvariant(), "SqlServer");

    // jasperfx#420 / marten#4710 companion: the resolved per-database rebuild concurrency cap read
    // by the CLI rebuild path (ProjectionHost.TryRebuildShardsAsync). Explicit configuration on
    // StoreOptions.DaemonSettings wins; otherwise derive max(1, MaxPoolSize / 8) from the SqlClient
    // connection pool so a wide store cannot exhaust the pool during a rebuild while leaving
    // headroom for application traffic. Falls back to null (the historical unbounded fan-out)
    // when no pool signal is reachable.
    int? IEventStore.MaxConcurrentRebuildsPerDatabase
    {
        get
        {
            if (Options.DaemonSettings.MaxConcurrentRebuildsPerDatabase.HasValue)
            {
                var configured = Options.DaemonSettings.MaxConcurrentRebuildsPerDatabase.Value;
                return configured > 0 ? configured : null;
            }

            try
            {
                using var connection = Database.CreateStorageConnection();
                var poolSize = new SqlConnectionStringBuilder(connection.ConnectionString).MaxPoolSize;
                return Math.Max(1, poolSize / 8);
            }
            catch (Exception)
            {
                return null;
            }
        }
    }

    // polecat#320: Subject identifies the *store*, not the database backing it. Returning the database
    // URI collapsed a primary store and an ancillary store on the same database (the default layout —
    // schemas apart, one DB) onto an identical Subject, so monitoring tools keying per-store state by
    // Subject (CritterWatch's EventProgressionPoller) merged their shard states and clobbered each
    // other's high-water marks. Mirrors Marten's `marten://main` / `marten://{storename}`. The database
    // identity keeps its own surfaces (Database.DatabaseUri, IEventDatabase.Identifier).
    Uri IEventStore.Subject => new("polecat://" + Options.StoreName.ToLowerInvariant());

    // Store-agnostic accessor for every IEventDatabase backing this store (jasperfx#387).
    // Monitoring/tooling (e.g. CritterWatch) resolves IEventStore from DI and enumerates the
    // databases through this member rather than referencing concrete store types. The tenancy
    // accessor is synchronous and PolecatDatabase implements IEventDatabase, so we project and
    // wrap in a completed ValueTask — mirroring the ProjectionCoordinator's IProjectionDatabase cast.
    ValueTask<IReadOnlyList<IEventDatabase>> IEventStore.AllDatabases() =>
        ValueTask.FromResult<IReadOnlyList<IEventDatabase>>(
            Options.Tenancy?.AllDatabases().Cast<IEventDatabase>().ToList() ?? []);

    // #764 / jasperfx#1005: JasperFx's default only answers for a single-database store, so a
    // database-per-tenant store left Bobcat's AfterAsyncDaemonsCatchUpAsync(tenantId) and Wolverine's
    // correlation query waiting on, and querying, every tenant's database. The tenancy is the one
    // component that knows the answer; it looks the tenant up without creating anything, and null
    // (an unknown tenant) still sends the caller back to AllDatabases().
    async ValueTask<IEventDatabase?> IEventStore.FindDatabaseForTenantAsync(string tenantId, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(tenantId);

        if (Options.Tenancy is null) return null;
        return await Options.Tenancy.FindDatabaseAsync(tenantId, token).ConfigureAwait(false);
    }

    Type IEventStore<IDocumentSession, IQuerySession>.IdentityTypeForProjectedType(Type aggregateType) =>
        Events.StreamIdentity == StreamIdentity.AsGuid ? typeof(Guid) : typeof(string);

    // #514: bind the session to the database the daemon resolved rather than routing its tenant id
    // back through the tenancy. Under database-per-tenant the two are different coordinates — the
    // events being replayed carry "*DEFAULT*", which no tenancy entry maps to — so the old
    // tenant-only routing threw UnknownTenantIdException and no shard could start at all. Mirrors
    // Marten's LightweightSession(SessionOptions.ForDatabase(database)).
    IDocumentSession IEventStore<IDocumentSession, IQuerySession>.OpenSession(IEventDatabase database) =>
        LightweightSession(SessionOptions.ForDatabase((PolecatDatabase)database));

    IDocumentSession IEventStore<IDocumentSession, IQuerySession>.OpenSession(IEventDatabase database,
        string tenantId) =>
        LightweightSession(SessionOptions.ForDatabase(tenantId, (PolecatDatabase)database));

    ErrorHandlingOptions IEventStore<IDocumentSession, IQuerySession>.ErrorHandlingOptions(
        ShardExecutionMode mode) =>
        mode == ShardExecutionMode.Rebuild
            ? Options.Projections.RebuildErrors
            : Options.Projections.Errors;

    IEventLoader IEventStore<IDocumentSession, IQuerySession>.BuildEventLoader(
        IEventDatabase database, ILogger loggerFactory, EventFilterable filtering,
        AsyncOptions shardOptions)
        => BuildEventLoaderInternal(database, filtering, shardName: null);

    // #163 Phase 2 — the 5-arg overload (jasperfx#407 Phase 2c) threads the ShardName, and thus the
    // tenant, into loader construction. The base daemon composes a per-tenant rebuild shard
    // (ShardName.TenantId != null) under per-tenant partitioning, so the loader can bound the scan to
    // that single tenant. When the flag is off (or the shard has no tenant) the load stays store-global.
    IEventLoader IEventStore<IDocumentSession, IQuerySession>.BuildEventLoader(
        IEventDatabase database, ILogger loggerFactory, EventFilterable filtering,
        AsyncOptions shardOptions, ShardName shardName)
        => BuildEventLoaderInternal(database, filtering, shardName);

    private IEventLoader BuildEventLoaderInternal(
        IEventDatabase database, EventFilterable filtering, ShardName? shardName)
    {
        var connStr = database is PolecatDatabase pdb ? pdb.ConnectionString : Options.ConnectionString;

        var tenantFilter = (shardName?.TenantId != null && Events.UseTenantPartitionedEvents)
            ? shardName.TenantId
            : null;

        // The bare PolecatEventLoader is wrapped by the lifted ResilientEventLoader
        // (jasperfx#329), which runs it through Options.ResiliencePipeline and reports
        // loading metrics via EventRequest.Metrics.TrackLoading() — parity Polecat
        // lacked when it inlined the Polly call inside the loader.
        var inner = new PolecatEventLoader(Events, Options, connStr, filtering, tenantFilter);
        return new ResilientEventLoader(Options.ResiliencePipeline, inner, database);
    }

    async ValueTask<IProjectionBatch<IDocumentSession, IQuerySession>>
        IEventStore<IDocumentSession, IQuerySession>.StartProjectionBatchAsync(
            EventRange range, IEventDatabase database, ShardExecutionMode mode,
            AsyncOptions projectionOptions, CancellationToken token)
    {
        var batch = new PolecatProjectionBatch(this, Events, (PolecatDatabase)database, mode);
        await batch.RecordProgress(range).ConfigureAwait(false);

        // #259: when rebuilding a snapshot whose aggregate has a [NaturalKey], re-emit the natural-key
        // upserts for this page's events. NaturalKeyProjection.ApplyAsync drives off newly-appended
        // StreamActions on the inline path and never fires during rebuild — without this hook the
        // pc_natural_key_X table stays empty after teardown. Routing each tenant's upserts through
        // batch.SessionForTenant lands them on a session whose work-tracker flushes inside this batch's
        // transaction, alongside the rebuilt snapshots.
        if (mode == ShardExecutionMode.Rebuild && range.Events.Any())
        {
            var naturalKeySource = Options.Projections.All
                .FirstOrDefault(s => string.Equals(s.Name, range.ShardName.Name, StringComparison.OrdinalIgnoreCase))
                as JasperFx.Events.Aggregation.IAggregateProjection;

            if (naturalKeySource?.NaturalKeyDefinition != null)
            {
                var naturalKeyProjection = new Events.Projections.NaturalKeyProjection(
                    naturalKeySource.NaturalKeyDefinition!, Events);

                foreach (var byTenant in range.Events.GroupBy(e => e.TenantId ?? JasperFx.StorageConstants.DefaultTenantId))
                {
                    var ops = batch.SessionForTenant(byTenant.Key);
                    naturalKeyProjection.QueueUpsertsForEvents(ops, byTenant);
                }
            }
        }

        return batch;
    }

    IReadOnlyEventStore IEventStore.OpenReadOnlyEventStore()
    {
        var session = QuerySession();
        return (IReadOnlyEventStore)session.Events;
    }

    /// <summary>
    ///     #678 / jasperfx#885: the tenant-scoped read-only tier. Inherited as a <b>throwing</b> default
    ///     until now, which is a hole rather than a gap on a store that supports tenancy at all.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         What makes it load-bearing is the interaction with
    ///         <see cref="StoreOptions.DefaultTenantUsageEnabled" />. With the default tenant refused, a
    ///         session opened without a tenant is rejected <em>as it is opened</em> — before any scope
    ///         could be applied — so a surface reachable only through a tenant-less opener is not
    ///         reachable at all. That is jasperfx#885 exactly: <see cref="IReadOnlyEventStore" /> was
    ///         unreachable on a tenanted store, not merely inconvenient.
    ///     </para>
    ///     <para>
    ///         A null or empty tenant id means "the default tenant", matching the shared default's own
    ///         branch, so a caller threading an optional tenant through does not have to special-case it.
    ///     </para>
    /// </remarks>
    IReadOnlyEventStore IEventStore.OpenReadOnlyEventStore(string? tenantId)
    {
        var session = string.IsNullOrEmpty(tenantId) ? QuerySession() : QuerySession(tenantId);
        return (IReadOnlyEventStore)session.Events;
    }

    /// <summary>
    ///     jasperfx#1079: every tenant's streams as one queryable, with no tenant predicate and without
    ///     ever opening a default-tenant session.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The session is bound to the store's one database with
    ///         <see cref="SessionOptions.ForDatabase(PolecatDatabase)" /> (<see cref="SessionOptions.AllowAnyTenant" />),
    ///         the same way the async daemon and the explorer reads open theirs, so a conjoined store with
    ///         <see cref="StoreOptions.DefaultTenantUsageEnabled" /> off answers instead of refusing. The
    ///         session's tenant never reaches the SQL: the provider adds no tenant predicate in this mode,
    ///         and each row reports its own <see cref="StreamState.TenantId" />. Single-tenanted events
    ///         read exactly what the tenant-less <c>QueryStreamStates()</c> reads, because every row there
    ///         is the default tenant's.
    ///     </para>
    ///     <para>
    ///         A store with more than one database refuses. An <see cref="IQueryable{T}" /> composed with
    ///         ordering, <c>Skip</c> and <c>Take</c> has no faithful fan-out short of reading every database
    ///         whole and re-applying the query in memory, and answering from one database would read as all
    ///         of them — the failure the contract rules out.
    ///     </para>
    ///     <para>
    ///         Like <see cref="IEventStore.OpenReadOnlyEventStore()" />, the returned queryable holds its
    ///         session for its own lifetime; the session's connection lifetime opens and closes a pooled
    ///         connection per command, so nothing is held between executions.
    ///     </para>
    /// </remarks>
    IQueryable<StreamState> IEventStore.QueryStreamStatesForAllTenants()
    {
        if (!IsSingleDatabase)
        {
            throw new NotSupportedException(
                $"{nameof(IEventStore.QueryStreamStatesForAllTenants)} is not supported on this Polecat store, whose " +
                $"DatabaseCardinality is {Options.Tenancy!.Cardinality}: the streams live in more than one database, " +
                "and answering from one of them would read as every tenant's. Open " +
                $"{nameof(IEventStore.OpenReadOnlyEventStore)}(tenantId) per tenant instead (jasperfx#1079).");
        }

        var session = (Internal.QuerySession)QuerySession(SessionOptions.ForDatabase(SingleDatabase));
        var provider = new Events.Linq.StreamStateLinqQueryProvider(session, Events, tenantId: null, allTenants: true);
        return new Linq.PolecatLinqQueryable<StreamState>(provider);
    }

    /// <summary>
    ///     #572: the UNTYPED compaction entry point, whose whole contract is "resolve the aggregate
    ///     type from stream state" — the only form available to a caller holding a runtime
    ///     <see cref="Type" /> rather than a compile-time <c>T</c>. Polecat had the typed execution
    ///     (<see cref="Events.Protected.PolecatStreamCompacting" />) complete and
    ///     this stubbed out, which left a store that could SELECT the streams a compaction policy
    ///     wants — <c>QueryStreamStates()</c>, jasperfx#740 / #534 — and then act on none of them.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Mirrors Marten's pair on <c>DocumentStore.EventStore</c>: read the stream's
    ///         <see cref="StreamState.AggregateType" />, close the typed overload over it, run it on
    ///         a session this method owns. The one place it does NOT mirror Marten is the commit —
    ///         <c>CompactStreamAsync&lt;T&gt;</c> queues its replace/delete/watermark operations onto
    ///         the session's work tracker and leaves the commit to the caller, which is right for a
    ///         session-level API and wrong for a store-level one. This method opened the session, so
    ///         it saves; without that the whole call is a no-op that reports success.
    ///     </para>
    ///     <para>
    ///         The identity guard runs BEFORE the state read. A mismatched overload would otherwise
    ///         match no row and surface as "stream not found", which points the caller at their data
    ///         instead of at their configuration — the same failure marten#5244 fixed on the typed
    ///         path and that <c>stream_compacting_identity_mismatch_tests</c> pins.
    ///     </para>
    ///     <para>
    ///         Scoped to the default tenant, because <see cref="IEventStore" /> gives this overload
    ///         nowhere to name one — same as Marten. On a conjoined store a stream belonging to some
    ///         other tenant is not visible to the session this opens and is reported as missing; reach
    ///         it through a tenant session and <c>CompactStreamAsync&lt;T&gt;</c> instead.
    ///     </para>
    /// </remarks>
    Task IEventStore.CompactStreamAsync(Guid streamId, CancellationToken token)
    {
        Events.EnsureAsGuidStorage();
        return compactStreamAsync(streamId, null, token);
    }

    /// <inheritdoc cref="IEventStore.CompactStreamAsync(Guid, CancellationToken)" />
    Task IEventStore.CompactStreamAsync(string streamKey, CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrEmpty(streamKey);
        Events.EnsureAsStringStorage();
        return compactStreamAsync(streamKey, null, token);
    }

    /// <summary>
    ///     jasperfx#910 — the untyped compaction run in one tenant's scope: the stream-state read and the
    ///     compaction both run on a session opened for <paramref name="tenantId" />.
    /// </summary>
    /// <remarks>
    ///     The action-side twin of <c>OpenReadOnlyEventStore(tenantId)</c>. A compaction policy selects a
    ///     tenant's streams through that reader, and the tenant-less overload above then read stream state
    ///     in the default tenant — where, as its own remarks say, another tenant's stream "is not visible
    ///     ... and is reported as missing", and which a store with its default tenant disabled refuses
    ///     outright. A null or empty tenant id means the default tenant, matching the reader.
    /// </remarks>
    Task IEventStore.CompactStreamAsync(Guid streamId, string? tenantId, CancellationToken token)
    {
        Events.EnsureAsGuidStorage();
        return compactStreamAsync(streamId, tenantId, token);
    }

    /// <inheritdoc cref="IEventStore.CompactStreamAsync(Guid, string?, CancellationToken)" />
    Task IEventStore.CompactStreamAsync(string streamKey, string? tenantId, CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrEmpty(streamKey);
        Events.EnsureAsStringStorage();
        return compactStreamAsync(streamKey, tenantId, token);
    }

    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Closes CompactStreamAsync<T> over an aggregate type read from pc_streams, which was registered by the projection that wrote the stream and is therefore already rooted.")]
    [UnconditionalSuppressMessage("Trimming", "IL2060:MakeGenericMethod",
        Justification = "See above — the type argument is a registered aggregate type resolved through EventGraph.TryResolveAggregateType.")]
    private async Task compactStreamAsync(object streamIdentity, string? tenantId, CancellationToken token)
    {
        await using var session = (string.IsNullOrEmpty(tenantId) ? LightweightSession() : LightweightSession(tenantId));

        var state = streamIdentity is Guid streamId
            ? await session.Events.FetchStreamStateAsync(streamId, token).ConfigureAwait(false)
            : await session.Events.FetchStreamStateAsync((string)streamIdentity, token).ConfigureAwait(false);

        if (state == null)
        {
            throw new InvalidOperationException(
                $"Cannot compact stream '{streamIdentity}': no such stream in this event store.");
        }

        // TryResolveAggregateType returns null for an alias this deployment does not know, and the
        // column itself is null for a stream started without an aggregate type. Both land here, and
        // the difference matters to the caller: one is a missing registration, the other is a stream
        // that never named a type to resolve.
        if (state.AggregateType == null)
        {
            throw new InvalidOperationException(
                $"Cannot compact stream '{streamIdentity}': the stream has no aggregate type recorded on " +
                $"{Events.StreamsTableName}, or its recorded type is not registered with this store. The untyped " +
                $"{nameof(IEventStore.CompactStreamAsync)} resolves the aggregate from stream state — start the " +
                "stream with StartStream<T>(), or call CompactStreamAsync<T> with the type named explicitly.");
        }

        if (state.AggregateType.IsValueType)
        {
            throw new InvalidOperationException(
                $"Cannot compact stream '{streamIdentity}': aggregate type '{state.AggregateType.FullNameInCode()}' " +
                "is a value type, and stream compacting requires a reference type.");
        }

        var method = CompactStreamMethod(streamIdentity.GetType()).MakeGenericMethod(state.AggregateType);
        await ((Task)method.Invoke(session.Events, [streamIdentity, null])!).ConfigureAwait(false);

        // The typed overload only QUEUES the replace, the deletes and the compaction watermark. This
        // method owns the session, so nothing else is going to commit them.
        await session.SaveChangesAsync(token).ConfigureAwait(false);
    }

    /// <summary>
    ///     The open generic <c>IEventStoreOperations.CompactStreamAsync&lt;T&gt;</c> whose first
    ///     parameter is <paramref name="identityType" />.
    /// </summary>
    /// <remarks>
    ///     Matched by walking the declared methods rather than through
    ///     <c>GetMethod(name, Type[])</c>: overload resolution by parameter type cannot name the
    ///     second parameter of a generic method definition, whose type
    ///     (<c>Action&lt;StreamCompactingRequest&lt;T&gt;&gt;</c>) mentions the very type parameter
    ///     being resolved. The first parameter — Guid or string — separates the two overloads on its
    ///     own.
    /// </remarks>
    private static MethodInfo CompactStreamMethod(Type identityType)
    {
        return typeof(IEventStoreOperations)
                   .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                   .SingleOrDefault(m => m.Name == nameof(IEventStoreOperations.CompactStreamAsync)
                                         && m.IsGenericMethodDefinition
                                         && m.GetParameters() is [var first, _]
                                         && first.ParameterType == identityType)
               ?? throw new InvalidOperationException(
                   $"Could not find {nameof(IEventStoreOperations)}.{nameof(IEventStoreOperations.CompactStreamAsync)}<T>({identityType.Name}, ...).");
    }

    /// <summary>
    ///     #675 — the <see cref="DatabaseUsage" /> half of <c>TryCreateUsage()</c>, delegated to the
    ///     tenancy so the descriptor and <c>IEventStore.AllDatabases()</c> cannot disagree.
    /// </summary>
    /// <remarks>
    ///     Never throws. <c>TryCreateUsage</c> is a diagnostic that monitoring tools (CritterWatch)
    ///     poll on a timer, and a DYNAMIC tenancy describes itself by reading its master table — so
    ///     an unreachable control plane would otherwise turn "describe yourself" into a failed poll
    ///     on an otherwise healthy store. Falling back to the right cardinality with an empty
    ///     database list is honest: it says "this is a multi-database store whose tenant set I could
    ///     not read", where the old hard-coded <c>Single</c> said something false.
    /// </remarks>
    private async ValueTask<DatabaseUsage> DescribeDatabasesAsync(CancellationToken token)
    {
        var tenancy = Options.Tenancy;
        if (tenancy == null)
        {
            return new DatabaseUsage
            {
                Cardinality = DatabaseCardinality.Single,
                MainDatabase = Database.Describe()
            };
        }

        try
        {
            return await tenancy.DescribeDatabasesAsync(token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Swallowed rather than logged: DocumentStore has no logger of its own, and the
            // MaxEventSequence lookup below already treats an unreachable database the same way.
            return new DatabaseUsage { Cardinality = tenancy.Cardinality };
        }
    }

    /// <summary>
    ///     JasperFx/wolverine#5002 — just the database half of <c>TryCreateUsage()</c>, through the same
    ///     never-throwing <see cref="DescribeDatabasesAsync" />. Wolverine asks for it on every leader heartbeat,
    ///     and the full usage also reads the highest event sequence and describes every projection,
    ///     subscription, event type and tag type.
    /// </summary>
    async Task<DatabaseUsage?> IEventStore.TryDescribeDatabasesAsync(CancellationToken token)
    {
        return await DescribeDatabasesAsync(token).ConfigureAwait(false);
    }

    async Task<EventStoreUsage?> IEventStore.TryCreateUsage(CancellationToken token)
    {
        // #649: SubjectUri has to be the STORE's uri, the same value IEventStore.Subject returns,
        // because that is what the daemon stamps on every ShardState.StoreUri. Publishing the
        // DATABASE uri here instead put the descriptor and the shard states in two different
        // spellings of "which store is this" — polecat://main against
        // sqlserver://localhost/master/polecat_trips — with nothing joining them. CritterWatch then
        // read a healthy Polecat service as "total=3, tracked=0", every projection Unknown, and a
        // console-issued eject resolved against nothing. All silent, on a live fleet.
        //
        // The two-argument ctor is what Marten calls and it settles three fields at once, including
        // one Polecat was never setting: DisplayName is DERIVED from the subject uri's host, so a
        // hand-built descriptor left it at its "Main" default and an ancillary store rendered under
        // the default store's label. Subject (the type name) and Version come out identical to the
        // hand-built values; nothing else moves.
        var usage = new EventStoreUsage(((IEventStore)this).Subject, this)
        {
            // #675: ask the TENANCY to describe its databases rather than hand-building a
            // single-database descriptor here. The hard-coded `Cardinality = Single` plus an
            // untouched (empty) Databases collection made a database-per-tenant store describe
            // itself as single-database, while IEventStore.AllDatabases() — reading the same
            // tenancy — returned every tenant. Wolverine's EventStoreAgents enumerates
            // event-subscription agents from Database.Databases and falls back to MainDatabase, so
            // every tenant database's async projections collapsed onto the main database and
            // nothing scheduled them. The two surfaces now read from one place, which is what
            // stops them drifting apart again.
            Database = await DescribeDatabasesAsync(token).ConfigureAwait(false)
        };

        // Event store configuration properties
        usage.AddValue(nameof(Options.Events.StreamIdentity), Options.Events.StreamIdentity);
        usage.AddValue(nameof(Options.Events.TenancyStyle), Options.Events.TenancyStyle);
        usage.AddValue(nameof(Options.Events.EnableExtendedProgressionTracking), Options.Events.EnableExtendedProgressionTracking);
        usage.AddValue(nameof(Options.Events.EnableCorrelationId), Options.Events.EnableCorrelationId);
        usage.AddValue(nameof(Options.Events.EnableCausationId), Options.Events.EnableCausationId);
        usage.AddValue(nameof(Options.Events.EnableHeaders), Options.Events.EnableHeaders);
        usage.AddValue(nameof(Options.Events.EnableUserName), Options.Events.EnableUserName);
        if (Options.Events.DatabaseSchemaName != null)
        {
            usage.AddValue(nameof(Options.Events.DatabaseSchemaName), Options.Events.DatabaseSchemaName);
        }

        // Daemon settings child
        var daemon = new OptionsDescription { Subject = "Polecat.DaemonSettings" };
        daemon.AddValue(nameof(Options.DaemonSettings.AsyncMode), Options.DaemonSettings.AsyncMode);
        daemon.AddValue(nameof(Options.DaemonSettings.HealthCheckPollingTime), Options.DaemonSettings.HealthCheckPollingTime);
        daemon.AddValue(nameof(Options.DaemonSettings.LeadershipPollingTime), Options.DaemonSettings.LeadershipPollingTime);
        daemon.AddValue(nameof(Options.DaemonSettings.StaleSequenceThreshold), Options.DaemonSettings.StaleSequenceThreshold);
        daemon.AddValue(nameof(Options.DaemonSettings.SlowPollingTime), Options.DaemonSettings.SlowPollingTime);
        daemon.AddValue(nameof(Options.DaemonSettings.FastPollingTime), Options.DaemonSettings.FastPollingTime);
        daemon.AddValue(nameof(Options.DaemonSettings.AgentPauseTime), Options.DaemonSettings.AgentPauseTime);
        daemon.AddValue(nameof(Options.DaemonSettings.DaemonLockId), Options.DaemonSettings.DaemonLockId);
        usage.Children["DaemonSettings"] = daemon;

        // jasperfx#434: surface the effective rebuild cap so monitoring tools (CritterWatch#309's
        // rebuild dispatcher) can size their orchestration off the wire.
        usage.MaxConcurrentRebuildsPerDatabase = ((IEventStore)this).MaxConcurrentRebuildsPerDatabase;

        // OpenTelemetry child
        var otel = new OptionsDescription { Subject = "Polecat.OpenTelemetryOptions" };
        otel.AddValue(nameof(Options.OpenTelemetry.TrackConnections), Options.OpenTelemetry.TrackConnections);
        otel.AddValue(nameof(Options.OpenTelemetry.EventCountersEnabled), Options.OpenTelemetry.EventCountersEnabled);
        usage.Children["OpenTelemetry"] = otel;

        // Schema child — event-store table locations resolved through the lifted
        // IDocumentSchemaResolver (jasperfx#333), the cross-store schema-diagnostics surface.
        var schema = new OptionsDescription { Subject = "Polecat.Schema" };
        schema.AddValue(nameof(Options.SchemaResolver.DatabaseSchemaName), Options.SchemaResolver.DatabaseSchemaName);
        schema.AddValue("Events", Options.SchemaResolver.ForEvents());
        schema.AddValue("Streams", Options.SchemaResolver.ForStreams());
        schema.AddValue("EventProgression", Options.SchemaResolver.ForEventProgression());
        usage.Children["Schema"] = schema;

        // HiloSettings child
        var hilo = new OptionsDescription { Subject = "Polecat.HiloSettings" };
        hilo.AddValue(nameof(Options.HiloSequenceDefaults.MaxLo), Options.HiloSequenceDefaults.MaxLo);
        hilo.AddValue(nameof(Options.HiloSequenceDefaults.SequenceName), Options.HiloSequenceDefaults.SequenceName ?? "default");
        hilo.AddValue(nameof(Options.HiloSequenceDefaults.MaxAdvanceToNextHiAttempts), Options.HiloSequenceDefaults.MaxAdvanceToNextHiAttempts);
        usage.Children["HiloSequenceDefaults"] = hilo;

        // JasperFx/ProductSupport#3 — surface the async-daemon error-handling
        // policy on the wire so monitoring tools (CritterWatch) can render the
        // right "shard halts on error" vs "view related dead letters" affordance.
        // Mirror of the Marten companion so the descriptor is populated identically
        // regardless of which store backs the monitored service.
        // marten#6003 / #1053: with the error actions (Pause, Skip, Park) and the parking cap
        usage.ProjectionErrors = ProjectionErrorHandlingDescriptor.For(Options.Projections.Errors);
        usage.ProjectionRebuildErrors = ProjectionErrorHandlingDescriptor.For(Options.Projections.RebuildErrors);

        // DCB tag-type registrations — first-class typed list mirroring
        // Marten's plumbing. Polecat doesn't expose a GlobalAggregates surface
        // yet; that list stays empty until the equivalent lands.
        foreach (var registration in Options.EventGraph.TagTypes)
        {
            // jasperfx#1419: the shared factory fills every field, IsStreamIdentity included
            usage.TagTypes.Add(JasperFx.Events.Descriptors.TagTypeDescriptor.For(registration));

            usage.DcbTagTypes.Add(new DcbTagDescriptor(
                Name: registration.TagType.Name,
                SimpleType: registration.SimpleType.FullName ?? registration.SimpleType.Name,
                TagType: TypeDescriptor.For(registration.TagType),
                Description: null!));
        }

        // Event-type registry — populates the explorer's "known event types"
        // panel without forcing operators to crack open assembly metadata.
        //
        // #411: BOTH collections have to be filled. EventStoreUsage carries the event registry
        // twice — Events (List<EventDescriptor>) and RegisteredEventTypes
        // (List<EventTypeDescriptor>) — and Marten populates both. Filling only
        // RegisteredEventTypes left usage.Events empty, which reads to a consumer as "this store
        // has no event types configured" rather than "this store describes them elsewhere".
        foreach (var registered in Options.EventGraph.AllKnownEventTypes())
        {
            usage.Events.Add(new EventDescriptor(
                registered.EventTypeName,
                TypeDescriptor.For(registered.EventType)));

            usage.RegisteredEventTypes.Add(new EventTypeDescriptor(
                EventType: TypeDescriptor.For(registered.EventType),
                Alias: registered.EventTypeName,
                Description: null!));
        }

        // Highest physical seq_id in pc_events — CritterWatch#150 signal 2
        // ("HWM is behind the actual max event sequence") renders the gap
        // between this and the HighWaterMark. Tolerate the lookup failing
        // (e.g. schema not yet created) by leaving null.
        //
        // #675: single-valued, so it is only meaningful on a single-database store. On
        // database-per-tenant it used to report the SEED database's max — one arbitrary tenant's
        // number presented as the store's — which is worse than reporting nothing. Marten gates it
        // the same way and for the same reason.
        if (((IEventStore)this).DatabaseCardinality == DatabaseCardinality.Single)
        {
            try
            {
                usage.MaxEventSequence = await Options.ResiliencePipeline.ExecuteAsync(static async (state, ct) =>
                {
                    var (connections, eventsTable) = state;
                    await using var conn = connections.Create();
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    await using var cmd = conn.CreateCommand();
                    cmd.CommandText = $"SELECT MAX(seq_id) FROM {eventsTable};";
                    var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                    return result is null or DBNull ? (long?)null : (long?)Convert.ToInt64(result);
                }, (Options.ConnectionSourceFor(Database.ConnectionString), Events.EventsTableName), token).ConfigureAwait(false);
            }
            catch
            {
                usage.MaxEventSequence = null;
            }
        }

        // jasperfx#475 — advertise which event/stream metadata Polecat captures so
        // store-aware consumers (CritterWatch) gate query facets by what is actually
        // persisted. The event flags are opt-in columns mapping straight off the
        // event options (UserName landed in polecat#237); stream facets are universal
        // in Polecat and keep the EventMetadataCapabilities defaults of true.
        usage.EventMetadata = new EventMetadataCapabilities
        {
            StoreType = "Polecat",
            CorrelationId = Options.Events.EnableCorrelationId,
            CausationId = Options.Events.EnableCausationId,
            Headers = Options.Events.EnableHeaders,
            UserName = Options.Events.EnableUserName
        };

        Options.Projections.Describe(usage, this);
        return usage;
    }

    public async ValueTask<IProjectionDaemon> BuildProjectionDaemonAsync(
        string? tenantIdOrDatabaseIdentifier = null,
        ILogger? logger = null)
    {
        logger ??= DefaultDaemonLogger();

        // #514: with the default tenant disabled (which configuring a database-per-tenant tenancy
        // does), building a daemon with no tenant has no coherent answer. Marten asserts the same
        // thing in BuildProjectionDaemonAsync before resolving a database.
        AssertTenantOrDatabaseIdentifierIsValid(tenantIdOrDatabaseIdentifier);

        // Resolve the right database — tenant-specific or default
        PolecatDatabase db;
        if (tenantIdOrDatabaseIdentifier != null && Options.Tenancy is not DefaultTenancy)
        {
            db = await findDaemonDatabaseAsync(Options.Tenancy!, tenantIdOrDatabaseIdentifier).ConfigureAwait(false);
        }
        else
        {
            db = Database;
        }

        return await buildProjectionDaemonAsync(db, logger).ConfigureAwait(false);
    }

    /// <summary>
    ///     The database a daemon is built for: <paramref name="tenantIdOrDatabaseIdentifier" /> as a tenant id first,
    ///     then as a database's <see cref="PolecatDatabase.Identifier" />.
    /// </summary>
    /// <remarks>
    ///     #1152: JasperFx's <c>projections</c> command resolves <c>--tenant</c> to the database that holds the tenant,
    ///     and hands this method that database's identifier, <c>Polecat_{tenantId}</c>, not the tenant id. Read only as a
    ///     tenant id, it named a tenant that does not exist, so <c>projections rebuild -t {tenant}</c> and
    ///     <c>projections run -t {tenant}</c> failed on every database-per-tenant store. Marten's
    ///     <c>FindOrCreateDatabase</c> takes either, which is what the parameter's name promises.
    ///     <para>
    ///     Neither lookup registers or provisions anything. A value that is neither still goes to
    ///     <see cref="ITenancy.GetDatabase" />, which refuses it as it always has.
    ///     </para>
    /// </remarks>
    private static async ValueTask<PolecatDatabase> findDaemonDatabaseAsync(ITenancy tenancy,
        string tenantIdOrDatabaseIdentifier)
    {
        var byTenant = await tenancy.FindDatabaseAsync(tenantIdOrDatabaseIdentifier).ConfigureAwait(false);
        if (byTenant != null) return byTenant;

        var databases = await tenancy.BuildDatabasesAsync().ConfigureAwait(false);
        var byIdentifier = databases.FirstOrDefault(x =>
            string.Equals(x.Identifier, tenantIdOrDatabaseIdentifier, StringComparison.OrdinalIgnoreCase));

        return byIdentifier ?? tenancy.GetDatabase(tenantIdOrDatabaseIdentifier);
    }

    private async ValueTask<IProjectionDaemon> buildProjectionDaemonAsync(PolecatDatabase db, ILogger logger)
    {
        await db.EnsureStorageExistsAsync(typeof(IEvent), CancellationToken.None).ConfigureAwait(false);

        // #847: the detector shares the daemon's logger. It used to get a LoggerFactory of its own with no
        // providers, so "Skipping stale gap", the only trace a skip leaves, went nowhere on this path.
        var detector = new PolecatHighWaterDetector(Events, db.Connections,
            Options.DaemonSettings, logger, Options.ResiliencePipeline,
            new LateEventRecovery(this, db, logger));

        return new PolecatProjectionDaemon(this, db, logger, detector);
    }

    // #871 item 4: this used to ignore the id and build the default daemon, which a database-per-tenant
    // store refuses, so Wolverine's agent family could run nothing on one. Mirrors Marten: the one database
    // answers for a single-database store, and a database the tenancy doesn't have is refused.
    //
    // #1109: Wolverine-managed projection distribution builds every daemon through this seam, which has no
    // logger parameter. It used to hand the daemon NullLogger, so the daemon and every agent on it logged
    // nothing: no identity access line, no parked identity, no ParkedLimitReachedException.
    async ValueTask<IProjectionDaemon> IEventStore.BuildProjectionDaemonAsync(DatabaseId id)
    {
        var logger = DefaultDaemonLogger();

        if (IsSingleDatabase)
        {
            return await buildProjectionDaemonAsync(SingleDatabase, logger).ConfigureAwait(false);
        }

        var databases = await Options.Tenancy!.BuildDatabasesAsync().ConfigureAwait(false);
        var database = databases.FirstOrDefault(x =>
        {
            var descriptor = x.Describe();
            return new DatabaseId(descriptor.ServerName, descriptor.DatabaseName) == id;
        });

        return database == null
            ? throw new ArgumentOutOfRangeException(nameof(id), $"Requested database {id.Identity} cannot be found")
            : await buildProjectionDaemonAsync(database, logger).ConfigureAwait(false);
    }

    /// <summary>
    ///     The logger a daemon gets when its caller passes none: one from the host's <see cref="ILoggerFactory" />
    ///     when <c>AddPolecat</c> registered the store, otherwise <see cref="NullLogger" />. Marten does the same
    ///     from its <c>StoreOptions.LogFactory</c> (#1109).
    /// </summary>
    internal ILogger DefaultDaemonLogger()
        => (ILogger?)Options.LogFactory?.CreateLogger<PolecatProjectionDaemon>()
           ?? Options.DotNetLogger
           ?? NullLogger.Instance;

    private static string ResolveConnectionString(IEventDatabase database, StoreOptions options)
    {
        return database is PolecatDatabase pdb ? pdb.ConnectionString : options.ConnectionString;
    }

    /// <summary>
    ///     The <see cref="ShardName" />s whose progression rows belong to <paramref name="subscriptionName" />
    ///     — the registered shards of a projection or subscription, matched either by its name or by an
    ///     exact shard identity. Empty when nothing is registered under that name.
    /// </summary>
    /// <remarks>
    ///     polecat#436: this is the enumeration the three progression-delete paths lacked, and the reason
    ///     they fell back on a prefix <c>LIKE</c>. It mirrors Marten's
    ///     <c>DocumentStore.EventStore.RewindSubscriptionProgressAsync</c>/<c>DeleteProjectionProgressAsync</c>,
    ///     which delete <c>agent.Name.Identity</c> per registered shard. Identities are only ever read off
    ///     <see cref="ShardName.Identity" /> — the grammar has versioned and per-tenant forms
    ///     (<c>Name:V2:All:tenant</c>) that string surgery gets wrong.
    /// </remarks>
    private ShardName[] ProgressionShardsFor(string subscriptionName)
    {
        // AllShards() spans async projections AND subscriptions, so this covers both callers of
        // RewindSubscriptionProgressAsync. Matching on Identity as well as Name lets a caller name a
        // single shard without dragging in its siblings.
        var shards = Options.Projections.AllShards()
            .Where(x => string.Equals(x.Name.Name, subscriptionName, StringComparison.OrdinalIgnoreCase)
                        || x.Name.Identity == subscriptionName)
            .Select(x => x.Name)
            .ToArray();

        if (shards.Length > 0)
        {
            return shards;
        }

        // Inline and Live projections are absent from AllShards() (it is async-only), but Polecat still
        // tears their progression down around a rebuild — ask the source itself for its shards.
        if (Options.Projections.TryFindProjection(subscriptionName, out var source))
        {
            return source.Shards().Select(x => x.Name).ToArray();
        }

        return [];
    }

    /// <summary>
    ///     The <c>WHERE</c> predicate + parameters selecting exactly the progression rows owned by
    ///     <paramref name="subscriptionName" />. See <see cref="ProgressionNameFilter" /> for why a bare
    ///     prefix <c>LIKE</c> is never one of the options (polecat#436, twin of marten#5179).
    /// </summary>
    private (string Where, IReadOnlyList<KeyValuePair<string, string>> Parameters) ProgressionFilterFor(
        string subscriptionName)
        => ProgressionNameFilter.For(ProgressionRootsFor(subscriptionName));

    private string[] ProgressionRootsFor(string subscriptionName)
    {
        var shards = ProgressionShardsFor(subscriptionName);

        // Registered → exact identities (plus each one's per-tenant rows, which are not enumerable).
        // Unregistered → the name itself, where only the ':'-anchored, escaped pattern can match; an
        // unknown name has to stay a no-op rather than an error, because teardown/rewind are also run
        // against projections that were removed from the configuration since they last wrote progress.
        return shards.Length > 0
            ? shards.Select(x => x.Identity).Distinct().ToArray()
            : [subscriptionName];
    }

    /// <summary>
    ///     #1118: the shard identities of a composite's members, whose progression rows are their own. Empty for
    ///     anything but a composite. <paramref name="tornDown" /> is the projection followed by the members a rebuild
    ///     tears down (#1147), from <see cref="ProjectionsToTearDownAsync" />.
    /// </summary>
    private static IEnumerable<string> CompositeMemberShardIdentities(
        IReadOnlyList<IProjectionSource<IDocumentSession, IQuerySession>> tornDown)
        => tornDown.Skip(1).SelectMany(x => x.Shards()).Select(x => x.Name.Identity);

    /// <remarks>
    ///     ⚠️ The two branches below must agree on how a progression row is NAMED, and they did not
    ///     until #556. Progression is keyed on <see cref="ShardName.Identity" /> — the versioned,
    ///     per-tenant grammar (<c>Name:V2:All:tenant</c>) — never on the bare subscription name. The
    ///     delete branch had that right through <see cref="ProgressionFilterFor" />; the rewind branch
    ///     wrote a single row under the BARE name instead, which is not a row any agent reads or
    ///     advances. Two things followed, and only the second was visible: the shard's real
    ///     progression row was left untouched at its old position, and the orphan row sat at the
    ///     floor forever, so the database never reported non-stale again.
    ///     <para>
    ///     Delivery still looked correct, which is what made it survive: the daemon restarts the
    ///     agent with an explicit <c>SubscriptionExecutionRequest(sequenceFloor)</c>, so the replay
    ///     happens whatever the row says. Found by
    ///     <c>SubscriptionCompliance.a_rewind_to_a_sequence_floor_replays_only_past_it</c>, whose
    ///     delivery assertions passed and whose non-stale wait timed out.
    ///     </para>
    /// </remarks>
    async Task IEventStore<IDocumentSession, IQuerySession>.RewindSubscriptionProgressAsync(
        IEventDatabase database, string subscriptionName, CancellationToken token, long? sequenceFloor)
    {
        var connStr = ResolveConnectionString(database, Options);
        var filter = ProgressionFilterFor(subscriptionName);

        // The same roots the delete branch matches on, so a rewind rewinds exactly the rows a
        // teardown would have removed.
        var shards = ProgressionShardsFor(subscriptionName);
        var identities = shards.Length > 0
            ? shards.Select(x => x.Identity).Distinct().ToArray()
            : [subscriptionName];

        await Options.ResiliencePipeline.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, progressionTable, names, seqFloor, where, filterParameters, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            if (seqFloor is null or 0)
            {
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"DELETE FROM {progressionTable} WHERE {where};";
                foreach (var parameter in filterParameters)
                {
                    cmd.Parameters.AddKey(parameter.Key, parameter.Value, unicode);
                }

                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            else
            {
                foreach (var name in names)
                {
                    await using var cmd = conn.CreateCommand();
                    // HOLDLOCK: concurrent rewinds of the same shard would otherwise both miss the row
                    // and both insert. See PolecatHighWaterDetector.MarkHighWaterAsync (#500).
                    cmd.CommandText = $"""
                        MERGE {progressionTable} WITH (UPDLOCK, HOLDLOCK) AS target
                        USING (SELECT @name AS name) AS source ON target.name = source.name
                        WHEN MATCHED THEN UPDATE SET last_seq_id = @seq, last_updated = SYSDATETIMEOFFSET()
                        WHEN NOT MATCHED THEN INSERT (name, last_seq_id, last_updated)
                            VALUES (@name, @seq, SYSDATETIMEOFFSET());
                        """;
                    cmd.Parameters.AddKey("@name", name, unicode);
                    cmd.Parameters.AddWithValue("@seq", seqFloor.Value);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }
        }, (Options.ConnectionSourceFor(connStr), Events.ProgressionTableName, identities, sequenceFloor, filter.Where,
            filter.Parameters, Options.Advanced.UseUnicodeKeys), token).ConfigureAwait(false);

        await deleteDeadLettersBeingReplayedAsync((PolecatDatabase)database, subscriptionName, sequenceFloor ?? 0,
            token).ConfigureAwait(false);

        // marten#6003 / #1053: the parks and slice index rows above the floor are written again by the replay
        await ClearParkingForRewindAsync((PolecatDatabase)database, ParkingShardsFor(subscriptionName),
            sequenceFloor ?? 0, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     #847: everything at or above a rewind's floor replays, so a dead letter up there is rewritten if
    ///     the event still fails and is stale if it no longer does. Mirrors the
    ///     <c>DeleteWhere&lt;DeadLetterEvent&gt;</c> in Marten's <c>RewindSubscriptionProgressAsync</c>.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Runs after the progression write rather than beside it in one transaction, which is the one
    ///         difference from Marten. If this fails, the rewind stands and the only cost is a stale row,
    ///         which is today's behaviour. The other order could lose a dead letter for an event that is
    ///         never replayed.
    ///     </para>
    ///     <para>
    ///         Scoped from <see cref="DeadLetterScopeFor" />, not Marten's bare
    ///         <c>ProjectionName == subscriptionName</c>, because the daemon's per-agent paths pass a shard
    ///         identity there, which no <see cref="DeadLetterEvent.ProjectionName" /> equals.
    ///     </para>
    ///     <para>
    ///         A missing table means nothing was ever dead-lettered here (#677), and under
    ///         <see cref="AutoCreate.None" /> nothing would have created one. That cannot fail a rewind.
    ///     </para>
    /// </remarks>
    private async Task deleteDeadLettersBeingReplayedAsync(PolecatDatabase database, string subscriptionName,
        long floor, CancellationToken token)
    {
        var (projectionName, shardKey, tenantId) = DeadLetterScopeFor(subscriptionName);

        await using var session = LightweightSession(SessionOptions.ForDatabase(database));

        if (tenantId != null)
        {
            session.DeleteWhere<DeadLetterEvent>(x => x.ProjectionName == projectionName && x.ShardName == shardKey
                && x.TenantId == tenantId && x.EventSequence >= floor);
        }
        else if (shardKey != null)
        {
            session.DeleteWhere<DeadLetterEvent>(x => x.ProjectionName == projectionName && x.ShardName == shardKey
                && x.EventSequence >= floor);
        }
        else
        {
            session.DeleteWhere<DeadLetterEvent>(x => x.ProjectionName == projectionName
                && x.EventSequence >= floor);
        }

        try
        {
            await session.SaveChangesAsync(token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // Nothing to clear. See the remarks.
        }
    }

    /// <summary>
    ///     Which dead letters a rewind of <paramref name="subscriptionName" /> reaches. A dead letter records
    ///     the parts of a <see cref="ShardName" /> and never its identity, so the name a rewind is handed has
    ///     to be read back into those parts: a registered shard's identity is that shard, a projection's name
    ///     is all of its shards, and anything else may be a per-tenant identity (<c>Name:All:tenant</c>),
    ///     which <see cref="ProgressionShardsFor" /> does not enumerate.
    /// </summary>
    /// <remarks>
    ///     The tenant has to survive. Under per-tenant event partitioning a floor is a position in one
    ///     tenant's own sequence, so the same number in another tenant is a different event.
    /// </remarks>
    private (string ProjectionName, string? ShardKey, string? TenantId) DeadLetterScopeFor(string subscriptionName)
    {
        var shards = ProgressionShardsFor(subscriptionName);

        if (shards.FirstOrDefault(x => x.Identity == subscriptionName) is { } exact)
        {
            return (exact.Name, exact.ShardKey, null);
        }

        if (shards.Length > 0)
        {
            return (shards[0].Name, null, null);
        }

        return ShardName.TryParse(subscriptionName, out var parsed)
            ? (parsed!.Name, parsed.ShardKey, parsed.TenantId)
            : (subscriptionName, null, null);
    }

    async Task IEventStore<IDocumentSession, IQuerySession>.RewindAgentProgressAsync(
        IEventDatabase database, string shardName, CancellationToken token, long sequenceFloor)
    {
        var connStr = ResolveConnectionString(database, Options);
        await Options.ResiliencePipeline.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, progressionTable, name, seqFloor, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            // HOLDLOCK: see the sibling upsert above and #500.
            cmd.CommandText = $"""
                MERGE {progressionTable} WITH (UPDLOCK, HOLDLOCK) AS target
                USING (SELECT @name AS name) AS source ON target.name = source.name
                WHEN MATCHED THEN UPDATE SET last_seq_id = @seq, last_updated = SYSDATETIMEOFFSET()
                WHEN NOT MATCHED THEN INSERT (name, last_seq_id, last_updated)
                    VALUES (@name, @seq, SYSDATETIMEOFFSET());
                """;
            cmd.Parameters.AddKey("@name", name, unicode);
            cmd.Parameters.AddWithValue("@seq", seqFloor);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }, (Options.ConnectionSourceFor(connStr), Events.ProgressionTableName, shardName, sequenceFloor, Options.Advanced.UseUnicodeKeys), token).ConfigureAwait(false);

        // marten#6003 / #1053: as in RewindSubscriptionProgressAsync
        await ClearParkingForRewindAsync((PolecatDatabase)database, ParkingShardsFor(shardName), sequenceFloor, token)
            .ConfigureAwait(false);
    }

    // TeardownExistingProjectionProgressAsync was removed from
    // IEventStore<,> in JasperFx.Events 2.0.0-alpha.13/.14/.15 — it had
    // been [Obsolete] in earlier alphas. Callers now use
    // TeardownExistingProjectionStateAsync (below).
    async Task IEventStore<IDocumentSession, IQuerySession>.TeardownExistingProjectionStateAsync(
        IEventDatabase database, string subscriptionName, CancellationToken token)
    {
        await TeardownProjectionStateAsync(database, subscriptionName, token).ConfigureAwait(false);
    }

    async Task IEventStore<IDocumentSession, IQuerySession>.DeleteProjectionProgressAsync(
        IEventDatabase database, string subscriptionName, CancellationToken token)
    {
        var connStr = ResolveConnectionString(database, Options);
        var filter = ProgressionFilterFor(subscriptionName);
        await Options.ResiliencePipeline.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, progressionTable, where, filterParameters, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"DELETE FROM {progressionTable} WHERE {where};";
            foreach (var parameter in filterParameters)
            {
                cmd.Parameters.AddKey(parameter.Key, parameter.Value, unicode);
            }

            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }, (Options.ConnectionSourceFor(connStr), Events.ProgressionTableName, filter.Where, filter.Parameters, Options.Advanced.UseUnicodeKeys), token)
            .AsTask().TranslatingCancellation("Deleting projection progress", token).ConfigureAwait(false);
    }

    // #163 Phase 2 — per-tenant rebuild teardown (jasperfx#407 Phase 2b). A non-null tenantId scopes the
    // reset to a single tenant: delete only that tenant's projection-progress rows (the composed
    // {Proj}:{ShardKey}:{tenant} identities) and DELETE the projection's doc rows WHERE tenant_id =
    // tenant, instead of the store-global TRUNCATE. A null tenantId delegates to the store-global path.
    async Task IEventStore<IDocumentSession, IQuerySession>.DeleteProjectionProgressAsync(
        IEventDatabase database, string subscriptionName, string? tenantId, CancellationToken token)
    {
        if (tenantId == null)
        {
            await ((IEventStore<IDocumentSession, IQuerySession>)this)
                .DeleteProjectionProgressAsync(database, subscriptionName, token).ConfigureAwait(false);
            return;
        }

        var connStr = ResolveConnectionString(database, Options);

        var publishedTableNames = Array.Empty<string>();
        var shardIdentities = Array.Empty<string>();
        if (Options.Projections.TryFindProjection(subscriptionName, out var source))
        {
            // #439: same collection as the store-global twin, so a composite's members and the
            // composite's own declared clean-ups are both honoured here too. #1147: and the same
            // members kept, compared on this tenant's rows.
            var tornDown = await ProjectionsToTearDownAsync(source, database, tenantId, token).ConfigureAwait(false);
            publishedTableNames = TeardownTargetsFor(source, tornDown);

            // The exact per-tenant progression rows to delete: each shard's identity composed for
            // this tenant (carries the trailing :tenantId). #1118: a composite's members' rows too, as in Marten,
            // or the rebuild's first batch finds them past 0.
            shardIdentities = tornDown
                .SelectMany(x => x.Shards())
                .Select(s => s.Name.ForTenant(tenantId).Identity)
                .Distinct()
                .ToArray();
        }

        try
        {
            await Options.ResiliencePipeline.ExecuteAsync(static async (state, ct) =>
            {
                var (connections, progressionTable, identities, tableNames, tenant, isConjoined, unicode) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                // #180: do the whole tenant teardown in one transaction so a cancellation can only leave
                // it fully applied or fully rolled back — never a half-reset (progression deleted but
                // docs kept, or vice versa). pc_event_progression therefore stays consistent on cancel.
                await using var tx = (await SqlTransactionRequests.BeginAsync(conn, ct).ConfigureAwait(false));

                // #1271: the documents first, then the progression rows, the order a projection batch takes its locks
                // in (its MERGEs into the document table, then its progression MERGE). In the other order, under load,
                // this transaction held a progression row while its DELETE waited on a key-range lock another tenant's
                // batch held on the document table, and that batch's progression MERGE waited on this transaction: a
                // deadlock SQL Server ended by killing one of them.
                foreach (var tableName in tableNames)
                {
                    await using var delDocs = conn.CreateCommand();
                    delDocs.Transaction = tx;
                    // The projection's doc table is created lazily on first write, so on a first-ever
                    // rebuild it may not exist yet — guard the tenant-scoped delete accordingly.
                    // #234: single-tenant projection tables have no tenant_id column, so the delete
                    // is unscoped there (only the default tenant's rows exist).
                    // #390: the same name occupies a string-literal position (OBJECT_ID) and a bare
                    // identifier position, which take different escaping.
                    var exists = $"IF OBJECT_ID({SqlEscaping.Literal(tableName)}, 'U') IS NOT NULL";
                    delDocs.CommandText = isConjoined
                        ? $"{exists} DELETE FROM {tableName} WHERE tenant_id = @tenant;"
                        : $"{exists} DELETE FROM {tableName};";
                    if (isConjoined) delDocs.Parameters.AddKey("@tenant", tenant, unicode);
                    await delDocs.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                foreach (var identity in identities)
                {
                    await using var delProg = conn.CreateCommand();
                    delProg.Transaction = tx;
                    delProg.CommandText = $"DELETE FROM {progressionTable} WHERE name = @id;";
                    delProg.Parameters.AddKey("@id", identity, unicode);
                    await delProg.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await SqlTransactionRequests.CommitAsync(tx, ct).ConfigureAwait(false);
            }, (Options.ConnectionSourceFor(connStr), Events.ProgressionTableName, shardIdentities, publishedTableNames, tenantId,
                Options.Events.TenancyStyle == TenancyStyle.Conjoined, Options.Advanced.UseUnicodeKeys), token).ConfigureAwait(false);
        }
        catch (Exception ex) when (token.IsCancellationRequested && ex is not OperationCanceledException)
        {
            // SqlClient surfaces a cancelled command as a raw SqlException ("Operation cancelled by
            // user" / "a severe error occurred"); translate it so a cancelled rebuild reports clean
            // cancellation. The transaction above has already rolled back, leaving state consistent.
            throw new OperationCanceledException("Per-tenant projection teardown was cancelled.", ex, token);
        }

        // #871 item 1, as in the store-global teardown. A shard identity carries the tenant, so this
        // leaves every other tenant's dead letters alone. Translated like the teardown above (#896): a
        // cancel that lands in this delete's batch comes out of SqlBatch as an ArgumentOutOfRangeException.
        foreach (var identity in shardIdentities)
        {
            await deleteDeadLettersBeingReplayedAsync((PolecatDatabase)database, identity, 0, token)
                .TranslatingCancellation("Per-tenant projection teardown", token).ConfigureAwait(false);
        }

        // marten#6003 / #1053: the tenant's parks and slice index rows, as the store-global teardown clears them all
        await ClearParkingForTeardownAsync((PolecatDatabase)database, subscriptionName, tenantId, token)
            .TranslatingCancellation("Per-tenant projection teardown", token).ConfigureAwait(false);
    }

    // ISubscriptionRunner<ISubscription>
    async Task ISubscriptionRunner<ISubscription>.ExecuteAsync(
        ISubscription subscription, IEventDatabase database, EventRange range,
        ShardExecutionMode mode, CancellationToken token)
    {
        var polecatDatabase = (PolecatDatabase)database;

        // #867: disposed after the session below, and it has to be disposed at all now that any
        // transaction participant the subscription enlists belongs to the batch.
        await using var batch = new PolecatProjectionBatch(this, Events, polecatDatabase, mode);
        await batch.RecordProgress(range).ConfigureAwait(false);

        // Create a session the subscription can use for reads/writes, and register it with the
        // batch so its pending operations are included in the batch's transaction. #514: bound to
        // the database this subscription is running against — routing the default tenant through
        // the tenancy reaches no database at all under database-per-tenant tenancy.
        await using var session = LightweightSession(SessionOptions.ForDatabase(polecatDatabase));
        batch.AdoptSession(session);
        var listener = await subscription.ProcessEventsAsync(range, range.Agent, session, token).ConfigureAwait(false);

        await batch.ExecuteAsync(token).ConfigureAwait(false);

        // Invoke post-commit listener if provided
        if (listener is not NullChangeListener)
        {
            await listener.AfterCommitAsync(session, batch.Commit!, token).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Every table a rebuild of <paramref name="source" /> must empty first: the document tables of
    ///     the types it publishes, the <c>pc_natural_key_X</c> lookup of a <c>[NaturalKey]</c> aggregate,
    ///     and whatever it declared through <c>AsyncOptions.CleanUps</c>.
    /// </summary>
    /// <remarks>
    ///     #439 / marten#5175: a composite is torn down by walking its MEMBERS as well as itself. The
    ///     parent's <c>PublishedTypes()</c> already fans out to the members, but each member carries its
    ///     own <c>AsyncOptions</c>, and those are where a flat-table or view-type member declares the
    ///     table it writes — a composite whose member declared
    ///     <c>DeleteDataInTableOnTeardown</c> had that table left untouched while its progression row was
    ///     deleted anyway, so the rebuild restarted at sequence zero and replayed onto the previous
    ///     run's rows. The parent goes through the same collection rather than only having its
    ///     progression dropped, so <c>composite.Options.DeleteViewTypeOnTeardown&lt;T&gt;()</c> and
    ///     <c>TeardownDataOnRebuild = false</c> stop being silent no-ops on it.
    /// </remarks>
    private string[] TeardownTargetsFor(IProjectionSource<IDocumentSession, IQuerySession> source,
        IReadOnlyList<IProjectionSource<IDocumentSession, IQuerySession>> tornDown)
    {
        var tables = new List<string>();

        // #1147: a kept member's documents stay exactly as they are. The composite's own PublishedTypes() fans out to
        // every member, kept or not, so its kept members' types are left out of it too. A type a torn-down member
        // also publishes is still torn down.
        var keptTypes = WithCompositeMembers(source).Skip(1).Except(tornDown)
            .SelectMany(x => x.PublishedTypes())
            .Except(tornDown.Skip(1).SelectMany(x => x.PublishedTypes()))
            .ToHashSet();

        foreach (var projection in tornDown)
        {
            CollectTeardownTargets(projection, tables, keptTypes);
        }

        return tables.Distinct().ToArray();
    }

    /// <summary>
    ///     #1147 (jasperfx#684): <paramref name="source" /> and the members of it a rebuild tears down. That's every
    ///     member, unless <paramref name="source" /> is a composite with <c>KeepUnchangedMembers</c> on. Then JasperFx
    ///     leaves out each member whose own progression row is ahead of the composite's: it kept its version through
    ///     a bump of the composite's, and the replay skips it up to that row, so its documents and its row have to
    ///     stay exactly as they are. Asked before any progression row is deleted, because the answer reads them.
    /// </summary>
    private static async Task<IReadOnlyList<IProjectionSource<IDocumentSession, IQuerySession>>> ProjectionsToTearDownAsync(
        IProjectionSource<IDocumentSession, IQuerySession> source, IEventDatabase database, string? tenantId,
        CancellationToken token)
    {
        if (source is not JasperFx.Events.Projections.Composite.CompositeProjection<IDocumentSession, IQuerySession>
            composite)
        {
            return [source];
        }

        // The composite's shard name carries the tenant of a per-tenant rebuild, so the rows compared are that
        // tenant's. Null is the store-global name the composite registers.
        var parent = tenantId == null
            ? null
            : ShardName.Compose(composite.Name, tenantId: tenantId, version: composite.Version);

        var members = await composite.MembersToTearDownAsync(database, parent, token).ConfigureAwait(false);
        return [source, ..members];
    }

    /// <summary>
    ///     <paramref name="source" /> followed by every projection registered inside it when it is a
    ///     composite. Not recursive: a composite cannot contain a composite.
    /// </summary>
    private static IEnumerable<IProjectionSource<IDocumentSession, IQuerySession>> WithCompositeMembers(
        IProjectionSource<IDocumentSession, IQuerySession> source)
    {
        yield return source;

        if (source is JasperFx.Events.Projections.Composite.CompositeProjection<IDocumentSession, IQuerySession> composite)
        {
            foreach (var member in composite.AllProjections())
            {
                yield return member;
            }
        }
    }

    private void CollectTeardownTargets(IProjectionSource<IDocumentSession, IQuerySession> source,
        List<string> tables, IReadOnlySet<Type> keptTypes)
    {
        tables.AddRange(source.PublishedTypes().Where(t => !keptTypes.Contains(t))
            .Select(t => GetProvider(t).QualifiedTableName));

        // #259: a [NaturalKey] aggregate maintains its pc_natural_key_X lookup table via the
        // auto-registered NaturalKeyProjection on the inline-append path. Teardown of the parent
        // projection must also wipe that table so the rebuild repopulates it from scratch
        // (the rebuild re-emits the upserts via StartProjectionBatchAsync). DELETE FROM works the
        // same as for the doc tables, so it rides the same loop as everything else.
        if (source is JasperFx.Events.Aggregation.IAggregateProjection { NaturalKeyDefinition: not null } natural)
        {
            tables.Add(Events.NaturalKeyTableName(natural.NaturalKeyDefinition.AggregateType));
        }

        // A projection can also declare teardown targets explicitly through JasperFx's shared
        // AsyncOptions surface -- DeleteDataInTableOnTeardown / DeleteViewTypeOnTeardown, which
        // land in Options.CleanUps. PublishedTypes() alone does not cover those: a flat table
        // projection publishes no document type at all, so before this its table was never wiped
        // and a rebuild left behind every row whose events the replay could no longer see.
        if (!source.Options.TeardownDataOnRebuild)
        {
            return;
        }

        foreach (var cleanUp in source.Options.CleanUps)
        {
            switch (cleanUp)
            {
                case DeleteTableData tableData:
                    tables.Add(tableData.TableIdentifier);
                    break;

                // Normally already covered by PublishedTypes(), but a projection is free to
                // register a view type it does not publish. DELETE FROM twice is harmless,
                // and the Distinct() in the caller keeps it to once anyway.
                case DeleteDocuments documents when !keptTypes.Contains(documents.DocumentType):
                    tables.Add(GetProvider(documents.DocumentType).QualifiedTableName);
                    break;
            }
        }
    }

    private async Task TeardownProjectionStateAsync(IEventDatabase database, string subscriptionName,
        CancellationToken token)
    {
        var connStr = ResolveConnectionString(database, Options);

        // Resolve published table names outside the lambda to keep it static
        var publishedTableNames = Array.Empty<string>();
        IReadOnlyList<IProjectionSource<IDocumentSession, IQuerySession>> tornDown = [];
        if (Options.Projections.TryFindProjection(subscriptionName, out var source))
        {
            // #1147: before any row is deleted, since a kept member is told apart by its row
            tornDown = await ProjectionsToTearDownAsync(source, database, null, token).ConfigureAwait(false);
            publishedTableNames = TeardownTargetsFor(source, tornDown);
        }

        // #1118: a composite's members keep progression rows of their own, and they go with the composite's, as they
        // do in Marten's teardownProjectionStorage. Left in place, the rebuild's first batch, which starts every member
        // from 0, found them past it. #1147: a kept member's row stays, because it's what the replay skips it to.
        var filter = source == null
            ? ProgressionFilterFor(subscriptionName)
            : ProgressionNameFilter.For(ProgressionRootsFor(subscriptionName)
                .Concat(CompositeMemberShardIdentities(tornDown))
                .Distinct()
                .ToArray());

        await Options.ResiliencePipeline.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, progressionTable, where, filterParameters, tableNames, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"DELETE FROM {progressionTable} WHERE {where};";
            foreach (var parameter in filterParameters)
            {
                cmd.Parameters.AddKey(parameter.Key, parameter.Value, unicode);
            }

            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            foreach (var tableName in tableNames)
            {
                await using var truncCmd = conn.CreateCommand();
                // A projection's table is created lazily on first write, so on a first-ever rebuild it
                // may not exist yet — the same guard the per-tenant twin has always carried. #439 makes
                // this reachable far more often: the teardown target set now includes every composite
                // member's tables and every declared clean-up, and a member that has never written
                // anything has no table.
                // #390: the same name occupies a string-literal position (OBJECT_ID) and a bare
                // identifier position, which take different escaping.
                truncCmd.CommandText =
                    $"IF OBJECT_ID({SqlEscaping.Literal(tableName)}, 'U') IS NOT NULL DELETE FROM {tableName};";
                await truncCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }, (Options.ConnectionSourceFor(connStr), Events.ProgressionTableName, filter.Where, filter.Parameters, publishedTableNames,
            Options.Advanced.UseUnicodeKeys),
            token).AsTask().TranslatingCancellation("Projection teardown", token).ConfigureAwait(false);

        // #871 item 1: a rebuild replays everything, so a dead letter is rewritten if its event still fails
        // and is stale if it no longer does. Mirrors Marten's teardownProjectionStorage, which does this for
        // a composite and for each of its members. #1147: not a kept member's, whose replay skips the events they're
        // about, so nothing would park them again.
        string[] names = source == null
            ? [subscriptionName]
            : tornDown.Select(x => x.Name).Distinct().ToArray();

        foreach (var name in names)
        {
            await deleteDeadLettersBeingReplayedAsync((PolecatDatabase)database, name, 0, token)
                .TranslatingCancellation("Projection teardown", token).ConfigureAwait(false);

            // marten#6003 / #1053: a rebuild re-folds every identity and writes the slice index again
            await ClearParkingForTeardownAsync((PolecatDatabase)database, name, null, token)
                .TranslatingCancellation("Projection teardown", token).ConfigureAwait(false);
        }
    }
}
