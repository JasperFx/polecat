using JasperFx;
using JasperFx.Events;
using JasperFx.Events.ComplianceTests;
using JasperFx.Events.Fetching;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polecat.Batching;
using Polecat.Events;
using Polecat.Events.Daemon;
using Polecat.Linq;

namespace Polecat.Tests.Compliance;

/// <summary>
///     Polecat's implementation of the cross-store event sourcing compliance seam, closing it over
///     Polecat's <c>IEventStore&lt;IDocumentSession, IQuerySession&gt;</c> session pair.
/// </summary>
public partial class PolecatComplianceFixture : EventStoreComplianceFixture<IDocumentSession, IQuerySession>
{
    private readonly List<object> _disposables = new();
    private DocumentStore _store = null!;

    public DocumentStore Store => _store;

    protected override async Task BuildStoreAsync(ComplianceStoreConfig config)
    {
        // #593 / jasperfx#810: the multi-database arms want REAL databases, and they have to exist
        // before the store's tenancy is pointed at them.
        await CreateTenantDatabasesAsync(config).ConfigureAwait(false);

        var options = OptionsFor(config);

        _store = new DocumentStore(options);
        _disposables.Add(_store);

        // Polecat applies schema changes explicitly rather than lazily -- one of the eight
        // divergences the compliance seam exists to absorb.
        //
        // #593: and once per DATABASE, not once. A tenant database left unprovisioned fails on its
        // first write with a missing-table error, which reads as a suite bug rather than as the
        // fixture never having migrated it. Mirrors PolecatActivator's own loop.
        //
        // #1184: retried once on SQL Server 2022's framing error, which this call is where it has mostly shown
        foreach (var database in await DatabasesAsync().ConfigureAwait(false))
        {
            await database.ApplyAllConfiguredChangesForSetUpAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     #593 — the physical databases behind <see cref="ComplianceStoreConfig.TenantDatabases" />.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The config carries LOGICAL names and this fixture owns the physical ones, which is what
    ///         lets the same suite run on every store. Distinct logical names map to distinct
    ///         databases and equal names to the same one — the only thing a suite assumes.
    ///     </para>
    ///     <para>
    ///         Scoped per CLAUDE.md. A database a test creates is a SIBLING of the worker's own
    ///         catalog rather than a child of it, so giving each parallel worker its own catalog does
    ///         not isolate these — a hardcoded "compliance_shard_one" would be one database every
    ///         worker on the box raced to create and drop.
    ///     </para>
    /// </remarks>
    private static string PhysicalDatabaseFor(string logicalName) => ConnectionSource.Scoped(logicalName);

    private static async Task CreateTenantDatabasesAsync(ComplianceStoreConfig config)
    {
        if (config.TenantDatabases.Count == 0) return;

        await using var conn = new SqlConnection(ConnectionSource.MasterConnectionString);
        await conn.OpenAsync().ConfigureAwait(false);

        foreach (var logical in config.TenantDatabases.Values.Distinct())
        {
            var database = PhysicalDatabaseFor(logical);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"IF DB_ID('{database}') IS NULL CREATE DATABASE [{database}];";
            await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
        }
    }

    private async Task<IReadOnlyList<Polecat.Storage.PolecatDatabase>> DatabasesAsync()
        => _store.Options.Tenancy is { } tenancy
            ? await tenancy.BuildDatabasesAsync(CancellationToken.None).ConfigureAwait(false)
            : [_store.Database];

    /// <summary>
    ///     Translate the store-neutral configuration into Polecat's own <see cref="StoreOptions" />.
    /// </summary>
    /// <remarks>
    ///     Split out of <see cref="BuildStoreAsync" /> for jasperfx#732: the coordinator suite needs
    ///     the SAME configuration replayed onto a store built by the documented DI registration
    ///     rather than by hand, and pointed at the same database and schema so the per-test
    ///     <see cref="CleanEventDataAsync" /> isolation covers both.
    /// </remarks>
    private static StoreOptions OptionsFor(ComplianceStoreConfig config)
    {
        var schemaName = (config.SchemaName ?? "compliance").ToLowerInvariant();

        var options = new StoreOptions
        {
            ConnectionString = connectionStringFor(config),
            AutoCreateSchemaObjects = AutoCreate.All,
            DatabaseSchemaName = schemaName,
            UseNativeJsonType = ConnectionSource.SupportsNativeJson
        };

        // #858: no two writes in a fact share a timestamp
        options.Listeners.Add(ServerClockTickListener.Instance);

        // #813: ProjectionFloorCompliance pins the start floors. On by default since Polecat 6, and set
        // here anyway so a suite's RestoreV5Defaults() can't take the table away from it.
        options.Events.EnableProjectionFloors = true;

        // marten#5887: the DCB append condition facts race saves against each other, and a retried
        // deadlock commits -- with the default retry on, those facts cannot tell a save that queued
        // for a lock from one that deadlocked.
        if (config.DisableWriteRetries)
        {
            options.ConfigurePolly(_ => { });
        }

        if (config.MaxConcurrentRebuildsPerDatabase.HasValue)
        {
            options.DaemonSettings.MaxConcurrentRebuildsPerDatabase = config.MaxConcurrentRebuildsPerDatabase;
        }

        if (config.StreamIdentity.HasValue)
        {
            options.Events.StreamIdentity = config.StreamIdentity.Value;
        }

        // Set either way: the suites declare which metadata a store tracks, so the store captures exactly what
        // the config asks for whatever Polecat's default is (off, as in Polecat 5, since #1134; the 6.0 alphas
        // turned all four on, #1032).
        options.Events.EnableCorrelationId = config.EnableCorrelationTracking;
        options.Events.EnableCausationId = config.EnableCorrelationTracking;

        // jasperfx#737: opt-in like correlation — the event query suite filters on user_name.
        options.Events.EnableUserName = config.EnableUserNameTracking;

        options.Events.EnableHeaders = config.EnableHeaders;

        // Wave 8: conjoined event tenancy. TenancyStyle is already the shared
        // JasperFx.MultiTenancy.TenancyStyle (see GlobalUsings), so this is the whole mapping --
        // opening a tenant-scoped session needs nothing, because OpenSession(IEventDatabase,
        // tenantId) is already on the shared IEventStore<,>.
        if (config.ConjoinedEventTenancy)
        {
            options.Events.TenancyStyle = TenancyStyle.Conjoined;
        }

        // Wave 19 / jasperfx#898: refuse the default tenant. Polecat carries the switch directly on
        // StoreOptions rather than under an Advanced facade (#514), so this is the whole mapping --
        // and it has to be replayed rather than ignored, because the fact that asks for it builds its
        // OWN store from a second delegate and every assertion in it is vacuous on a store that
        // leaves the default tenant on: the tenant-less routes it expects to be refused simply work.
        if (config.DisableDefaultTenantUsage)
        {
            options.DefaultTenantUsageEnabled = false;
        }

        // #593 / jasperfx#810: the tenant-to-database map, which is what makes the store
        // multi-database at all. Two distinct logical names is database-per-tenant; two tenants
        // sharing one, alongside ConjoinedEventTenancy above, is sharded tenancy -- and those are the
        // two arms, on genuinely independent axes.
        if (config.TenantDatabases.Count > 0)
        {
            options.MultiTenantedDatabases(tenancy =>
            {
                foreach (var (tenantId, logical) in config.TenantDatabases)
                {
                    tenancy.AddTenant(tenantId, ConnectionSource.ConnectionStringFor(PhysicalDatabaseFor(logical)));
                }
            });
        }

        // jasperfx#893 (2.75.1): the post-commit listeners the suite registered, replayed onto the
        // store's own collection. The event-store twin of the slot PolecatDocumentComplianceFixture
        // has carried since #485, and it exists so a fact can assert what a commit REPORTED rather
        // than only what it stored -- which is the only way to see the jasperfx#886 phantom deletion,
        // since deleting a row that is not there is a no-op in SQL and leaves the end state identical.
        //
        // No adapter, because Polecat's StoreOptions.CommitListeners takes IDocumentCommitListener
        // directly. ⚠️ Dropping this loop does NOT make the affected facts skip: a listener that was
        // never registered never fires, which reads exactly like a store that reports nothing -- and
        // that is the half the new fact's control is there to catch.
        foreach (var listener in config.CommitListeners)
        {
            options.CommitListeners.Add(listener);
        }

        // jasperfx#1222: what Wolverine sets when it manages the store. Nothing in Polecat reads it until
        // projection backfills land (#1055), so this only keeps the configuration replayed faithfully.
        options.EventGraph.HasJobHost = config.HasJobHost;

        // #1250 / jasperfx#1478: the shared fast daemon, a half-second shard heartbeat and 100 ms / 50 ms polls
        ComplianceDaemonTimings.Apply(options.DaemonSettings);

        // #1250 / jasperfx#1467 / jasperfx#1468: the fixture axes, see PolecatComplianceFixture.Jfx335.cs
        applyAxisOptions(options, config);

        // #1250 / jasperfx#1470. On by default since Polecat 6, so this only ever turns it on, and a suite that leaves
        // the flag false runs on Polecat's own default.
        if (config.EnableExtendedProgressionTracking)
        {
            options.Events.EnableExtendedProgressionTracking = true;
        }

        config.ApplyTo(new PolecatComplianceRegistrar(options));

        return options;
    }

    private static string connectionStringFor(ComplianceStoreConfig config)
    {
        if (!config.MaxPoolSize.HasValue)
        {
            return ConnectionSource.ConnectionString;
        }

        return new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
        {
            MaxPoolSize = config.MaxPoolSize.Value
        }.ConnectionString;
    }

    public override IDocumentSession OpenSession() => _store.LightweightSession();

    public override Task SaveChangesAsync(IDocumentSession session, CancellationToken token)
        => session.SaveChangesAsync(token);

    public override Task<T?> LoadDocumentAsync<T>(IQuerySession session, object id, CancellationToken token)
        where T : class
        => id switch
        {
            Guid guidId => session.LoadAsync<T>(guidId, token),
            int intId => session.LoadAsync<T>(intId, token),
            long longId => session.LoadAsync<T>(longId, token),
            string stringId => session.LoadAsync<T>(stringId, token),

            // #1239 (jasperfx#1458): DcbDateOnlyTagCompliance projects one document per raw DateOnly
            DateOnly => session.LoadAsync<T>(id, token),

            // #1053: ParkedIdentityCompliance keys counters by strong-typed ids, which LoadAsync(object) takes
            _ when JasperFx.Core.Reflection.StrongTypedIdResolver.TryResolve(id.GetType(), out _) =>
                session.LoadAsync<T>(id, token),
            _ => throw new ArgumentOutOfRangeException(nameof(id),
                $"Polecat cannot load documents by an identity of type {id.GetType().FullName}")
        };

    public override void StoreDocument<T>(IDocumentSession session, T document) => session.Store(document);

    public override IEventStoreOperations EventsFor(IDocumentSession session) => session.Events;

    public override string? CorrelationIdFor(IDocumentSession session) => session.CorrelationId;

    public override string? CausationIdFor(IDocumentSession session) => session.CausationId;

    public override void SetCorrelationId(IDocumentSession session, string? correlationId)
        => session.CorrelationId = correlationId;

    // jasperfx#737: the event query suite filters on the user_name column, which Polecat stamps
    // from the session's LastModifiedBy (#237/#239) when EnableUserName is on.
    public override void SetUserName(IDocumentSession session, string? userName)
        => session.LastModifiedBy = userName;

    public override IEventStore EventStore => _store;

    public override IEnumerable<Type> AllAggregateTypes() => _store.Options.Projections.AllAggregateTypes();

    public override IComplianceBatch CreateBatch(IQuerySession session)
        => new PolecatComplianceBatch(session.CreateBatchQuery());

    /// <summary>jasperfx#1466: <see cref="PolecatComplianceBatch" /> implements the batched aggregate fetches.</summary>
    public override bool SupportsBatchedAggregateFetching => true;

    public override IEventRegistry Registry => _store.Options.EventGraph;

    public override async Task CleanEventDataAsync()
    {
        await _store.Advanced.Clean.DeleteAllEventDataAsync().ConfigureAwait(false);
        await _store.Advanced.Clean.DeleteAllDocumentsAsync().ConfigureAwait(false);
    }

    public override async Task<IProjectionDaemon> StartDaemonAsync()
    {
        var daemon = await _store.BuildProjectionDaemonAsync().ConfigureAwait(false);
        _disposables.Add(daemon);

        await daemon.StartAllAsync().ConfigureAwait(false);

        return daemon;
    }

    public override Task WaitForNonStaleProjectionDataAsync(TimeSpan timeout)
        => _store.Database.WaitForNonStaleProjectionDataAsync(timeout);

    // A flat table is not a document, so there is no supported Polecat read path for its rows. The
    // schema comes from the store rather than the caller so the compliance suite never has to spell
    // a qualified name, and the reader is deliberately untyped: the suite asserts values, not the
    // SqlClient types they arrive as.
    // IEventDataMasking is shared (lifted in jasperfx#635), but the entry point that hands one out
    // is not: Polecat spells it on its own Advanced surface, Marten on IDocumentStore.Advanced, and
    // the two share no interface. This member is the whole of that gap.
    public override Task ApplyEventDataMaskingAsync(
        Action<JasperFx.Events.Protected.IEventDataMasking> configure, CancellationToken token)
        => _store.Advanced.ApplyEventDataMasking(configure, token);

    public override async Task<IReadOnlyList<IReadOnlyDictionary<string, object?>>> QueryTableAsync(
        string tableName, CancellationToken token)
    {
        var rows = new List<IReadOnlyDictionary<string, object?>>();

        await using var conn = _store.Database.CreateStorageConnection();
        await conn.OpenAsync(token).ConfigureAwait(false);

        await using var command = conn.CreateCommand();
        command.CommandText =
            $"select * from [{_store.Options.DatabaseSchemaName}].[{tableName}]";

        await using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            var row = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
            for (var i = 0; i < reader.FieldCount; i++)
            {
                row[reader.GetName(i)] = await reader.IsDBNullAsync(i, token).ConfigureAwait(false)
                    ? null
                    : reader.GetValue(i);
            }

            rows.Add(row);
        }

        return rows;
    }

    // jasperfx#1124. Polecat's unit of work finds a pending stream by (tenant, id) -- polecat#905 --
    // and ForTenant on a session hands out a tenant-scoped write scope whose events flush with the
    // parent's SaveChangesAsync. That scope is an ITenantOperations rather than an IDocumentSession,
    // which is TOperations here, so the fixture overrides ForTenant (as the gate's remarks allow) with
    // a proxy that routes only `Events` to the tenant scope and everything else to the parent.
    public override bool SupportsSessionTenantSwitching => true;

    public override IDocumentSession ForTenant(IDocumentSession session, string tenantId)
        => TenantEventsProxy.Create(session, session.ForTenant(tenantId));

    public class TenantEventsProxy : System.Reflection.DispatchProxy
    {
        private IDocumentSession _parent = null!;
        private ITenantOperations _tenant = null!;

        public static IDocumentSession Create(IDocumentSession parent, ITenantOperations tenant)
        {
            var proxy = Create<IDocumentSession, TenantEventsProxy>();
            var self = (TenantEventsProxy)(object)proxy;
            self._parent = parent;
            self._tenant = tenant;
            return proxy;
        }

        protected override object? Invoke(System.Reflection.MethodInfo? targetMethod, object?[]? args)
        {
            try
            {
                if (targetMethod!.Name == "get_Events" && targetMethod.DeclaringType == typeof(IDocumentSession))
                {
                    return _tenant.Events;
                }

                return targetMethod.Invoke(_parent, args);
            }
            catch (System.Reflection.TargetInvocationException e) when (e.InnerException != null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(e.InnerException).Throw();
                throw;
            }
        }
    }

    // jasperfx#1124 / polecat#852. The shared surface cannot hold a transaction open, so this goes
    // through Polecat's OWN append path and holds the transaction from inside it: a session appends the
    // event, and a transaction participant -- which runs after the append SQL but before the commit --
    // reports that the row is written and then parks until the handle is disposed. The event's
    // seq_id is allocated and its row is written, uncommitted, exactly as an in-flight append is.
    public override bool SupportsHoldingAnAppendOpen => true;

    public override async Task<IAsyncDisposable> HoldAppendOpenAsync(Guid streamId, object @event,
        CancellationToken token)
    {
        var hold = new HeldAppend(_store);
        await hold.StartAsync(streamId, @event, token).ConfigureAwait(false);
        return hold;
    }

    // The participant is a separate object from the handle on purpose: a session disposes the
    // participants registered with it, so one that was also the handle would await the very save
    // that is disposing it.
    private sealed class HeldAppend : IAsyncDisposable
    {
        private readonly DocumentStore _store;
        private readonly TaskCompletionSource _written = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private Task _saving = Task.CompletedTask;

        public HeldAppend(DocumentStore store) => _store = store;

        public async Task StartAsync(Guid streamId, object @event, CancellationToken token)
        {
            _saving = Task.Run(async () =>
            {
                await using var session = _store.LightweightSession();
                session.AddTransactionParticipant(new Participant(this));
                session.Events.StartStream(streamId, @event);
                await session.SaveChangesAsync(CancellationToken.None).ConfigureAwait(false);
            }, CancellationToken.None);

            // A save that fails before the participant runs must surface rather than hang the fact.
            var first = await Task.WhenAny(_written.Task, _saving).WaitAsync(token).ConfigureAwait(false);
            if (first == _saving) await _saving.ConfigureAwait(false);
        }

        private sealed class Participant(HeldAppend owner) : ITransactionParticipant
        {
            public async Task BeforeCommitAsync(SqlConnection connection, SqlTransaction transaction,
                CancellationToken token)
            {
                owner._written.TrySetResult();
                await owner._release.Task.ConfigureAwait(false);
            }
        }

        public async ValueTask DisposeAsync()
        {
            _release.TrySetResult();
            await _saving.ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Polecat derives live aggregators automatically from self-aggregating types; there is no
    ///     explicit registration call to make.
    /// </summary>
    public override bool SupportsLiveAggregationRegistration => false;

    // ---------------------------------------------------------------------------------------------
    // Wave 15 (JasperFx 2.64.0). Everything below is a capability the compliance library added a gate
    // for, defaulting false so a store can enroll the suite across the bump and flip the gate when
    // the behaviour lands. Polecat already shipped all of them, so the gates go true here and the
    // seam members are one-line forwards into the surface each suite is actually about.
    // ---------------------------------------------------------------------------------------------

    /// <summary>
    ///     jasperfx#764 / #549. Polecat maintains a <c>pc_natural_key_{type}</c> lookup table and
    ///     routes the FetchForWriting / FetchForExclusiveWriting / FetchLatest triple through it.
    /// </summary>
    public override bool SupportsNaturalKeys => true;

    /// <summary>
    ///     #1131 / #1050 (marten#6150). A <c>[MappedNaturalKey&lt;T&gt;]</c> / <c>[NaturalKey(SourceProjection =
    ///     ...)]</c> resolves through the lookup table of the aggregate that owns the key, in the same command as
    ///     the rest of the fetch (<c>NaturalKeyFetchPlan</c>).
    /// </summary>
    public override bool SupportsMappedNaturalKeys => true;

    /// <summary>
    ///     jasperfx 3.15.0 (jasperfx#684), polecat#1147: Polecat's composite teardown asks
    ///     <c>CompositeProjection.MembersToTearDownAsync</c> which members to tear down, and leaves a kept member's
    ///     documents, progression row, dead letters and parks as they are.
    /// </summary>
    public override bool SupportsKeepingUnchangedCompositeMembers => true;

    /// <summary>
    ///     #561 / jasperfx#752. Polecat routes every event hydration path through the shared
    ///     <c>EventRegistry.Upcasters</c> and implements <c>IUpcastPayload</c> over its own row
    ///     reader and serializer.
    /// </summary>
    public override bool SupportsUpcasting => true;

    // #364. Both operators are extensions in Polecat.Events over the store's raw-event queryable,
    // which is why they cannot be reached through any shared interface. The single Where() is the
    // seam's contract, not a convenience: the HasTag facts next door depend on the predicate staying
    // in ONE tree.
    public override bool SupportsAggregateToLinqOperators => true;

    public override Task<T?> AggregateEventsToAsync<T>(IQuerySession session,
        System.Linq.Expressions.Expression<Func<IEvent, bool>>? filter, T? initialState, CancellationToken token)
        where T : class
    {
        IQueryable<IEvent> queryable = session.Events.QueryAllRawEvents();
        if (filter != null)
        {
            queryable = queryable.Where(filter);
        }

        return queryable.AggregateToAsync(initialState, token);
    }

    public override Task<IReadOnlyList<T>> AggregateEventsToManyAsync<T>(IQuerySession session,
        System.Linq.Expressions.Expression<Func<IEvent, bool>>? filter, CancellationToken token)
        where T : class
    {
        IQueryable<IEvent> queryable = session.Events.QueryAllRawEvents();
        if (filter != null)
        {
            queryable = queryable.Where(filter);
        }

        return queryable.AggregateToManyAsync<T>(token);
    }

    // The DCB HasTag LINQ marker. HasTagFilter has to invoke Polecat's OWN extension rather than
    // hand-roll an equivalent lambda: HasTagParser matches on the method's declaring type, so an
    // expression built any other way carries the wrong MethodInfo and is never recognized. Building
    // the expression deliberately does not validate the tag type -- an unregistered tag throws at
    // query translation, which is the behaviour has_tag_for_an_unregistered_tag_type_throws pins.
    public override bool SupportsHasTagLinqPredicates => true;

    public override async Task<IReadOnlyList<IEvent>> QueryRawEventsAsync(IQuerySession session,
        System.Linq.Expressions.Expression<Func<IEvent, bool>> filter, CancellationToken token)
        => await session.Events.QueryAllRawEvents().Where(filter).ToListAsync(token).ConfigureAwait(false);

    public override System.Linq.Expressions.Expression<Func<IEvent, bool>> HasTagFilter<TTag>(TTag value)
        => e => e.HasTag(value);

    // #370 (parity with marten#5053). Polecat ships FetchStreamStatePlan and FetchStreamPlan, both
    // implementing IQueryPlan<T> AND IBatchQueryPlan<T>, so one plan instance serves both routes --
    // which is exactly what the suite's [Theory(batched)] parameter exists to tell apart.
    public override bool SupportsStreamQueryPlans => true;

    public override async Task<StreamState?> FetchStreamStateByPlanAsync(
        IQuerySession session, object streamIdentity, bool batched, CancellationToken token)
    {
        var plan = streamIdentity switch
        {
            Guid streamId => new FetchStreamStatePlan(streamId),
            string streamKey => new FetchStreamStatePlan(streamKey),
            _ => throw new ArgumentOutOfRangeException(nameof(streamIdentity),
                $"Polecat streams are identified by Guid or string, not {streamIdentity.GetType().FullName}")
        };

        if (!batched)
        {
            return await session.QueryByPlanAsync(plan, token).ConfigureAwait(false);
        }

        var batch = session.CreateBatchQuery();
        var task = batch.QueryByPlan(plan);
        await batch.Execute(token).ConfigureAwait(false);

        return await task.ConfigureAwait(false);
    }

    public override async Task<IReadOnlyList<IEvent>> FetchStreamByPlanAsync(
        IQuerySession session, object streamIdentity, long version, bool batched, CancellationToken token)
    {
        var plan = streamIdentity switch
        {
            Guid streamId => new FetchStreamPlan(streamId, version),
            string streamKey => new FetchStreamPlan(streamKey, version),
            _ => throw new ArgumentOutOfRangeException(nameof(streamIdentity),
                $"Polecat streams are identified by Guid or string, not {streamIdentity.GetType().FullName}")
        };

        if (!batched)
        {
            return await session.QueryByPlanAsync(plan, token).ConfigureAwait(false);
        }

        var batch = session.CreateBatchQuery();
        var task = batch.QueryByPlan(plan);
        await batch.Execute(token).ConfigureAwait(false);

        return await task.ConfigureAwait(false);
    }

    // #318. UnArchiveStream(Guid|string) reverses ArchiveStream, queued until SaveChanges. Now on the
    // shared IEventStoreOperations (JasperFx/marten#5476), so the suite drives it through
    // session.Events directly and the fixture's old UnArchiveStream hook is gone.
    public override bool SupportsUnarchiveStream => true;

    // #772. TombstoneStream(Guid|string) is a hard DELETE of the stream, its events and its tag
    // rows, queued until SaveChanges. Now on the shared IEventStoreOperations (jasperfx#1014), so
    // the suite drives it through session.Events directly.
    public override bool SupportsTombstoneStream => true;

    /// <summary>
    ///     #1060 (jasperfx#1201): the store reads one stream's events for a per-identity re-fold
    ///     (<c>LoadEventsForIdentityRebuildAsync</c>), its projection storage hard deletes by id, and an empty
    ///     range <c>(C, C]</c> records progression through the same floor-checked update as any other batch.
    /// </summary>
    public override bool SupportsIdentityRebuild => true;

    /// <summary>
    ///     #1060: the registrar's <c>SoftDeleted&lt;TDoc&gt;()</c> is the per-type soft delete policy.
    /// </summary>
    public override bool SupportsSoftDeletedProjectionDocuments => true;

    /// <summary>
    ///     jasperfx#1227: Polecat's load by id applies the soft-delete filter, as a query does, so a soft-deleted
    ///     document loads as null and <c>IsSoftDeletedAsync</c> is never asked.
    /// </summary>
    public override bool LoadExcludesSoftDeletedDocuments => true;

    /// <summary>
    ///     jasperfx#1215 / #1222: the event-range marks, over pc_event_range_marks, a table no rebuild teardown or
    ///     <c>Advanced.Clean</c> path touches. See <c>PolecatDatabase.FetchEventRangeMarkAsync</c>.
    /// </summary>
    public override bool SupportsEventRangeMarks => true;

    /// <summary>
    ///     jasperfx#1215: <c>IEventStore.RewriteStoredEventsAsync</c> over <c>Advanced.RewriteStoredEventsAsync</c>
    ///     (#1034), each page written in one transaction with its cursor.
    /// </summary>
    public override bool SupportsEventRewrites => true;

    /// <summary>
    ///     marten#6003 / #1053: the store parks a failing identity in pc_parked_identities, inside the projection batch,
    ///     and reads one identity's events from its stream, a DCB tag, the projection's slice index or a scan.
    /// </summary>
    public override bool SupportsParkedIdentities => true;

    /// <summary>
    ///     marten#6003 / #1053: <see cref="MakeEventUnreadableAsync" /> overwrites the stored body with JSON no event
    ///     type deserializes from (an array), which is still valid for the native json column.
    /// </summary>
    public override bool SupportsUnreadableEvents => true;

    public override async Task MakeEventUnreadableAsync(long sequence)
    {
        await using var conn = new SqlConnection(_store.Options.ConnectionString);
        await conn.OpenAsync().ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"UPDATE {_store.Events.EventsTableName} SET data = '[1]' WHERE seq_id = @seq;";
        cmd.Parameters.AddWithValue("@seq", sequence);
        var rows = await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
        if (rows != 1) throw new InvalidOperationException($"No event with sequence {sequence} to make unreadable");
    }

    // jasperfx#763 / #420. Polecat has a real message outbox (StoreOptions.MessageOutbox, defaulting
    // to NulloMessageOutbox) that the projection batch vends from, so the outbox facts run rather
    // than skip.
    public override bool SupportsMessageOutbox => true;

    /// <summary>
    ///     SQL Server READ COMMITTED SNAPSHOT is NOT on by default, so a second session probing a row
    ///     the open write transaction is mid-way through writing takes a shared lock and blocks until
    ///     that transaction commits -- and the transaction is being held open by the very hook doing
    ///     the probing. That is a deadlock, not a slow test, so the gate stays false.
    /// </summary>
    /// <remarks>
    ///     The suite is explicit that skipping costs one fact and guessing wrong hangs the suite.
    ///     Polecat's own commit-hook ordering is covered by the un-probed fact next to it, which is
    ///     not gated. Revisit if the compliance store is ever built with RCSI enabled.
    /// </remarks>
    public override bool SupportsCommitVisibilityProbe => false;

    // The declared allow list has to survive the hop into Polecat's own SubscriptionBase wrapper --
    // see the registrar's Subscribe, which replays each type onto ISubscriptionOptions.IncludeType.
    public override bool SupportsSubscriptionEventFilters => true;

    // jasperfx#769. Polecat subclasses the shared harness as Polecat.Events.TestSupport
    // .ProjectionScenario and exposes it on Advanced.EventProjectionScenario.
    public override bool SupportsProjectionScenario => true;

    /// <summary>
    ///     #704 / jasperfx#917 — the composite builder can add an arbitrary projection to a stage, so
    ///     the async phantom-deletion fact can put a recorder in stage 2.
    /// </summary>
    public override bool SupportsAddingProjectionsToComposites => true;

    /// <summary>
    ///     #705 / jasperfx#924 — AllProjectionProgress carries each row's own last_updated, and the
    ///     high-water detector re-stamps it on every cycle so the value is liveness rather than a
    ///     second copy of progress.
    /// </summary>
    public override bool SupportsProgressionLastUpdated => true;

    /// <summary>
    ///     #813 / jasperfx#809 — persisted projection start floors, over pc_event_projection_floors, a
    ///     table no rebuild teardown or <c>Advanced.Clean</c> path touches. See
    ///     <c>PolecatDatabase.FetchProjectionFloorAsync</c>.
    /// </summary>
    public override bool SupportsProjectionFloors => true;

    /// <remarks>
    ///     A FORWARD into Polecat's own documented entry point, deliberately not a re-implementation.
    ///     The three lines behind EventProjectionScenario (construct, configure, ExecuteAsync) are
    ///     trivial to inline here, and inlining them would pass the whole suite while Polecat's
    ///     advertised entry point was missing or wired to the wrong store. The route is under test as
    ///     much as the harness is.
    /// </remarks>
    public override Task RunProjectionScenarioAsync(
        Action<JasperFx.Events.TestSupport.ProjectionScenario<IDocumentSession, IQuerySession>> configure,
        CancellationToken token)
        => _store.Advanced.EventProjectionScenario(scenario => configure(scenario), token);

    /// <remarks>
    ///     For the one fact the run entry point structurally cannot reach: a scenario's steps are
    ///     consumed by its first run, so proving a second ExecuteAsync fails loudly rather than
    ///     passing as a silent no-op needs a handle on the instance, and the entry point constructs
    ///     one and throws it away.
    /// </remarks>
    public override JasperFx.Events.TestSupport.ProjectionScenario<IDocumentSession, IQuerySession>
        CreateProjectionScenario() => new Polecat.Events.TestSupport.ProjectionScenario(_store);

    /// <summary>
    ///     jasperfx#732. Build and START a host registering Polecat the way the docs say to, so the
    ///     suite can observe whether the documented DI registration actually produces a reachable
    ///     <see cref="IProjectionCoordinator" />. Every other daemon suite drives a daemon this
    ///     fixture built by hand, which can never see that gap -- fisher#138 shipped exactly it and
    ///     passed all 37 suites while it did.
    /// </summary>
    /// <remarks>
    ///     <c>AddProjectionCoordinator</c> rather than <c>AddAsyncDaemon</c>, which registers the same
    ///     coordinator since #847. Solo mode because the suite runs one node and HotCold would have it
    ///     race itself for the shard locks.
    /// </remarks>
    protected override Task<IComplianceCoordinatorHost<IDocumentSession>> StartCoordinatorHostAsync(
        ComplianceStoreConfig config, bool includeAncillaryStore)
        => StartCoordinatorHostAsync(config,
            new ComplianceCoordinatorHostOptions { IncludeAncillaryStore = includeAncillaryStore });

    /// <summary>
    ///     #1250 / jasperfx#1493. Every coordinator host goes through here: the mode is handed to the registration
    ///     exactly as an application would, a repeated registration registers the daemon a second time on each
    ///     store, and a fast loop shortens the coordinator's own timings on top of the usual compliance ones.
    /// </summary>
    protected override async Task<IComplianceCoordinatorHost<IDocumentSession>> StartCoordinatorHostAsync(
        ComplianceStoreConfig config, ComplianceCoordinatorHostOptions hostOptions)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddLogging();

        // #1283 / jasperfx#1493: the suite's log capture, added the way an application adds its own provider, leaving
        // the host's other providers and filters alone
        if (hostOptions.LoggerProvider != null)
        {
            builder.Logging.AddProvider(hostOptions.LoggerProvider);
        }

        StoreOptions optionsFor(string? schemaSuffix)
        {
            // The same options the fixture's own store was built from -- same database, same schema --
            // so CleanEventDataAsync between tests covers the hosted store too.
            var options = OptionsFor(config);
            if (schemaSuffix != null)
            {
                options.DatabaseSchemaName += schemaSuffix;
            }

            if (hostOptions.FastCoordinatorLoop)
            {
                ComplianceDaemonTimings.ApplyCoordinatorTimings(options.DaemonSettings);
            }

            return options;
        }

        // AddProjectionCoordinator for the Solo default, as before #1250, so the existing coordinator facts keep
        // the locks they ran under; AddAsyncDaemon for any other mode, which is what the docs say an application calls.
        var polecat = builder.Services.AddPolecat(optionsFor(null));
        void register()
        {
            if (hostOptions.Mode == DaemonMode.Solo)
            {
                polecat.AddProjectionCoordinator(DaemonMode.Solo);
            }
            else
            {
                polecat.AddAsyncDaemon(hostOptions.Mode);
            }
        }

        register();
        if (hostOptions.RegisterDaemonTwice) register();

        if (hostOptions.IncludeAncillaryStore)
        {
            // jasperfx#1493: the suite's configuration is replayed onto the ancillary store too, so its coordinator
            // has the suite's projections to run.
            var ancillary = optionsFor("_ancillary");
            var expression = builder.Services.AddPolecatStore<IComplianceAncillaryStore>(_ => ancillary);

            void registerAncillary()
            {
                if (hostOptions.Mode == DaemonMode.Solo)
                {
                    expression.AddProjectionCoordinator(DaemonMode.Solo);
                }
                else
                {
                    expression.AddAsyncDaemon(hostOptions.Mode);
                }
            }

            registerAncillary();
            if (hostOptions.RegisterDaemonTwice) registerAncillary();
        }

        var host = builder.Build();
        await host.StartAsync(Cancellation).ConfigureAwait(false);

        return new PolecatCoordinatorHost(host);
    }

    /// <summary>
    ///     Polecat supports ancillary stores through <c>AddPolecatStore&lt;T&gt;</c>, and
    ///     <c>AddProjectionCoordinator&lt;T&gt;</c> gives each one its own marker-typed coordinator.
    /// </summary>
    public override bool SupportsAncillaryCoordinators => true;

    /// <summary>
    ///     #593 / jasperfx#810 — this fixture creates and drops real SQL Server databases, so the
    ///     multi-database explorer arms can run against a store whose cardinality is genuinely not
    ///     <c>Single</c>.
    /// </summary>
    /// <remarks>
    ///     Saying true is a commitment to both halves, and the second one is the load-bearing part:
    ///     the <see cref="ComplianceStoreConfig.TenantDatabases" /> replay in <c>OptionsFor</c>. A
    ///     fixture that said true and replayed nothing would not skip — the isolation facts pass
    ///     <em>vacuously</em> against a single-database store, which is what the arms' precondition
    ///     fact exists to catch.
    /// </remarks>
    public override bool SupportsMultipleDatabases => true;

    /// <summary>
    ///     Wave 19 / jasperfx#898 + jasperfx#885: Polecat can be built with the default tenant refused
    ///     (<c>StoreOptions.DefaultTenantUsageEnabled = false</c>, #514), and since #678 every read
    ///     route the fact walks is reachable through a tenant scope — including
    ///     <c>OpenReadOnlyEventStore(tenantId)</c>, which was the throwing default until this wave.
    /// </summary>
    /// <remarks>
    ///     The refusal itself was never the hard part. What the fact pins is <b>reachability</b>: with
    ///     the default tenant refused, a tenant-less opener is rejected as it is called, before any
    ///     scope could be applied, so a surface that has no tenant-scoped opener is not merely awkward
    ///     — it is gone. That is why this gate could not be flipped before #678.
    /// </remarks>
    public override bool SupportsDisablingDefaultTenant => true;

    /// <summary>
    ///     jasperfx#1079 — <c>IEventStore.QueryStreamStatesForAllTenants()</c> reads <c>pc_streams</c> with no
    ///     tenant predicate through a session bound to the store's database
    ///     (<c>SessionOptions.ForDatabase</c>, <c>AllowAnyTenant</c>), never a default-tenant one, and every
    ///     <c>StreamState</c> carries the row's <c>tenant_id</c>. A multi-database store refuses.
    /// </summary>
    public override bool SupportsAllTenantStreamStates => true;

    /// <summary>
    ///     jasperfx#1150 — <c>PolecatDatabase.FetchFirstEventTimestampsAfterAsync</c> answers every position
    ///     in one command: an <c>OUTER APPLY</c> of <c>TOP (1) ... ORDER BY seq_id</c> over the positions as
    ///     one <c>OPENJSON</c> parameter, skipping archived events, and filtering by tenant under conjoined
    ///     tenancy (by the tenant's partition under per-tenant sequencing).
    /// </summary>
    public override bool SupportsPendingEventAges => true;

    /// <summary>
    ///     jasperfx#1312 (#1158) — <c>PolecatDatabase.CountEventsInRangesAsync</c> counts every range in one
    ///     command: a <c>CROSS APPLY</c> of <c>COUNT_BIG(*)</c> over the ranges as one <c>OPENJSON</c> parameter, a
    ///     forced range seek on the clustered key, skipping archived events, and filtering by tenant under
    ///     conjoined tenancy (by the tenant's partition under per-tenant sequencing).
    /// </summary>
    public override bool SupportsEventRangeCounts => true;

    /// <summary>
    ///     jasperfx#1359 (#1196) — <c>AddPolecatAsyncDaemonHealthCheck</c> registers the shared
    ///     <see cref="ProjectionLagHealthCheck" />.
    /// </summary>
    public override bool SupportsProjectionLagHealthCheck => true;

    /// <summary>
    ///     jasperfx#1359 (#1196) — the registration <c>AddPolecatAsyncDaemonHealthCheck</c> itself adds, read back from
    ///     the health check options, so the suite runs exactly what an application registers. Each call is a new
    ///     registration with its own tracker.
    /// </summary>
    public override HealthCheckRegistration ProjectionLagHealthCheckRegistration(
        ProjectionLagHealthCheckSettings settings)
    {
        var services = new ServiceCollection();
        services.AddHealthChecks().AddPolecatAsyncDaemonHealthCheck(settings.MaxEventLag, settings.MaxSameLagTime);

        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value.Registrations.Single();
    }

    /// <summary>
    ///     jasperfx#1316 (#1165) — a lost DCB boundary reads, in the transaction that lost and only then, the first
    ///     conflicting event's sequence and type and every queried tag a conflicting event carries.
    /// </summary>
    public override bool SupportsDcbConflictDetails => true;

    /// <summary>
    ///     jasperfx#1318 (#1166) — <c>EventQuery.IncludeTags</c> and <c>QueryByTagsAsync(query, includeTags: true)</c>
    ///     hydrate every tag of each page's events in one extra round trip, keyed on the page's sequences.
    /// </summary>
    public override bool SupportsReadingEventTags => true;

    /// <summary>
    ///     jasperfx#1317 — <c>PolecatDatabase.FetchTagValuesAsync</c> pages a tag type's values along its tag table's
    ///     primary key, counting live events per value.
    /// </summary>
    public override bool SupportsTagValueListing => true;

    /// <summary>
    ///     jasperfx#1343 (#1179) — <c>opts.Events.TagWith</c> / <c>TagEventsBy</c> are the shared <c>EventRegistry</c>
    ///     rules, applied by <c>EventRegistry.ApplyEventTags</c> wherever <c>EventGraph.BuildEvent</c> builds an event.
    /// </summary>
    public override bool SupportsTagRules => true;

    /// <summary>
    ///     jasperfx#1342 (#1179) — <c>[DcbTag]</c> members, applied with the explicit tags and the rules by
    ///     <c>EventRegistry.ApplyEventTags</c>, which <c>EventGraph.BuildEvent</c> calls for new data and built events alike.
    /// </summary>
    public override bool SupportsSharedTagSources => true;

    /// <summary>
    ///     jasperfx#1349 (#1183) — <c>DocumentStore</c>'s constructor calls the shared
    ///     <c>EventRegistry.DiscoverTagTypesFrom</c> with every registered projection before anything builds the
    ///     schema, and <c>opts.Events.AutoDiscoverTagTypes</c> is on by default, as in Marten.
    /// </summary>
    public override bool SupportsTagTypeDiscovery => true;

    /// <summary>
    ///     jasperfx#1350 (#1183) — the read-only tag queries are declared on the shared <c>IQueryEventStore</c>, and
    ///     Polecat's query session's <c>QueryEventStore</c> implements them against the tag tables (#1179).
    /// </summary>
    public override bool SupportsTagQueriesThroughQuerySession => true;

    /// <summary>
    ///     jasperfx#1322 (#1169) — <c>IEventStore.RebuildSingleStreamAsync</c> by document type or projection name,
    ///     refusing up front what the contract refuses, then forwarding to <c>Advanced.RebuildSingleStreamAsync&lt;T&gt;</c>.
    /// </summary>
    public override bool SupportsSingleStreamRebuild => true;

    /// <summary>
    ///     jasperfx#1419. Polecat's DCB boundary is the shared <c>EventBoundary&lt;T&gt;</c>, which routes by stream-identity
    ///     tags, and <c>DocumentStore</c> validates them through <c>ProjectionGraph.AssertValidity</c> when it is built.
    /// </summary>
    public override bool SupportsStreamIdentityTags => true;

    /// <summary>
    ///     jasperfx#1420. <c>Polecat.Projections.SingleTagProjection</c> in both identity forms, and
    ///     <c>Snapshot&lt;T&gt;()</c> of an <c>[AggregateByTag]</c> document.
    /// </summary>
    public override bool SupportsSingleTagProjections => true;

    /// <summary>
    ///     #1239 (jasperfx#1453). DateOnly DCB tag values in a <c>date</c> tag column, written as text in
    ///     <c>TagValueCodec</c>'s <c>yyyy-MM-dd</c> wherever a tag has to be text, and read back as the tag type.
    /// </summary>
    public override bool SupportsDateOnlyTags => true;

    /// <summary>
    ///     jasperfx#1451. <c>EventGraph</c> overrides <c>KnownEventTypes()</c> with its own event mappings, so the
    ///     type of a <c>[DcbTag]</c> member on an event registered with <c>AddEventType</c> is registered as a tag type.
    /// </summary>
    public override bool SupportsDcbTagMemberDiscovery => true;

    /// <summary>
    ///     jasperfx#1420. <c>Advanced.RebuildSingleTagAsync&lt;T&gt;</c>, which <c>IEventStore.RebuildSingleTagAsync</c>
    ///     forwards to. <c>SupportsIdentityLessTagDocuments</c> stays false, a divergence rather than a gap: every
    ///     Polecat document needs an identity member (<c>DocumentMapping</c> refuses a type without one), so an
    ///     <c>[AggregateByTag]</c> document is keyed by its own <c>Id</c>, as in Marten.
    /// </summary>
    public override bool SupportsSingleTagRebuild => true;

    /// <summary>
    ///     jasperfx#1282 (#1130) — <c>RegisteredAggregateTypes()</c> answers from
    ///     <c>ProjectionGraph.AllAggregateTypes()</c>, and <c>PolecatDatabase.FetchAggregateStreamStatsAsync</c>
    ///     groups <c>pc_streams</c> by its <c>type</c> column in one round trip, never reading <c>pc_events</c>.
    /// </summary>
    public override bool SupportsAggregateStreamStats => true;

    /// <summary>
    ///     jasperfx#1048 (polecat#806) — <c>EventDataMasking</c> derives from <c>EventDataMaskingBase</c>, and
    ///     its <c>*IncludingArchived*</c> reads go through <c>QueryEventStore</c>'s archive-inclusive reads,
    ///     so a masking pass reaches an archived stream's events.
    /// </summary>
    public override bool SupportsMaskingArchivedEvents => true;

    /// <remarks>
    ///     Straight through Polecat's own tenancy rather than by matching
    ///     <see cref="IEventDatabase.Identifier" /> against the config's logical name — the logical
    ///     name is this fixture's private business and the identifier is the store's.
    /// </remarks>
    public override ValueTask<IEventDatabase> DatabaseForTenantAsync(string tenantId)
        => ValueTask.FromResult<IEventDatabase>(_store.Options.Tenancy!.GetDatabase(tenantId));

    /// <remarks>
    ///     The marker-typed registration lands on Polecat's OWN
    ///     <c>Polecat.Events.Daemon.Coordination.IProjectionCoordinator&lt;T&gt;</c> only -- unlike
    ///     the non-generic case there is no forwarder onto the JasperFx base interface, so resolving
    ///     the shared closed generic here would be a DI failure rather than an assertion failure.
    /// </remarks>
    public override IProjectionCoordinator AncillaryCoordinatorFrom(IServiceProvider services)
        => services.GetRequiredService<
            Polecat.Events.Daemon.Coordination.IProjectionCoordinator<IComplianceAncillaryStore>>();

    /// <summary>
    ///     Marker for the ancillary store the coordinator suite registers. A fixture-local type
    ///     because every product constrains ancillary markers to its own store interface, so only a
    ///     consumer can name one.
    /// </summary>
    public interface IComplianceAncillaryStore : IDocumentStore;

    internal class PolecatCoordinatorHost : IComplianceCoordinatorHost<IDocumentSession>
    {
        private readonly IHost _host;

        public PolecatCoordinatorHost(IHost host)
        {
            _host = host;
        }

        public IServiceProvider Services => _host.Services;

        public IDocumentSession OpenSession()
            => _host.Services.GetRequiredService<IDocumentStore>().LightweightSession();

        /// <summary>
        ///     #1250 / jasperfx#1493. A session on the hosted ancillary store, which hands out the same session types
        ///     as the primary one.
        /// </summary>
        public IDocumentSession OpenAncillarySession()
            => _host.Services.GetRequiredService<IComplianceAncillaryStore>().LightweightSession();

        /// <summary>
        ///     #591 / jasperfx#818 — the HOSTED store as IEventStore, which is the one store in the
        ///     suite set with a genuinely discoverable running daemon.
        /// </summary>
        /// <remarks>
        ///     Deliberately not the fixture's own store instance. The fixture builds its store by hand
        ///     and registers no coordinator, so asking it what state its shards are in can only ever
        ///     answer "no daemon here to ask" — which is a real case worth pinning, and the reason the
        ///     daemon-visible half of the ruling needs this store instead.
        /// </remarks>
        public JasperFx.Events.IEventStore EventStore
            => (JasperFx.Events.IEventStore)_host.Services.GetRequiredService<IDocumentStore>();

        public async ValueTask DisposeAsync()
        {
            // StopAsync before Dispose, deliberately: IHost.Dispose does NOT stop a started host, so
            // disposing alone leaks the coordinator's daemon agents into the next test -- which on a
            // shared SQL Server means they go on holding shard locks and polling a schema the next
            // test is tearing down.
            await _host.StopAsync().ConfigureAwait(false);
            _host.Dispose();
        }
    }

    public override async ValueTask DisposeAsync()
    {
        foreach (var disposable in _disposables)
        {
            switch (disposable)
            {
                case IAsyncDisposable asyncDisposable:
                    await asyncDisposable.DisposeAsync().ConfigureAwait(false);
                    break;
                case IDisposable syncDisposable:
                    syncDisposable.Dispose();
                    break;
            }
        }

        _disposables.Clear();
    }

    internal class PolecatComplianceRegistrar : IComplianceStoreRegistrar
    {
        private readonly StoreOptions _options;

        public PolecatComplianceRegistrar(StoreOptions options)
        {
            _options = options;
        }

        public void AddEventType(Type eventType) => _options.Events.AddEventType(eventType);

        public ITagTypeRegistration RegisterTagType<TTag>(string tableSuffix) where TTag : notnull
            => _options.Events.RegisterTagType<TTag>(tableSuffix);

        /// <summary>
        ///     #1250 / jasperfx#1472: the explicit, trim and AOT safe registration.
        /// </summary>
        public ITagTypeRegistration RegisterTagType<TTag, TInner>(Func<TTag, TInner> unwrapper, string tableSuffix)
            where TTag : notnull where TInner : notnull
            => _options.Events.RegisterTagType(unwrapper, tableSuffix);

        /// <summary>
        ///     jasperfx#1343 (#1179): the shared <c>EventRegistry</c> rule, through Polecat's public
        ///     <c>opts.Events.TagWith</c>.
        /// </summary>
        public void TagWith<TEvent>(Func<TEvent, object?> rule) where TEvent : notnull
            => _options.Events.TagWith(rule);

        /// <summary>
        ///     jasperfx#1356 (#1187): the typed rule, which records its tag type, through Polecat's public
        ///     <c>opts.Events.TagWith&lt;TEvent, TTag&gt;</c>.
        /// </summary>
        public void TagWith<TEvent, TTag>(Func<TEvent, TTag?> rule) where TEvent : notnull where TTag : class
            => _options.Events.TagWith<TEvent, TTag>(rule);

        /// <inheritdoc cref="TagWith{TEvent}" />
        public void TagEventsBy(Func<object, IEnumerable<object>?> tagger)
            => _options.Events.TagEventsBy(tagger);

        /// <summary>
        ///     jasperfx#1349 (#1183): through Polecat's public <c>opts.Events.AutoDiscoverTagTypes</c>. On by default
        ///     already; set here so the discovery facts don't depend on the default.
        /// </summary>
        public void AutoDiscoverTagTypes() => _options.Events.AutoDiscoverTagTypes = true;

        // #475: binary event serialization. Both members carry throwing defaults on the seam because
        // the capability is opt-in, so implementing them is the whole of what enrolls Polecat in
        // BinaryEventSerializationCompliance. The serializer arriving here is the SHARED
        // JasperFx.Events.IEventBinarySerializer, which is exactly the point of the promotion --
        // the suite writes one and every store takes it.
        public void UseBinarySerializer<TEvent>(IEventBinarySerializer serializer) where TEvent : notnull
            => _options.Events.UseBinarySerializer<TEvent>(serializer);

        public void SetDefaultBinarySerializer(IEventBinarySerializer serializer)
            => _options.Events.DefaultBinarySerializer = serializer;

        public void Snapshot<TDoc>(SnapshotLifecycle lifecycle) where TDoc : notnull
            => _options.Projections.Snapshot<TDoc>(lifecycle);

        // Live aggregators are derived automatically -- see SupportsLiveAggregationRegistration.
        public void LiveAggregation<TDoc>() where TDoc : notnull
        {
        }

        /// <summary>
        ///     jasperfx#1201 (#1060).
        /// </summary>
        public void SoftDeleted<TDoc>() where TDoc : notnull
            => _options.Policies.ForDocument<TDoc>(x => x.SoftDeleted = true);

        // Polecat derives everything it needs about a value type from ValueTypeInfo when it builds
        // the DocumentMapping, so there is no registration call to make here. Marten needs the type
        // registered up front before it can use it in LINQ and identity mapping, which is why the
        // seam member exists at all -- the mirror image of LiveAggregation above.
        public void RegisterValueType<TValue>() where TValue : notnull
        {
        }

        // #424 landed the re-exposure on EventStoreOptions, so this goes through the ordinary
        // configuration surface rather than reaching past it to StoreOptions.EventGraph.
        public void AddMaskingRule<TEvent>(Action<TEvent> rule) where TEvent : notnull
            => _options.Events.AddMaskingRuleForProtectedInformation(rule);

        public void AddMaskingRule<TEvent>(Func<TEvent, TEvent> rule) where TEvent : notnull
            => _options.Events.AddMaskingRuleForProtectedInformation(rule);

        public void AddProjection(ProjectionBase projection, ProjectionLifecycle lifecycle)
            => _options.Projections.Add((IProjectionSource<IDocumentSession, IQuerySession>)projection, lifecycle);

        /// <summary>
        ///     jasperfx#1420: Polecat's own single-tag projection, constructed bare, so the document folds itself.
        /// </summary>
        public void AddSingleTagProjection<TDoc, TTag, TId>(ProjectionLifecycle lifecycle)
            where TDoc : notnull where TTag : notnull where TId : notnull
            => _options.Projections.Add(new Polecat.Projections.SingleTagProjection<TDoc, TTag, TId>(), lifecycle);

        // #478 / jasperfx#674. Both halves are needed and they are different things: the suite's
        // RecordingAggregateWriteCache has to be the instance the store actually resolves (that is
        // how the suite counts hits at all), and the type has to be enrolled, because caching is
        // opt-in per aggregate type rather than store-wide.
        public void CacheAggregatesForWriting<TDoc>(IAggregateWriteCache cache) where TDoc : class
        {
            _options.Events.AggregateWriteCaching.Cache = cache;
            _options.Events.CacheAggregatesForWriting<TDoc>();
        }

        // Wave 8: the name is pinned to ComplianceSubscription.SubscriptionName rather than left to
        // default, because the products disagree on whether an unnamed subscription takes its short
        // or full type name and daemon progression is keyed on it.
        //
        // Wave 15 / jasperfx#768 adds the second half. A declared event allow list has to survive a
        // hop no shared code can make for it: Subscribe(ISubscription) wraps the subscription in
        // Polecat's own SubscriptionBase, and the daemon reads filters off the WRAPPER, which copies
        // none across. Replaying each type onto ISubscriptionOptions.IncludeType is the whole of it,
        // and is what SupportsSubscriptionEventFilters attests to.
        public void Subscribe(ComplianceSubscription subscription)
            => _options.Projections.Subscribe(subscription, x =>
            {
                x.Name = ComplianceSubscription.SubscriptionName;

                // #1250 / jasperfx#1493: the start position lives on Polecat's wrapper, so only the registrar can
                // carry it
                if (subscription.StartsFromPresent)
                {
                    x.Options.SubscribeFromPresent();
                }

                foreach (var eventType in subscription.IncludedEventTypes)
                {
                    x.IncludeType(eventType);
                }
            });

        // #561 / jasperfx#752. One registrar member covers every registration shape -- typed sync,
        // typed async-only, raw JsonDocument -- because UpcastTransformation is the shared carrier
        // they all funnel into, and the suite builds them through the shared factories.
        public void Upcast(JasperFx.Events.Upcasting.UpcastTransformation transformation)
            => _options.Events.Upcasters.Register(transformation);

        // jasperfx#763. Polecat spells the outbox as a single settable property on the event store
        // options, which the projection batch asks for a batch from once per update. The suite's
        // RecordingMessageOutbox has to be the instance the store actually resolves -- that is how
        // it counts publishes at all, and a nonzero count is the fact that separates "implemented"
        // from "silently dropped on the floor" (#420).
        public void UseMessageOutbox(RecordingMessageOutbox outbox)
            => _options.Events.MessageOutbox = outbox;

        // jasperfx#1215: a named transform an EventRewriteDefinition refers to, registered the way a user would (#1137)
        public void AddRewriteTransform<TEvent>(string name, Func<TEvent, TEvent> transform) where TEvent : class
            => _options.Events.AddRewriteTransform(name, transform);

        // Wave 13 / jasperfx#725: composites. The seam member carries a throwing default because a
        // composite cannot be constructed by a suite -- PolecatCompositeProjection's constructor is
        // internal and needs StoreOptions -- so the forward goes through Polecat's own
        // Projections.CompositeProjectionFor and the builder adapts the one call the suite makes,
        // Snapshot<T>(stageNumber), which Polecat spells identically (void-returning).
        public void AddCompositeProjection(string name, Action<IComplianceCompositeBuilder> configure)
            => _options.Projections.CompositeProjectionFor(name,
                composite => configure(new ComplianceCompositeBuilder(composite)));
    }

    internal class ComplianceCompositeBuilder : IComplianceCompositeBuilder
    {
        private readonly Polecat.Projections.PolecatCompositeProjection _composite;

        public ComplianceCompositeBuilder(Polecat.Projections.PolecatCompositeProjection composite)
        {
            _composite = composite;
        }

        public void Snapshot<TDoc>(int stageNumber) where TDoc : notnull
            => _composite.Snapshot<TDoc>(stageNumber);

        /// <summary>#1147 / jasperfx#684. The upstream member has a throwing default.</summary>
        public void KeepUnchangedMembers() => _composite.KeepUnchangedMembers = true;

        /// <summary>
        ///     #704 / jasperfx#917 — add an arbitrary projection to a composite stage, which the async
        ///     phantom-deletion fact needs for its stage-2 recorder. The upstream member has a THROWING
        ///     default, so leaving it unimplemented would have surfaced as a failed fact rather than a
        ///     compile error.
        /// </summary>
        public void Add(ProjectionBase projection, int stageNumber)
            => _composite.Add((IProjectionSource<IDocumentSession, IQuerySession>)projection, stageNumber);

        /// <summary>
        ///     #1283 / jasperfx#1527 — a single-tag projection as a composite member. The upstream member has a
        ///     throwing default.
        /// </summary>
        public void AddSingleTagProjection<TDoc, TTag, TId>(int stageNumber)
            where TDoc : notnull where TTag : notnull where TId : notnull
            => _composite.Add(new Polecat.Projections.SingleTagProjection<TDoc, TTag, TId>(), stageNumber);
    }

    internal class PolecatComplianceBatch : IComplianceBatch
    {
        private readonly IBatchedQuery _batch;

        public PolecatComplianceBatch(IBatchedQuery batch)
        {
            _batch = batch;
        }

        public Task<bool> EventsExist(EventTagQuery query) => _batch.EventsExist(query);

        public Task<IEventBoundary<T>> FetchForWritingByTags<T>(EventTagQuery query) where T : class
            => _batch.FetchForWritingByTags<T>(query);

        // jasperfx#1466: the batched rows of the fetch matrix
        public Task<IEventStream<T>> FetchForWriting<T>(Guid id) where T : class
            => _batch.Events.FetchForWriting<T>(id);

        public Task<IEventStream<T>> FetchForWriting<T>(Guid id, long expectedVersion) where T : class
            => _batch.Events.FetchForWriting<T>(id, expectedVersion);

        public Task<IEventStream<T>> FetchForExclusiveWriting<T>(Guid id) where T : class
            => _batch.Events.FetchForExclusiveWriting<T>(id);

        public Task<T?> FetchLatest<T>(Guid id) where T : class => _batch.Events.FetchLatest<T>(id);

        public Task<IEventStream<T>> FetchForWriting<T>(string key) where T : class
            => _batch.Events.FetchForWriting<T>(key);

        public Task<IEventStream<T>> FetchForWriting<T>(string key, long expectedVersion) where T : class
            => _batch.Events.FetchForWriting<T>(key, expectedVersion);

        public Task<IEventStream<T>> FetchForExclusiveWriting<T>(string key) where T : class
            => _batch.Events.FetchForExclusiveWriting<T>(key);

        public Task<T?> FetchLatest<T>(string key) where T : class => _batch.Events.FetchLatest<T>(key);

        // #1250 / jasperfx#1472: the batched tag reads, under the same names on Polecat's IBatchEvents
        public Task<IReadOnlyList<IEvent>> QueryByTags(EventTagQuery query) => _batch.Events.QueryByTags(query);

        public Task<T?> AggregateByTags<T>(EventTagQuery query) where T : class
            => _batch.Events.AggregateByTags<T>(query);

        // marten#6412 item 6 (JasperFx 3.42): a document load beside the tag reads, through the typed overloads
        public Task<T?> Load<T>(object id) where T : class => id switch
        {
            Guid guid => _batch.Load<T>(guid),
            string text => _batch.Load<T>(text),
            int number => _batch.Load<T>(number),
            long number => _batch.Load<T>(number),
            _ => throw new ArgumentOutOfRangeException(nameof(id), id,
                "The compliance batch loads documents by Guid, string, int or long id")
        };

        public Task Execute(CancellationToken token = default) => _batch.Execute(token);
    }
}
