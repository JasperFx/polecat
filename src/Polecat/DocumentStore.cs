using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Polecat.Events;
using Polecat.Internal;
using Polecat.Internal.Sessions;
using Polecat.Schema.Identity.Sequences;
using Polecat.Storage;

namespace Polecat;

/// <summary>
///     The main entry point for Polecat. Creates and manages document sessions.
///     Typically created via DocumentStore.For() and registered as a singleton.
/// </summary>
public partial class DocumentStore : IDocumentStore
{
    private readonly ConnectionFactory _connectionFactory;
    private readonly DocumentProviderRegistry _providers;
    private readonly DocumentTableEnsurer _tableEnsurer;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, DocumentTableEnsurer> _tableEnsurers =
        new(StringComparer.OrdinalIgnoreCase);

    // #725: DeadLetterEvent is registered below but named by no consumer code, so the trimmer

    // has nothing to keep its Id property alive and DocumentMapping's identity probe fails

    // under Native AOT -- taking the entire store down with it, from this constructor.

    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicProperties, typeof(DeadLetterEvent))]

    public DocumentStore(StoreOptions options)
    {
        Options = options ?? throw new ArgumentNullException(nameof(options));
        options.BindSerializerToStorage();
        options.ApplyRestoredV5Defaults();

        // jasperfx#1016 / wolverine#4986: SqlClient never reports DbException.IsTransient, so tell
        // JasperFx which SQL Server errors are transient for ShardFailure.IsTransient. Once per process.
        Resilience.SqlServerTransientFailures.EnsureRegistered();

        _connectionFactory = options.CreateConnectionFactory();
        _providers = new DocumentProviderRegistry(options);
        Database = new PolecatDatabase(options);
        // #1214: first-use DDL on the store's own connection goes to this database's MigrationLogger
        _tableEnsurer = new DocumentTableEnsurer(_connectionFactory, options, Database);
        _tableEnsurer.SetProviderRegistry(_providers);
        // #273: sessions surface the database through Weasel.Storage.IStorageSession.Database.
        options.StorageDatabase = Database;

        // Wire up sequence factory for HiLo ID generation
        Sequences = new SequenceFactory(options, _connectionFactory, Database);
        _providers.SetSequenceFactory(Sequences);
        options.Providers = _providers;

        // Projection/subscription dead letters are stored as a Polecat document
        // (pc_doc_deadletterevent), mirroring Marten. Register the provider eagerly
        // so the document table is created by schema migration and the IEventDatabase
        // dead-letter count reads can LINQ-query it (jasperfx#356).
        //
        // ⚠️ #725: this is the ONE document type Polecat registers that no consumer code mentions,
        // and under Native AOT that difference was fatal to the WHOLE STORE. DocumentMapping finds
        // the identity by reflecting over the type's public properties; nothing statically reads
        // DeadLetterEvent.Id (the store assigns it, the daemon reads it, both reflectively), so the
        // trimmer removed it and this line threw "must have a public property named 'Id'" --
        // from the CONSTRUCTOR, so every document write, every read, every event append and every
        // aggregation failed, not merely the dead-letter path. Found by Polecat.AotRuntimeSmoke on
        // its first run; see the DynamicDependency on this constructor, which is what preserves it.
        _providers.GetProvider<DeadLetterEvent>();

        // Validate + eagerly register RANGE-partitioned document types (#211) so their partition
        // function/scheme and table are created and rolled forward by schema migration at activation.
        _providers.ConfigurePartitionedDocuments();

        // #561 / jasperfx#752: register the TARGET event type of every upcast transformation. An
        // upcast row can be read before this deployment has ever appended the new type, and without
        // a mapping there is nothing to wrap the transformed payload in.
        options.EventGraph.RegisterUpcastTargetTypes();

        // Back-reference so a database can open sessions for the dead-letter document store/queries (it
        // has no store/session of its own otherwise). #871: on the options, so a tenant database gets it.
        options.Store = this;

        // Wire the database so per-tenant partitioning can SPLIT physical partitions at runtime (polecat#171).
        options.EventGraph.AttachTenantPartitionDatabase(Database);

        // Initialize default tenancy if not already configured
        Options.Tenancy ??= new DefaultTenancy(_connectionFactory, Database);

        // Auto-discover aggregate types with source-generated evolvers
        options.Projections.DiscoverGeneratedEvolvers(AppDomain.CurrentDomain.GetAssemblies());

        // #1183 (jasperfx#1349): register each aggregate projection's strong-typed identity as a DCB tag type, when
        // EventStoreOptions.AutoDiscoverTagTypes is on. Before anything reads the tag types: the wide-key warning
        // and the schema build their tag tables from them, and AssertValidity refuses a projection grouped by a tag
        // type that is not registered.
        // #1237: an identity wrapping a value no tag table can hold is passed over and logged rather than registered,
        // and a tag type registered some other way that no tag table can hold is refused here, not at schema build.
        var tagDiscoveryLogger =
            options.DotNetLogger ?? options.LogFactory?.CreateLogger(typeof(DocumentStore)) ?? NullLogger.Instance;
        options.EventGraph.DiscoverTagTypesFrom(
            options.EventGraph.ProjectionsForTagDiscovery(options.Projections.All, tagDiscoveryLogger),
            tagDiscoveryLogger);
        options.EventGraph.AssertTagTypesAreSupported();

        // Fail fast on an incoherent per-tenant partitioning configuration (#163 Phase 1).
        options.EventGraph.AssertTenantPartitioningValidity();

        // #1057: your own tables partitioned per tenant, on the store's tenant partition scheme
        options.Storage.ApplyTenantPartitioning();

        // Fail fast on a masking rule that could only ever appear to work (#860)
        options.EventGraph.AssertMaskingRulesCanRun();

        // #935: the keys UseUnicodeKeys declares past SQL Server's index limit. Managed tenant partitioning
        // is covered since #1042 (EventGraph.TenantPartitionManager widens the registry).
        if (options.Advanced.UseUnicodeKeys)
        {
            Storage.UnicodeKeys.WarnAboutWideKeys(options, _providers.ConfiguredMappings());
        }

        // Initialize projection graph - builds async shard registry
        options.Projections.AssertValidity(options);

        // #1131 (marten#6150): a natural key of the stream identity's own type can't be fetched by
        // jasperfx#1533: the shared check, in ProjectionGraph since JasperFx 3.39
        options.Projections.AssertNaturalKeysAreNotStreamIdentities(options.Events.StreamIdentity);

        // #1153 (marten#6186): a version-bumped aggregate started from the prior version's mark would have no history
        // jasperfx#1533: the shared check. A composite member keeps its own version under KeepUnchangedMembers (#1147),
        // so only its members above version 1 are refused, and an inline composite is left alone.
        options.Projections.AssertNoPriorVersionMarkOnVersionedAggregates("Polecat",
            "https://github.com/JasperFx/polecat/issues/1055", compositeMembersKeepTheirOwnVersions: true);

        // #1134 (marten#6144): name each Inline projection whose RaiseSideEffects() now runs inside every save
        options.EventGraph.WarnAboutInlineSideEffects(options.DotNetLogger
                                                      ?? options.LogFactory?.CreateLogger(typeof(DocumentStore))
                                                      ?? NullLogger.Instance);

        Advanced = new AdvancedOperations(this);
    }

    public StoreOptions Options { get; }
    public AdvancedOperations Advanced { get; }

    /// <summary>
    ///     The Weasel database for schema management (default tenant).
    /// </summary>
    public PolecatDatabase Database { get; }

    /// <summary>
    ///     The sequence factory for HiLo ID generation.
    /// </summary>
    internal SequenceFactory Sequences { get; }

    /// <summary>
    ///     The event graph configuration and registry.
    /// </summary>
    internal EventGraph Events => Database.Events;

    // #1131: read through the projection graph, which caches the array, so that a projection registered on the fly
    // by a first fetch by natural key is picked up
    internal IInlineProjection<IDocumentSession>[] InlineProjections => Options.Projections.BuildInlineProjections();

    /// <summary>
    ///     #591 — the projection coordinator built over THIS store, if the host registered one.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Set by <c>Polecat.Events.Daemon.Coordination.ProjectionCoordinator</c>'s constructor,
    ///         which already receives the store it coordinates. The store cannot go the other way and
    ///         resolve a coordinator out of DI — it has no container, and an ancillary store's
    ///         coordinator is registered under a marker-typed interface only its own registration
    ///         knows the name of.
    ///     </para>
    ///     <para>
    ///         It exists for exactly one read: <c>GetProjectionStatusesAsync</c> reports
    ///         <see cref="JasperFx.Descriptors.ShardStatus.State" /> from the running daemon when one
    ///         is reachable, and <c>Unknown</c> when none is. Null here is the second case, and it is
    ///         a real operational situation rather than a gap — <c>DaemonMode.ExternallyManaged</c>, a
    ///         monitoring console in another process, and a hand-built store all land on it.
    ///     </para>
    /// </remarks>
    internal JasperFx.Events.Daemon.IProjectionCoordinator? Coordinator { get; private set; }

    /// <summary>
    ///     #591 — attach the coordinator that was built over this store. Called once, from the
    ///     coordinator's own constructor.
    /// </summary>
    internal void AttachCoordinator(JasperFx.Events.Daemon.IProjectionCoordinator coordinator)
        => Coordinator = coordinator;

    internal DocumentProvider GetProvider(Type documentType) => _providers.GetProvider(documentType);

    /// <summary>
    ///     Create a DocumentStore with inline configuration.
    /// </summary>
    public static DocumentStore For(Action<StoreOptions> configure)
    {
        var options = new StoreOptions();
        configure(options);
        return new DocumentStore(options);
    }

    /// <summary>
    ///     Create a DocumentStore with just a connection string.
    /// </summary>
    public static DocumentStore For(string connectionString)
    {
        return For(opts => opts.ConnectionString = connectionString);
    }

    private ConnectionFactory ResolveConnectionFactory(string tenantId)
    {
        return Options.Tenancy!.GetConnectionFactory(tenantId);
    }

    /// <summary>
    ///     Resolve the connection for a session, honouring an explicit
    ///     <see cref="SessionOptions.Database" /> binding before falling back to tenant routing.
    ///     polecat#514.
    /// </summary>
    private ConnectionFactory ResolveConnectionFactory(SessionOptions options)
    {
        AssertTenantIsValid(options);

        return options.Database != null
            ? new ConnectionFactory(options.Database.ConnectionString, Options)
            : ResolveConnectionFactory(options.TenantId);
    }

    private DocumentTableEnsurer ResolveTableEnsurer(SessionOptions options) =>
        options.Database == null
            ? ResolveTableEnsurer(options.TenantId)
            : EnsurerFor(options.Database.ConnectionString, options.Database);

    /// <summary>
    ///     Mirrors Marten's <c>DocumentStore.AssertTenantOrDatabaseIdentifierIsValid</c> and the
    ///     matching guard in <c>SessionOptions.Initialize</c>: with the default tenant disabled,
    ///     asking for a session or daemon without a tenant is a configuration error, not a fallback.
    /// </summary>
    private void AssertTenantIsValid(SessionOptions options)
    {
        if (options.AllowAnyTenant) return;
        AssertTenantOrDatabaseIdentifierIsValid(options.TenantId);
    }

    private void AssertTenantOrDatabaseIdentifierIsValid(string? tenantIdOrDatabaseIdentifier)
    {
        if (Options.DefaultTenantUsageEnabled) return;

        if (string.IsNullOrEmpty(tenantIdOrDatabaseIdentifier)
            || tenantIdOrDatabaseIdentifier == JasperFx.StorageConstants.DefaultTenantId)
        {
            throw new JasperFx.Events.DefaultTenantUsageDisabledException();
        }
    }

    internal DocumentTableEnsurer ResolveTableEnsurer(string tenantId)
    {
        var factory = ResolveConnectionFactory(tenantId);
        // For default tenancy, the factory is the same so we reuse the shared ensurer
        if (ReferenceEquals(factory, _connectionFactory)) return _tableEnsurer;

        var ensurer = EnsurerFor(factory.ConnectionString);

        // #1214: the tenant's database, whose MigrationLogger gets this ensurer's DDL. Resolving the tenant's
        // connection just now put it in the tenancy's cache, so this is a lookup, and only on first use.
        if (!ensurer.HasDatabase)
        {
            ensurer.AttachDatabase(Options.Tenancy!.GetDatabase(tenantId));
        }

        return ensurer;
    }

    /// <summary>
    ///     One <see cref="DocumentTableEnsurer" /> per database, cached for the life of the store.
    ///     The ensurer memoizes which tables it has already checked, so handing out a fresh one per
    ///     session would re-run the existence checks on every call — cheap once, but the async
    ///     daemon opens a session per batch per tenant database. #514. The default database maps to
    ///     the store's shared ensurer so daemon batches (#538) and regular sessions warm the same
    ///     memoization. Internal so <see cref="Events.Daemon.PolecatProjectionBatch" /> can resolve
    ///     the ensurer for the database it is bound to instead of constructing one per batch.
    /// </summary>
    /// <param name="connectionString"></param>
    /// <param name="database">
    ///     #1214: the database behind <paramref name="connectionString" />, when the caller knows it, so the
    ///     ensurer's DDL goes to its <c>MigrationLogger</c>. The default database's ensurer always uses
    ///     <see cref="Database" />.
    /// </param>
    internal DocumentTableEnsurer EnsurerFor(string connectionString, PolecatDatabase? database = null)
    {
        if (string.Equals(connectionString, _connectionFactory.ConnectionString,
                StringComparison.OrdinalIgnoreCase))
        {
            return _tableEnsurer;
        }

        var ensurer = _tableEnsurers.GetOrAdd(connectionString, cs =>
        {
            var created = new DocumentTableEnsurer(new ConnectionFactory(cs, Options), Options);
            created.SetProviderRegistry(_providers);
            return created;
        });

        if (database != null)
        {
            ensurer.AttachDatabase(database);
        }

        return ensurer;
    }

    /// <summary>
    ///     #1095: the whole configured schema was just applied to the database behind
    ///     <paramref name="connectionString" />, so its sessions don't check the event store schema again.
    /// </summary>
    internal void MarkEventStoreSchemaApplied(string connectionString)
    {
        EnsurerFor(connectionString).MarkEventStoreEnsured();
    }

    /// <summary>
    ///     Everything that memoizes "this table exists", for after those tables have been dropped.
    /// </summary>
    internal void ForgetEnsuredTables()
    {
        _tableEnsurer.ForgetEnsuredTables();
        foreach (var ensurer in _tableEnsurers.Values)
        {
            ensurer.ForgetEnsuredTables();
        }

        Sequences.ForgetEnsuredTables();
    }

    public IDocumentSession LightweightSession()
    {
        return LightweightSession(new SessionOptions());
    }

    public IDocumentSession LightweightSession(SessionOptions options)
    {
        var factory = ResolveConnectionFactory(options);
        var ensurer = ResolveTableEnsurer(options);
        var timeout = options.Timeout ?? Options.CommandTimeout;
        var lifetime = new TransactionalConnection(
            factory, timeout, options.IsolationLevel, Options.ResiliencePipeline);
        return new LightweightSession(
            Options,
            lifetime,
            _providers,
            ensurer,
            Events,
            InlineProjections,
            options.TenantId,
            options.Listeners,
            options.CommitListeners);
    }

    /// <summary>
    ///     A lightweight session that holds <b>no</b> connection between commands — every read opens
    ///     one, runs, and closes it — for the async daemon's projection batch (#683).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>Intended for a caller that never commits through the session.</b> Until a
    ///         transaction is begun there is no held connection, so two reads are not isolated from each
    ///         other — see <see cref="Internal.Sessions.OnDemandTransactionalConnection" />, which
    ///         switches to the pinned behaviour if anyone does begin one.
    ///         <see cref="Events.Daemon.PolecatProjectionBatch" /> is exactly that caller: it drains
    ///         each session's work tracker and executes every operation itself, on one connection and
    ///         one transaction of its own, so a per-tenant session is only ever a place to read an
    ///         existing projected document from and a place to queue writes onto.
    ///     </para>
    ///     <para>
    ///         Why it exists: the batch creates one session per tenant it writes under and keeps them
    ///         all alive until it commits. A <see cref="Internal.Sessions.TransactionalConnection" /> opens on
    ///         its session's first read and holds that connection for the session's life, so a
    ///         conjoined store whose batch spans more tenants than the pool has connections deadlocks
    ///         — every tenant session holding one, the batch's own commit waiting for the next. The
    ///         default pool is 100, so this began at 101 co-located tenants in one batch and presented
    ///         as "Timeout expired. The timeout period elapsed prior to obtaining a connection from the
    ///         pool", with the daemon simply never catching up.
    ///     </para>
    /// </remarks>
    internal IDocumentSession LightweightSessionWithoutHeldConnection(SessionOptions options)
    {
        var factory = ResolveConnectionFactory(options);
        var ensurer = ResolveTableEnsurer(options);
        var timeout = options.Timeout ?? Options.CommandTimeout;
        var lifetime = new OnDemandTransactionalConnection(
            factory, timeout, options.IsolationLevel, Options.ResiliencePipeline);
        return new LightweightSession(
            Options,
            lifetime,
            _providers,
            ensurer,
            Events,
            InlineProjections,
            options.TenantId,
            options.Listeners,
            options.CommitListeners);
    }

    /// <summary>
    ///     Open a lightweight session scoped to <paramref name="tenantId" /> (#682 / jasperfx#898) —
    ///     the shorthand for <c>LightweightSession(new SessionOptions { TenantId = tenantId })</c>.
    /// </summary>
    public IDocumentSession LightweightSession(string tenantId)
    {
        return LightweightSession(new SessionOptions { TenantId = tenantId });
    }

    public IDocumentSession IdentitySession()
    {
        return IdentitySession(new SessionOptions());
    }

    public IDocumentSession IdentitySession(SessionOptions options)
    {
        var factory = ResolveConnectionFactory(options);
        var ensurer = ResolveTableEnsurer(options);
        var timeout = options.Timeout ?? Options.CommandTimeout;
        var lifetime = new TransactionalConnection(
            factory, timeout, options.IsolationLevel, Options.ResiliencePipeline);
        return new IdentityMapDocumentSession(
            Options,
            lifetime,
            _providers,
            ensurer,
            Events,
            InlineProjections,
            options.TenantId,
            options.Listeners,
            options.CommitListeners);
    }

    public IQuerySession QuerySession()
    {
        return QuerySession(new SessionOptions());
    }

    /// <inheritdoc cref="LightweightSession(string)" />
    public IQuerySession QuerySession(string tenantId)
    {
        return QuerySession(new SessionOptions { TenantId = tenantId });
    }

    public IQuerySession QuerySession(SessionOptions options)
    {
        var factory = ResolveConnectionFactory(options);
        var ensurer = ResolveTableEnsurer(options);
        var timeout = options.Timeout ?? Options.CommandTimeout;
        var lifetime = new AutoClosingLifetime(factory, timeout);
        return new Internal.QuerySession(
            Options,
            lifetime,
            _providers,
            ensurer,
            Events,
            options.TenantId)
        {
            TenantScope = options.TenantScope
        };
    }

    public IDocumentSession OpenSession(SessionOptions options)
    {
        return options.Tracking switch
        {
            DocumentTracking.IdentityOnly => IdentitySession(options),
            _ => LightweightSession(options)
        };
    }

    public async Task<IDocumentSession> OpenSessionAsync(SessionOptions options, CancellationToken token = default)
    {
        var factory = ResolveConnectionFactory(options);
        var ensurer = ResolveTableEnsurer(options);
        var timeout = options.Timeout ?? Options.CommandTimeout;
        var lifetime = new TransactionalConnection(
            factory, timeout, options.IsolationLevel, Options.ResiliencePipeline);

        // #1003 (marten#5881): the connection is opened and the transaction begun before the caller has a
        // session to dispose, so a failure anywhere up to the return -- SQL Server refusing the isolation level,
        // or the token cancelled after the open -- has to give the connection back here or nowhere.
        try
        {
            if (lifetime.HoldsTransactionForSession)
            {
                await lifetime.BeginTransactionAsync(token).ConfigureAwait(false);
            }

            return options.Tracking switch
            {
                DocumentTracking.IdentityOnly => new IdentityMapDocumentSession(
                    Options, lifetime, _providers, ensurer, Events, InlineProjections, options.TenantId,
                    options.Listeners, options.CommitListeners),
                _ => new LightweightSession(
                    Options, lifetime, _providers, ensurer, Events, InlineProjections, options.TenantId,
                    options.Listeners, options.CommitListeners)
            };
        }
        catch (Exception)
        {
            await lifetime.DisposeAfterFailureAsync().ConfigureAwait(false);
            throw;
        }
    }

    public void Dispose()
    {
        // Nothing to dispose at the store level currently
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}
