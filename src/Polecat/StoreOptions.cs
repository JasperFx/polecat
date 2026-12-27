using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Fetching;
using JasperFx.Events.Tags;
using JasperFx.Events.Upcasting;
using Polly;
using Polecat.Events;
using Polecat.Internal;
using Polecat.Projections;
using Polecat.Resilience;
using Polecat.Schema.Identity.Sequences;
using Polecat.Serialization;
using Polecat.Internal.OpenTelemetry;
using Microsoft.Extensions.Logging;
using Polecat.Logging;
using Polecat.Metadata;
using Polecat.Storage;
using Weasel.Core;
using Weasel.Core.Migrations;

namespace Polecat;

/// <summary>
///     Configuration options for a Polecat DocumentStore.
/// </summary>
public class StoreOptions
{
    public const int DefaultTimeout = 30;

    private string _connectionString = string.Empty;
    private string _databaseSchemaName = "dbo";
    private ISerializer? _serializer;
    private Weasel.Storage.IStorageSerializer? _storageSerializer;
    private AutoCreate? _autoCreate;

    public StoreOptions()
    {
        Policies = new StorePolicies(this);
        Storage = new StorageFeatures(this);
        EventGraph = new EventGraph(this);
        Events.EventGraph = EventGraph;
        Projections = new PolecatProjectionOptions(EventGraph);
        Projections.SetStoreOptions(this);
        Events.ProjectionOptions = Projections;

        // marten#6003 / #1053: Polecat 6 parks a failing identity of an async projection instead of skipping the
        // event. A projection that can't park (an event or flat table projection, a composite, a multi-stream
        // projection that can only be scanned) pauses instead. RestoreV5Defaults() puts skip back.
        Projections.Errors.ApplyErrors = JasperFx.Events.Daemon.ProjectionErrorAction.Park;
        Projections.Errors.SerializationErrors = JasperFx.Events.Daemon.ProjectionErrorAction.Park;

        ResiliencePipeline = new ResiliencePipelineBuilder().AddPolecatDefaults().Build();
        DaemonResiliencePipeline = new ResiliencePipelineBuilder().AddPolecatDaemonDefaults().Build();
    }

    /// <summary>
    ///     The event graph configuration and registry. Created at construction time
    ///     so projections can register event types during configuration.
    /// </summary>
    public EventGraph EventGraph { get; }

    /// <summary>
    ///     The connection string to the SQL Server database.
    /// </summary>
    public string ConnectionString
    {
        get => _connectionString;
        set => _connectionString = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>
    ///     Supply the connection string to the SQL Server database. Provided for API
    ///     parity with Marten's <c>StoreOptions.Connection(string)</c> — equivalent to
    ///     setting <see cref="ConnectionString"/> directly.
    /// </summary>
    public void Connection(string connectionString)
    {
        ConnectionString = connectionString;
    }

    /// <summary>
    ///     #1206: configure every <see cref="Microsoft.Data.SqlClient.SqlConnection" /> Polecat creates from a
    ///     connection string, before it is opened. That covers the main database, every tenant database, the master
    ///     table tenancy's own database, the async daemon, and the connections Polecat hands Weasel for schema
    ///     migrations. Use it for credentials that live on the connection rather than in the string, such as
    ///     <see cref="Microsoft.Data.SqlClient.SqlConnection.AccessTokenCallback" /> from an Azure
    ///     <c>TokenCredential</c> for a specific identity.
    /// </summary>
    /// <remarks>
    ///     A second call replaces the first. The <c>Authentication=Active Directory …</c> modes in the connection
    ///     string get and renew their own tokens, and need none of this.
    /// </remarks>
    /// <param name="configure">Applied to each connection right after it is created.</param>
    public void ConfigureConnections(Action<Microsoft.Data.SqlClient.SqlConnection> configure)
    {
        ConnectionConfiguration = configure ?? throw new ArgumentNullException(nameof(configure));
    }

    /// <summary>
    ///     #1206: the callback set by <see cref="ConfigureConnections" />, or null. Exposed so that an integration
    ///     opening its own connections to Polecat's databases, such as Wolverine's message store, can apply the same
    ///     credentials.
    /// </summary>
    public Action<Microsoft.Data.SqlClient.SqlConnection>? ConnectionConfiguration { get; private set; }

    /// <summary>
    ///     #1206: the one way Polecat makes a connection from a connection string, with
    ///     <see cref="ConnectionConfiguration" /> applied.
    /// </summary>
    internal Microsoft.Data.SqlClient.SqlConnection CreateConnection(string connectionString)
        => Internal.SqlConnectionSource.Create(connectionString, ConnectionConfiguration);

    /// <summary>
    ///     #1206: <paramref name="connectionString" /> with this store's connection callback, for state handed to a
    ///     static callback.
    /// </summary>
    internal Internal.SqlConnectionSource ConnectionSourceFor(string connectionString)
        => new(connectionString, ConnectionConfiguration);

    /// <summary>
    ///     Take the connection string from an existing <see cref="Microsoft.Data.SqlClient.SqlConnection" />,
    ///     such as the one Aspire's <c>AddSqlServerClient</c> registers. The connection is only read, never
    ///     opened, and is not disposed here. Only <see cref="Microsoft.Data.SqlClient.SqlConnection.ConnectionString" />
    ///     is kept: Polecat opens its own pooled connections from that string.
    /// </summary>
    /// <remarks>
    ///     The string has to be able to log in on its own, and two kinds of connection give one that
    ///     cannot. Both are refused here with an <see cref="ArgumentException" /> rather than surfacing
    ///     later as "Login failed" on the store's first query:
    ///     <list type="bullet">
    ///         <item>
    ///             A connection that has been opened, unless its string says <c>Persist Security Info=True</c>.
    ///             SqlClient removes the password from <c>ConnectionString</c> on the first open.
    ///         </item>
    ///         <item>
    ///             A connection authenticated by a <see cref="Microsoft.Data.SqlClient.SqlCredential" />,
    ///             <c>AccessToken</c> or <c>AccessTokenCallback</c>. Those live on the connection, never in
    ///             the string, and Polecat (and Weasel, for migrations) build every connection from the
    ///             string. Pass the string instead and set those on every connection Polecat makes with
    ///             <see cref="ConfigureConnections" />.
    ///         </item>
    ///     </list>
    ///     Integrated Security, and the <c>Authentication=Active Directory …</c> modes that acquire their
    ///     own token (Default, Managed Identity, Workload Identity, Interactive, …), are carried by the
    ///     string and work.
    /// </remarks>
    public void Connection(Microsoft.Data.SqlClient.SqlConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var refusal = WhyTheConnectionStringCannotLogIn(connection);
        if (refusal != null)
        {
            throw new ArgumentException(
                $"Polecat cannot use this SqlConnection: {refusal} Polecat keeps only the connection's " +
                "ConnectionString and opens its own connections from it. Pass the full connection string " +
                "instead (opts.Connection(string), e.g. from builder.Configuration.GetConnectionString(...)), " +
                "or use a form of authentication the string carries by itself: a password with " +
                "Persist Security Info=True, Integrated Security, or Authentication=Active Directory Default / " +
                "Managed Identity. For an AccessTokenCallback, AccessToken or SqlCredential, pass the string " +
                "and set it on every connection with opts.ConfigureConnections(...).",
                nameof(connection));
        }

        ConnectionString = connection.ConnectionString;
    }

    private static string? WhyTheConnectionStringCannotLogIn(Microsoft.Data.SqlClient.SqlConnection connection)
    {
        if (connection.Credential != null)
        {
            return "it is authenticated by a SqlCredential, which SqlConnection.ConnectionString does not carry.";
        }

        if (connection.AccessToken != null)
        {
            return "it is authenticated by an AccessToken, which SqlConnection.ConnectionString does not carry.";
        }

        if (connection.AccessTokenCallback != null)
        {
            return "it is authenticated by an AccessTokenCallback, which SqlConnection.ConnectionString does not carry.";
        }

        var builder = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(connection.ConnectionString);
        if (builder.IntegratedSecurity || string.IsNullOrEmpty(builder.UserID) || !string.IsNullOrEmpty(builder.Password))
        {
            return null;
        }

        // A User ID with no password only means something is missing for the modes that log in with
        // one. Managed Identity, for one, puts a client id in User ID and needs nothing else.
        var needsPassword = builder.Authentication switch
        {
            Microsoft.Data.SqlClient.SqlAuthenticationMethod.NotSpecified => true,
            Microsoft.Data.SqlClient.SqlAuthenticationMethod.SqlPassword => true,
            Microsoft.Data.SqlClient.SqlAuthenticationMethod.ActiveDirectoryServicePrincipal => true,
#pragma warning disable CS0618 // ActiveDirectoryPassword is obsolete, but still a mode a string can name
            Microsoft.Data.SqlClient.SqlAuthenticationMethod.ActiveDirectoryPassword => true,
#pragma warning restore CS0618
            _ => false
        };

        return needsPassword
            ? $"its connection string has User ID '{builder.UserID}' but no password. SqlClient removes the " +
              "password from SqlConnection.ConnectionString once a connection has been opened, unless the " +
              "string says Persist Security Info=True."
            : null;
    }

    /// <summary>
    ///     The default database schema name. Defaults to "dbo".
    /// </summary>
    public string DatabaseSchemaName
    {
        get => _databaseSchemaName;
        set => _databaseSchemaName = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>
    ///     A logical name for this store, used to build a distinct <see cref="JasperFx.Events.IEventStore" />
    ///     identity (and the store-usage descriptor) so multiple Polecat stores in one application are
    ///     distinguishable. Defaults to "Main"; ancillary stores registered via <c>AddPolecatStore&lt;T&gt;</c>
    ///     set this to the marker type name. Mirrors Marten's <c>StoreOptions.StoreName</c>.
    /// </summary>
    public string StoreName { get; set; } = "Main";

    private string? _eventModelName;

    /// <summary>
    ///     The Event Model this store's derived slices contribute to. Null — the default — means the
    ///     shared default model, so a host that never names a model is unaffected.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <c>EventModelDiscovery.Assemble</c> groups descriptors by model NAME before merging
    ///         slices, so this has to match what the host's other sources call it. A host that calls
    ///         <c>AddEventModel("Something", …)</c> while a store keeps the default assembles TWO
    ///         models — the host's declarations on one, the store's derived View slices on the other,
    ///         and neither canvas carrying both halves (gh-615).
    ///     </para>
    ///     <para>
    ///         <b>On the options rather than as a parameter to <c>AddPolecat</c> (gh-618).</b> It is a
    ///         property of the store, it is reachable from every configuration path including
    ///         <c>IConfigurePolecat</c>, and it keeps Polecat, Marten and Fisher configured the same
    ///         way. It is also read when the model is assembled rather than captured at registration,
    ///         so a later configuration pass that sets it still wins.
    ///     </para>
    /// </remarks>
    /// <exception cref="ArgumentException">
    ///     The name is empty or whitespace. An empty string is a legal model name, so accepting one
    ///     would reproduce gh-615 with a blank where the name should be — null is how you ask for the
    ///     default.
    /// </exception>
    public string? EventModelName
    {
        get => _eventModelName;
        set
        {
            if (value is not null && string.IsNullOrWhiteSpace(value))
            {
                throw new ArgumentException(
                    "An Event Model name cannot be empty or whitespace. Leave it null to contribute to "
                    + "the default model.", nameof(value));
            }

            _eventModelName = value;
        }
    }

    private IMigrationLogger _migrationLogger = new DefaultMigrationLogger();

    /// <summary>
    ///     #1215 (fisher#757): the Weasel migration logger of every database this store builds: the store's own,
    ///     every database-per-tenant database, and the database of a tenant first resolved at runtime. Each one
    ///     writes the DDL it applies here, whether from an explicit apply or on first use. Defaults to Weasel's
    ///     <see cref="DefaultMigrationLogger" /> over the console. Null is refused.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Set it while configuring the store. A database takes the logger when it is built, and the store's own
    ///         database is built with the store. A database's own <c>MigrationLogger</c> can still be replaced
    ///         afterwards, for that database only.
    ///     </para>
    ///     <para>
    ///         Marten's <c>StoreOptions</c> is itself the logger it hands every database. Polecat holds the logger
    ///         instead, so that the default stays a <see cref="DefaultMigrationLogger" />: Weasel rethrows a failed
    ///         statement only for that type, and with any other logger it calls <c>OnFailure</c> and carries on. On
    ///         first use Polecat throws the failure whatever the logger does (#1214), but an explicit apply keeps
    ///         Weasel's contract, so a logger that only records failures lets an explicit apply finish.
    ///     </para>
    /// </remarks>
    /// <exception cref="ArgumentNullException">When set to null.</exception>
    public IMigrationLogger MigrationLogger
    {
        get => _migrationLogger;
        set => _migrationLogger = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>
    ///     Whether Polecat should attempt to create or update database schema objects at runtime.
    ///     Defaults to CreateOrUpdate for development convenience.
    /// </summary>
    public AutoCreate AutoCreateSchemaObjects
    {
        get => _autoCreate ?? AutoCreate.CreateOrUpdate;
        set => _autoCreate = value;
    }

    /// <summary>
    ///     Apply host-level <see cref="JasperFxOptions" /> (registered via
    ///     <c>AddJasperFx</c>) to this store before the <see cref="DocumentStore" /> is
    ///     constructed. Called from both the primary (<c>AddPolecat</c>) and ancillary
    ///     (<c>AddPolecatStore&lt;T&gt;</c>) registration paths. Mirrors Marten's
    ///     <c>StoreOptions.ReadJasperFxOptions</c>.
    /// </summary>
    /// <summary>
    ///     #345: buffered copy of <see cref="JasperFxOptions.ApplicationAssemblyReuseWarning" /> (jasperfx#543 /
    ///     GH-3521). Non-null only when this host adopted an earlier host's process-pinned application
    ///     assembly that differs from its own registration assembly — the quiet, order-dependent failure
    ///     mode in a multi-host test process. <see cref="Internal.PolecatActivator" /> logs it once at
    ///     startup. JasperFx only detects the condition; consumers surface it.
    /// </summary>
    internal string? ApplicationAssemblyReuseWarning { get; set; }

    internal void ReadJasperFxOptions(JasperFxOptions? options)
    {
        if (options == null) return;

        // CritterWatch / advanced-tooling opt-in: when the JasperFx host turns on
        // EnableAdvancedTracking, every Polecat DocumentStore in the container
        // (primary + ancillary) opts into extended progression tracking so downstream
        // tools (CritterWatch in particular) see the richer per-shard state.
        if (options.EnableAdvancedTracking)
        {
            Events.EnableExtendedProgressionTracking = true;
        }

        // #345: buffer JasperFx's GH-3521 application-assembly-reuse warning so PolecatActivator can
        // log it once at startup. ??= so the first non-null value (primary or ancillary path) wins and
        // a later null never clobbers it.
        ApplicationAssemblyReuseWarning ??= options.ApplicationAssemblyReuseWarning;

        // #1180 (marten#6196): the profile's failure mode, unless this store set its own
        _resourceMigrationFailureMode ??= options.ActiveProfile.ResourceMigrationFailureMode;
    }

    private ResourceMigrationFailureMode? _resourceMigrationFailureMode;

    /// <summary>
    ///     #1180 (marten#6196): whether a failure to apply schema changes at startup, such as losing the migration
    ///     lock to another replica during a rolling deploy, aborts startup. Defaults to
    ///     <see cref="JasperFx.ResourceMigrationFailureMode.FailFast" />. Under
    ///     <see cref="JasperFx.ResourceMigrationFailureMode.ContinueOnFailures" /> the failure is logged and startup
    ///     continues, and the <c>IInitialData</c> seeders are skipped, because the schema they would write to may not be
    ///     the configured one yet.
    /// </summary>
    /// <remarks>
    ///     Left unset, it comes from the active JasperFx profile (<c>JasperFxOptions.ActiveProfile</c>, configured with
    ///     <c>AddJasperFx()</c>); set it here to override the profile for this store. It's read by the startup activator
    ///     (<c>ApplyAllDatabaseChangesOnStartup()</c>), not by <c>PolecatDatabase.ResourceMigrationFailureMode</c>, which
    ///     stays at <c>FailFast</c> so that a lost lock reaches the activator as a failure.
    /// </remarks>
    public ResourceMigrationFailureMode ResourceMigrationFailureMode
    {
        get => _resourceMigrationFailureMode ?? ResourceMigrationFailureMode.FailFast;
        set => _resourceMigrationFailureMode = value;
    }

    /// <summary>
    ///     Default command timeout in seconds.
    /// </summary>
    public int CommandTimeout { get; set; } = DefaultTimeout;

    /// <summary>
    ///     Configure the event store options.
    /// </summary>
    public EventStoreOptions Events { get; } = new();

    /// <summary>
    ///     Configure projections for the event store.
    /// </summary>
    public PolecatProjectionOptions Projections { get; }

    /// <summary>
    ///     Settings for the async projection daemon.
    /// </summary>
    public DaemonSettings DaemonSettings { get; } = new();

    /// <summary>
    ///     Global default settings for HiLo sequence identity generation.
    ///     Applied to all numeric-id document types unless overridden by [HiloSequence] attribute.
    /// </summary>
    public HiloSettings HiloSequenceDefaults { get; } = new();

    /// <summary>
    ///     Configure document schema mappings including sub-class hierarchies.
    /// </summary>
    public SchemaConfiguration Schema { get; } = new();

    /// <summary>
    ///     Document storage policies (e.g., soft deletes, tenant-partitioned documents).
    /// </summary>
    public StorePolicies Policies { get; }

    /// <summary>
    ///     Store settings most applications never touch, such as
    ///     <see cref="AdvancedOptions.UseUnicodeKeys" /> (#935).
    /// </summary>
    public AdvancedOptions Advanced { get; } = new();

    /// <summary>
    ///     #935: the SQL type of a key or metadata column that holds text the application supplies, at
    ///     <paramref name="length" /> characters.
    /// </summary>
    internal string KeyText(int length = KeyColumns.Width) => KeyColumns.Text(Advanced.UseUnicodeKeys, length);

    /// <summary>
    ///     #935: how to bind a value compared against one of those columns.
    /// </summary>
    internal System.Data.SqlDbType KeyDbType => KeyColumns.DbType(Advanced.UseUnicodeKeys);

    /// <summary>
    ///     True when anything in this store stores documents conjoined — a conjoined event store, the
    ///     store-wide document policy, or any single type's opt-in (#682).
    /// </summary>
    /// <remarks>
    ///     For the handful of decisions that are genuinely session-wide rather than per document type,
    ///     <see cref="Internal.NestedTenantSession" />'s identity-map isolation being the one that
    ///     matters. Prefer <see cref="TenancyStyleFor" /> everywhere a document type is in hand.
    /// </remarks>
    internal bool HasAnyConjoinedDocuments
    {
        get
        {
            if (Events.TenancyStyle == TenancyStyle.Conjoined) return true;
            if (Policies.AnyMultiTenantedDocuments) return true;

            foreach (var expression in Schema.Expressions)
            {
                if (expression is Polecat.Storage.IDocumentTenancyDeclaration { IsMultiTenanted: true }) return true;
            }

            return false;
        }
    }

    /// <summary>
    ///     The tenancy style that applies to <paramref name="documentType" />'s table — the single place
    ///     document tenancy is decided (#682 / jasperfx#898).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Three inputs, in order: the per-type opt-in
    ///         (<c>Schema.For&lt;T&gt;().MultiTenanted()</c> or
    ///         <c>Policies.ForDocument&lt;T&gt;(p =&gt; p.MultiTenanted = true)</c>), the store-wide
    ///         <c>Policies.AllDocumentsAreMultiTenanted()</c>, and finally <c>Events.TenancyStyle</c>.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b>The event store's style is the FALLBACK, not an equal input, and it is the only
    ///         reason this is not a plain lookup.</b> Before #682 a document's tenancy was
    ///         <c>Events.TenancyStyle</c> and nothing else, so every conjoined event store also had
    ///         conjoined documents. Keeping that as the default is what makes the per-type opt-in
    ///         additive: no existing store's tables change shape. It also means the opt-in can only
    ///         widen tenancy — there is deliberately no per-type way to make a document
    ///         <em>single</em>-tenanted inside a conjoined event store, because that would retype a
    ///         primary key for stores that never asked for it.
    ///     </para>
    ///     <para>
    ///         Public since 6.2 (#1221) so that an integration such as Wolverine.Polecat can ask whether a
    ///         document type, a saga for example, is stored conjoined, instead of reading this by reflection
    ///         or falling back to <c>Events.TenancyStyle</c>, which misses a per-type opt-in.
    ///     </para>
    /// </remarks>
    /// <param name="documentType">The document type, which need not have been registered with <c>Schema.For&lt;T&gt;()</c>.</param>
    /// <returns><see cref="TenancyStyle.Conjoined" /> when the type's table is keyed by tenant, otherwise <see cref="TenancyStyle.Single" />.</returns>
    public TenancyStyle TenancyStyleFor(Type documentType)
    {
        if (Policies.IsMultiTenanted(documentType)) return TenancyStyle.Conjoined;

        foreach (var expression in Schema.Expressions)
        {
            if (expression is Polecat.Storage.IDocumentTenancyDeclaration { IsMultiTenanted: true } declaration
                && declaration.MappedType == documentType)
            {
                return TenancyStyle.Conjoined;
            }
        }

        return Events.TenancyStyle;
    }

    /// <summary>
    ///     Global session listeners applied to all sessions.
    /// </summary>
    public List<IDocumentSessionListener> Listeners { get; } = new();

    /// <summary>
    ///     Global store-agnostic post-commit listeners applied to all sessions — #485 /
    ///     jasperfx#679's <see cref="JasperFx.Events.Documents.IDocumentCommitListener" />.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         A separate collection from <see cref="Listeners" /> rather than a widening of it,
    ///         because neither type can implement the other. Polecat's
    ///         <see cref="IDocumentSessionListener" /> also declares <c>BeforeSaveChangesAsync</c>,
    ///         which the shared contract deliberately does not abstract, and every parameter of the
    ///         two <c>AfterCommitAsync</c> signatures differs
    ///         (<see cref="IDocumentSession" /> vs <c>IDocumentSessionOperations</c>,
    ///         <see cref="IChangeSet" /> vs <c>IDocumentChangeSet</c>). Inheritance cannot bridge
    ///         that, so the alternative to a second list is asking every consumer to write the same
    ///         adapter.
    ///     </para>
    ///     <para>
    ///         Registered here on <see cref="StoreOptions" /> rather than swept out of the DI
    ///         container. A DI sweep would only serve stores built by <c>AddPolecat</c>, and
    ///         <c>new DocumentStore(options)</c> is a first-class construction path — the document
    ///         compliance fixture itself uses it — so a container-only registration would leave the
    ///         contract unreachable for exactly the callers most likely to be embedding Polecat.
    ///         It would also be a new pattern for Polecat, which does not register
    ///         <c>IDocumentSessionFactory</c> in DI at all.
    ///     </para>
    /// </remarks>
    public List<JasperFx.Events.Documents.IDocumentCommitListener> CommitListeners { get; } = new();

    /// <summary>
    ///     The store-level logger for SQL command logging and session tracking.
    ///     Defaults to NullPolecatLogger (no-op).
    /// </summary>
    public IPolecatLogger Logger { get; set; } = NullPolecatLogger.Instance;

    // The host's logging, for what happens outside any session. AddPolecat sets it, as AddMarten does
    internal ILoggerFactory? LogFactory { get; set; }

    // Mostly for tests, which want to hand over one logger rather than a factory
    internal ILogger? DotNetLogger { get; set; }

    /// <summary>
    ///     OpenTelemetry tracing and metrics configuration.
    /// </summary>
    public OpenTelemetryOptions OpenTelemetry { get; } = new();

    private JasperFx.Events.IDocumentSchemaResolver? _schema;

    /// <summary>
    ///     Resolves the database table name backing a document, projection, or event-store
    ///     table — qualified (<c>[schema].[table]</c>) or bare. The single cross-store
    ///     "where does this document live" surface (jasperfx#333) for schema inspection,
    ///     diagnostics, and projection-coordinator activity tags. (Named SchemaResolver
    ///     because <see cref="Schema"/> is already Polecat's SchemaConfiguration.)
    /// </summary>
    public JasperFx.Events.IDocumentSchemaResolver SchemaResolver
        => _schema ??= new Internal.PolecatDocumentSchemaResolver(this);

    /// <summary>
    ///     Collection of IInitialData instances that will be populated on startup
    ///     after schema migration completes.
    /// </summary>
    public InitialDataCollection InitialData { get; } = new();

    /// <summary>
    ///     Get or set the serializer. Defaults to PolecatSerializer (System.Text.Json).
    /// </summary>
    public ISerializer Serializer
    {
        get => _serializer ??= new Serializer();
        set
        {
            _serializer = value ?? throw new ArgumentNullException(nameof(value));
            _storageSerializer = null;
        }
    }

    /// <summary>
    ///     <see cref="Serializer" /> as the storage runtime uses it. The default serializer is both, and
    ///     a store tells it which storage it writes to. One of your own stays the one
    ///     <see cref="Serializer" /> hands back, and gets held to the same rules here (#879).
    /// </summary>
    internal Weasel.Storage.IStorageSerializer StorageSerializer => _storageSerializer ??= BuildStorageSerializer();

    private Weasel.Storage.IStorageSerializer BuildStorageSerializer()
    {
        var storage = Weasel.Storage.StorageSerializerAdapter.For(Serializer);

        return UseNativeJsonType && Serializer is not Polecat.Serialization.Serializer
            ? new NativeJsonStorageSerializer(storage)
            : storage;
    }

    /// <summary>
    ///     The JSON for a value that is about to be stored. Anything bound to a JSON column by hand
    ///     comes through here, and anything that isn't going to be stored should not, because this
    ///     refuses a number the column would change (#879).
    /// </summary>
    internal string ToStorageJson(object value)
    {
        var json = Serializer.ToJson(value);
        return UseNativeJsonType ? NativeJsonNumbers.ForStorage(json) : json;
    }

    /// <summary>
    ///     Called once this configuration has become a store, when <see cref="UseNativeJsonType" /> and
    ///     <see cref="Serializer" /> have both settled.
    /// </summary>
    internal void BindSerializerToStorage()
    {
        _storageSerializer = null;

        if (Serializer is Polecat.Serialization.Serializer serializer)
        {
            serializer.WritesToNativeJson = UseNativeJsonType;
        }

        // Port of marten#6351: Weasel's SystemTextJsonSerializer keeps IBinaryDocument.BinaryData out of the JSON in its
        // constructors and Configure() (weasel#956). This catches what those cannot see, a resolver assigned straight
        // onto serializer.Options. ExcludeFrom is idempotent. A custom ISerializer is its own business, and the docs
        // say so.
        if (Serializer is Weasel.Core.SystemTextJsonSerializer stj)
        {
            Weasel.Core.BinaryDocumentTypeInfoResolver.ExcludeFrom(stj.Options);
        }
    }

    private bool _restoreV5Defaults;

    /// <summary>
    ///     The part of <see cref="RestoreV5Defaults" /> that has to wait for the store, so it doesn't
    ///     matter whether that was called before or after <c>ConfigureSerialization()</c> replaced the
    ///     serializer or a projection was registered.
    /// </summary>
    internal void ApplyRestoredV5Defaults()
    {
        if (!_restoreV5Defaults) return;

        if (Serializer is Polecat.Serialization.Serializer { OutOfOrderMetadataByDefault: true } serializer
            && !serializer.Options.IsReadOnly)
        {
            serializer.Options.AllowOutOfOrderMetadataProperties = false;
        }

        foreach (var projection in Projections.All.OfType<JasperFx.Events.Projections.ProjectionBase>())
        {
            projection.GateSideEffectsBehindPriorVersion = false;
        }
    }

    /// <summary>
    ///     Put back the defaults that Polecat 6 changed, for an application that wants to upgrade with no
    ///     change in behavior and take the new defaults one at a time later. Call it first in your
    ///     configuration, and turn any one of them back on after it. The schema changes only by the nullable
    ///     event metadata and extended progression columns, which Polecat 6 creates whatever the flags say
    ///     (#1116).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     Each one is a row in the Polecat 6 migration guide. Restored settings:
    ///     <list type="bullet">
    ///       <item><see cref="OpenTelemetryOptions.EventCountersEnabled" /> &rarr; <c>false</c></item>
    ///       <item><c>AllowOutOfOrderMetadataProperties</c> &rarr; <c>false</c> on Polecat's default serializer.
    ///       Options you passed to <see cref="ConfigureSerialization(JsonSerializerOptions, EnumStorage, Casing, CollectionStorage, NonPublicMembersStorage, Action{JsonSerializerOptions})" />
    ///       are left as you set them.</item>
    ///       <item><see cref="EventStoreOptions.EnableSideEffectsOnInlineProjections" /> &rarr; <c>false</c></item>
    ///       <item><see cref="EventStoreOptions.DcbConflictScope" /> &rarr; <c>DcbConflictScope.TagValue</c></item>
    ///       <item><see cref="EventStoreOptions.EnableHighWaterSkipTracking" /> &rarr; <c>false</c> (late event
    ///       detection, <see cref="Polecat.Projections.PolecatProjectionOptions.EnableLateEventDetection" />, is
    ///       already off by default since Polecat 6.2)</item>
    ///       <item><see cref="EventStoreOptions.EnableEventRangeMarks" /> &rarr; <c>false</c></item>
    ///       <item><see cref="EventStoreOptions.EnableProjectionFloors" /> &rarr; <c>false</c></item>
    ///       <item><see cref="EventStoreOptions.EnableExtendedProgressionTracking" /> &rarr; <c>false</c>. The
    ///       extended <c>pc_event_progression</c> columns stay in the schema; the daemon stops writing them</item>
    ///       <item><see cref="EventStoreOptions.EnableParkedIdentities" /> &rarr; <c>false</c></item>
    ///       <item><see cref="EventStoreOptions.AutoDiscoverTagTypes" /> &rarr; <c>false</c>. A tag type you
    ///       register yourself still gets its tag table</item>
    ///       <item><c>Projections.Errors.ApplyErrors</c> and <c>Projections.Errors.SerializationErrors</c> &rarr;
    ///       <c>Skip</c> (Polecat 6 parks the failing identity, or pauses where it can't park)</item>
    ///       <item>
    ///         <c>GateSideEffectsBehindPriorVersion</c> &rarr; <c>false</c> on every registered projection
    ///         (JasperFx 3.0 turned it on, jasperfx#1075). JasperFx has no store-wide switch, so this is
    ///         applied when the store is built and overrides a projection's own value; to keep the gate on
    ///         for one projection, do not call this method.
    ///       </item>
    ///     </list>
    ///     </para>
    ///     <para>
    ///     Event metadata (<see cref="EventStoreOptions.EnableCorrelationId" /> and the rest),
    ///     <see cref="StorePolicies.EnableDocumentMetadataByDefault" /> and
    ///     <see cref="StorePolicies.StartIndexesByTenantId" /> are not listed because Polecat 6 kept their
    ///     Polecat 5 defaults, as Marten 10 did (#1134, marten#6144): all off, so there is nothing to restore,
    ///     and one you turned on before calling this method stays on.
    ///     </para>
    /// </remarks>
    public void RestoreV5Defaults()
    {
        Events.EnableSideEffectsOnInlineProjections = false;

        OpenTelemetry.EventCountersEnabled = false;

        Events.DcbConflictScope = Polecat.Events.DcbConflictScope.TagValue;

        Events.EnableHighWaterSkipTracking = false;
        Projections.EnableLateEventDetection = false;

        Events.EnableEventRangeMarks = false;

        Events.EnableProjectionFloors = false;

        Events.EnableExtendedProgressionTracking = false;

        Events.EnableParkedIdentities = false;

        Events.AutoDiscoverTagTypes = false;

        Projections.Errors.SkipApplyErrors = true;
        Projections.Errors.SkipSerializationErrors = true;

        _restoreV5Defaults = true;
    }

    /// <summary>
    ///     Set by ApplyAllDatabaseChangesOnStartup(). Used by the hosted service.
    /// </summary>
    internal bool ShouldApplyChangesOnStartup { get; set; }

    /// <summary>
    ///     How long anything provisioning this store's schema waits for the global migration lock before
    ///     giving up. Defaults to 30 seconds.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     #664: startup migrations serialize on a SQL Server application lock so two replicas
    ///     starting together cannot both introspect the catalog, both derive a patch from the same
    ///     state, and both run DDL. The right value is "longer than your slowest migration", which
    ///     only the application knows — hence a knob rather than a constant.
    ///     </para>
    ///     <para>
    ///     ⚠️ The floor matters more than the ceiling. Weasel's
    ///     <c>SharedLockExtensions.DefaultLockTimeoutMilliseconds</c> is 1000ms, and lock contention
    ///     is NOT retried: <c>AttainLockResult.ShouldReconnect</c> is true only for
    ///     <c>DatabaseNotAvailable</c>, so contention gets exactly one attempt and then
    ///     <see cref="Weasel.Core.Migrations.ResourceMigrationFailureMode.FailFast" /> aborts
    ///     startup. A second replica waiting out a real migration needs seconds, not one — set
    ///     this too low and the lock trades a silent DDL race for a crash loop.
    ///     </para>
    ///     <para>
    ///     A replica that still loses after waiting this long is ruled on by
    ///     <see cref="ResourceMigrationFailureMode" />, which defaults from <c>JasperFxOptions.ActiveProfile</c>
    ///     (#1180): <c>ContinueOnFailures</c> starts it against the schema the winner is applying, without running the
    ///     <c>IInitialData</c> seeders, and the default <c>FailFast</c> aborts.
    ///     </para>
    ///     <para>
    ///     #868: despite the name, this is not only about startup any more. The daemon's schema ensure and
    ///     a session's first use of the event store or of a document table take the same lock, so they
    ///     cannot collide with a migration or with each other, and they wait this long as well. A process
    ///     that has seen its schema ensured asks for nothing again, and <c>AutoCreate.None</c> never asks.
    ///     A session that has a transaction open never waits, whatever this says: see
    ///     <see cref="Internal.SchemaMigrationLock.HoldForFirstUseAsync" /> for why.
    ///     </para>
    /// </remarks>
    public TimeSpan StartupMigrationLockTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    ///     The lock everything provisioning this store's schema serializes on (#664, #868).
    /// </summary>
    internal Internal.SchemaMigrationLock BuildMigrationLock() =>
        new(DatabaseSchemaName, StartupMigrationLockTimeout, DeclaresPartitionObjects);

    /// <summary>
    ///     Whether this store declares any partitioned table: <c>pc_events</c> under archived-stream partitioning,
    ///     anything under per-tenant partitioning, or a document type with RANGE partitioning. Weasel names a
    ///     partition function and scheme after the table alone, and both belong to the database, so another store
    ///     in another schema of the same database declares the same ones, and migrations that may touch them
    ///     serialize across the whole database (#1136).
    /// </summary>
    internal bool DeclaresPartitionObjects() =>
        EventGraph.UseArchivedStreamPartitioning
        || EventGraph.AnyTenantPartitioning
        || (Providers?.AllProviders.Any(p => p.Mapping.Partitioning is not null) ?? false);

    /// <summary>
    ///     Internal access to the document provider registry. Set by DocumentStore during construction.
    /// </summary>
    internal DocumentProviderRegistry Providers { get; set; } = null!;

    // #273: back-reference to the store's PolecatDatabase (set by DocumentStore construction,
    // same pattern as Providers above) so sessions can expose it through the shared
    // Weasel.Storage.IStorageSession.Database seam.
    internal Polecat.Storage.PolecatDatabase? StorageDatabase { get; set; }

    /// <summary>
    ///     The store built from these options. Here rather than on each <see cref="Polecat.Storage.PolecatDatabase" />
    ///     because a tenancy builds its databases itself, some of them long after the store, from nothing
    ///     but these options.
    /// </summary>
    internal DocumentStore? Store { get; set; }

    /// <summary>
    ///     The Polly resilience pipeline used for all SQL execution.
    ///     Defaults to retry on transient SQL Server errors.
    /// </summary>
    internal ResiliencePipeline ResiliencePipeline { get; set; }

    /// <summary>
    ///     jasperfx#1256: the Polly pipeline the async daemon builds each projection batch through, so a batch whose
    ///     build fails transiently is built again. Separate from <see cref="ResiliencePipeline" />, which wraps the
    ///     session commands a batch build runs. See
    ///     <see cref="PolecatResiliencePipelineBuilderExtensions.AddPolecatDaemonDefaults" />.
    /// </summary>
    internal ResiliencePipeline DaemonResiliencePipeline { get; set; }

    /// <summary>
    ///     The tenancy strategy. Defaults to DefaultTenancy (single database).
    ///     Set via MultiTenantedDatabases() for separate database per tenant.
    /// </summary>
    public ITenancy? Tenancy { get; set; }

    /// <summary>
    ///     Option to enable or disable usage of the default tenant when using multi-tenanted
    ///     documents. Configuring a database-per-tenant tenancy —
    ///     <see cref="MultiTenantedDatabases" /> or <see cref="MultiTenantedMasterTable" /> — turns
    ///     this off automatically, so a session or daemon opened with no tenant fails loudly with a
    ///     <see cref="JasperFx.Events.DefaultTenantUsageDisabledException" /> rather than silently
    ///     landing on whichever database happens to back
    ///     <see cref="ConnectionString" />. A default tenant is never required to configure
    ///     database-per-tenant multi-tenancy.
    ///     <para>
    ///     Marten carries this as <c>StoreOptions.Advanced.DefaultTenantUsageEnabled</c>; Polecat
    ///     has no <c>Advanced</c> sub-object and flattens it onto <see cref="StoreOptions" />, as
    ///     with the other <c>Advanced.*</c> members it mirrors. polecat#514.
    ///     </para>
    /// </summary>
    public bool DefaultTenantUsageEnabled { get; set; } = true;

    /// <summary>
    ///     #849, marten#5750: the application's own exception transforms, so a
    ///     <see cref="Microsoft.Data.SqlClient.SqlException" /> carrying your own error number, from a
    ///     guard queued with <c>QueueSqlCommand</c> for example, can surface from a save as a typed
    ///     exception rather than as something to pick apart by number.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Consulted for what <c>SaveChangesAsync</c> and the async daemon's batch flush send, after the
    ///         failing operation's own translation and before Polecat's other ones, so a transform that matches an error
    ///         Polecat also translates replaces that translation for this store. An error nothing
    ///         claims is reported as it would have been.
    ///     </para>
    ///     <para>
    ///         Reads are not translated: Polecat reports a failed read as the
    ///         <see cref="Microsoft.Data.SqlClient.SqlException" /> it was, so these never run for one.
    ///     </para>
    ///     <para>
    ///         Marten carries this as <c>StoreOptions.Advanced.ExceptionTransforms</c>; Polecat flattens
    ///         it, as with <see cref="DefaultTenantUsageEnabled" />. Per store, never process-wide.
    ///     </para>
    /// </remarks>
    /// <example>
    ///     <code>
    ///     opts.ExceptionTransforms.IfExceptionIs&lt;SqlException&gt;()
    ///         .If(e =&gt; e.Number == 51000)
    ///         .ThenTransformTo(e =&gt; new MyDomainException(e));
    ///     </code>
    /// </example>
    public JasperFx.Core.Exceptions.ExceptionTransforms ExceptionTransforms { get; } = new();

    private Weasel.Storage.OperationBatchOptions? _operationBatchOptions;

    /// <summary>
    ///     #807: how a session's flush runs a batch through Weasel's <c>OperationBatchExecutor</c> — the
    ///     result-set walk that skips <c>NoDataReturnedCall</c> operations, the drain, the surplus guard,
    ///     and <see cref="ExceptionTransforms" /> through the listener. Built once; the listener reads
    ///     <see cref="ExceptionTransforms" /> live, so transforms registered later still apply.
    /// </summary>
    internal Weasel.Storage.OperationBatchOptions OperationBatchOptions =>
        _operationBatchOptions ??= new Weasel.Storage.OperationBatchOptions
        {
            Listener = new Polecat.Internal.Operations.PolecatOperationBatchListener(ExceptionTransforms)
        };

    /// <summary>
    ///     Custom projection storage providers registered by extensions (e.g., EF Core).
    ///     Keyed by document type, returns a factory that creates IProjectionStorage instances.
    /// </summary>
    internal Dictionary<Type, Func<Internal.DocumentSessionBase, string, object>> CustomProjectionStorageProviders { get; } = new();

    /// <summary>
    ///     When true (the default), Polecat uses the SQL Server 2025 native <c>json</c>
    ///     data type for document bodies, event data, headers, and snapshots.
    ///     Set to false to fall back to <c>nvarchar(max)</c> for pre-2025 SQL Server instances.
    /// </summary>
    public bool UseNativeJsonType { get; set; } = true;

    /// <summary>
    ///     Resolved SQL column type for JSON storage based on <see cref="UseNativeJsonType"/>.
    /// </summary>
    internal string JsonColumnType => UseNativeJsonType ? "json" : "nvarchar(max)";

    /// <summary>
    ///     Additional SQL Server tables to be managed by this DocumentStore alongside
    ///     Polecat's own schema objects. Used by extensions like EF Core integration
    ///     to register entity tables for Weasel schema migration.
    /// </summary>
    public List<Weasel.Core.ISchemaObject> ExtendedSchemaObjects { get; } = new();

    /// <summary>
    ///     Schema objects of your own that this store manages, including tables partitioned per tenant
    ///     (<see cref="StorageFeatures.PartitionPerTenant" />).
    /// </summary>
    public StorageFeatures Storage { get; }

    /// <summary>
    ///     Replace the default Polly resilience pipeline with a custom one.
    /// </summary>
    /// <remarks>
    ///     ⚠️ <b>A retry strategy added here replays one command of a unit of work that has
    ///     already been computed</b>, not the application code that computed it — so it must not
    ///     handle a snapshot update conflict (3960), under a <c>Snapshot</c> or <c>Serializable</c>
    ///     session it must not handle a deadlock or lock timeout either, and it cannot do anything
    ///     useful with a deadlock inside a transaction at any level, because that transaction is
    ///     gone (#832). Compose
    ///     <see cref="Resilience.PolecatRetryPredicates.IsUnsafeToReplay(Exception, System.Data.IsolationLevel)" />
    ///     into your <c>ShouldHandle</c>. The full reasoning, and what it cost Marten
    ///     (marten#5528, a silently lost write), is on
    ///     <see cref="Resilience.PolecatResilienceDefaults.AddPolecatDefaults" /> and in
    ///     <c>docs/configuration/retries.md</c> (#724).
    /// </remarks>
    public void ConfigurePolly(Action<ResiliencePipelineBuilder> configure)
    {
        var builder = new ResiliencePipelineBuilder();
        configure(builder);
        ResiliencePipeline = builder.Build();
    }

    /// <summary>
    ///     Replace the pipeline the async daemon builds each projection batch through (jasperfx#1256).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The daemon only hands this pipeline a failure JasperFx judged transient, like a connection pool
    ///         timeout, a deadlock or a dropped connection, and never one from your projection's own code. By
    ///         default the batch is built again up to 3 times with a short exponential backoff (100ms, doubling,
    ///         with jitter), and then the shard pauses with <c>ShardFailure.IsTransient</c> true. An empty pipeline,
    ///         <c>ConfigureDaemonPolly(_ =&gt; { })</c>, pauses the shard on the first transient failure. To keep the
    ///         default and add to it, call
    ///         <see cref="PolecatResiliencePipelineBuilderExtensions.AddPolecatDaemonDefaults" /> on the builder.
    ///     </para>
    ///     <para>
    ///         Building a batch again is safe in a way that replaying a session command is not: nothing has been
    ///         written when the build fails, and the batch is sliced again from the same events. This pipeline does
    ///         not replace <see cref="ConfigurePolly" />, which still covers each command the build runs. A retry
    ///         on both multiplies.
    ///     </para>
    /// </remarks>
    public void ConfigureDaemonPolly(Action<ResiliencePipelineBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var builder = new ResiliencePipelineBuilder();
        configure(builder);
        DaemonResiliencePipeline = builder.Build();
    }

    /// <summary>
    ///     Extend the default Polly resilience pipeline with additional strategies. The defaults are
    ///     applied first, then your additions.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>There is no "default transient retry" — this used to say there was.</b>
    ///         <see cref="Resilience.PolecatResilienceDefaults.AddPolecatDefaults" /> adds no
    ///         strategy at all, deliberately (#724), so extending the defaults extends an empty
    ///         pipeline. The old wording mattered because it implied a retry was already in place and
    ///         safe, which is the opposite of the truth: nothing retries, and adding something that
    ///         does is the hazard.
    ///     </para>
    ///     <para>
    ///         Connection OPENS are retried, but by Microsoft.Data.SqlClient rather than by this
    ///         pipeline, and over a list that deliberately excludes 1205 and 1222 —
    ///         <c>ConnectionFactory.TransientSqlErrors</c> (#652).
    ///     </para>
    ///     <para>
    ///         The retry caveat on <see cref="ConfigurePolly" /> applies here unchanged.
    ///     </para>
    /// </remarks>
    public void ExtendPolly(Action<ResiliencePipelineBuilder> configure)
    {
        var builder = new ResiliencePipelineBuilder();
        builder.AddPolecatDefaults();
        configure(builder);
        ResiliencePipeline = builder.Build();
    }

    /// <summary>
    ///     Configure separate database multi-tenancy. Each tenant gets its own
    ///     SQL Server database with full schema isolation.
    /// </summary>
    public void MultiTenantedDatabases(Action<SeparateDatabaseTenancy> configure)
    {
        // Marten's MultiTenantedDatabases() does the same. Every tenant has its own database, so
        // there is no coherent database for the default tenant to mean — asking for one is a
        // configuration mistake, not a fallback.
        DefaultTenantUsageEnabled = false;

        var tenancy = new SeparateDatabaseTenancy(this);
        configure(tenancy);
        Tenancy = tenancy;
    }

    /// <summary>
    ///     Configure dynamic separate-database multi-tenancy backed by a master "control plane" table.
    ///     The master table on <paramref name="masterConnectionString" /> maps each tenant id to its
    ///     connection string, and tenants can be added/removed/enabled/disabled at runtime via the
    ///     returned <see cref="MasterTableTenancy" />. This is the Polecat equivalent of Marten's
    ///     <c>MultiTenantedDatabasesViaMasterTable</c>.
    /// </summary>
    /// <param name="masterConnectionString">Connection string to the control-plane database that holds the tenant registry.</param>
    /// <param name="schemaName">Schema for the master table; defaults to <see cref="DatabaseSchemaName" />.</param>
    /// <param name="configure">Optional hook to configure the tenancy before it is assigned.</param>
    public MasterTableTenancy MultiTenantedMasterTable(string masterConnectionString,
        string? schemaName = null, Action<MasterTableTenancy>? configure = null)
    {
        // Matches Marten's MultiTenantedDatabasesWithMasterDatabaseTable — see the note on
        // MultiTenantedDatabases above.
        DefaultTenantUsageEnabled = false;

        var tenancy = new MasterTableTenancy(this, masterConnectionString, schemaName ?? DatabaseSchemaName);
        configure?.Invoke(tenancy);
        Tenancy = tenancy;
        return tenancy;
    }

    /// <summary>
    ///     Registers a document type's strong-typed identity so it works under Native AOT. One line per
    ///     document type with a strong-typed id; under a JIT it does nothing and costs nothing. Mirrors
    ///     Marten's <c>StoreOptions.RegisterValueTypeId</c>.
    /// </summary>
    /// <example>
    ///     <code>
    ///     // public readonly record struct BadgeId(Guid Value);
    ///     opts.RegisterValueTypeId&lt;Badge, BadgeId, Guid&gt;();
    ///     </code>
    /// </example>
    /// <typeparam name="TDoc">The document type whose identity is <typeparamref name="TWrapper" />.</typeparam>
    /// <typeparam name="TWrapper">The strong-typed id: a Vogen, StronglyTypedId or <c>readonly record struct</c> wrapper.</typeparam>
    /// <typeparam name="TInner">The wrapped primitive: <see cref="Guid" />, <see cref="string" />, <see cref="int" /> or <see cref="long" />.</typeparam>
    /// <remarks>
    ///     <para>
    ///         Polecat closes its document storage over the wrapper type at runtime, and a Native AOT image
    ///         has no compiled code for an instantiation over a value type that nothing named at compile
    ///         time. Naming all three types here is what makes the compiler emit them (#751). Without it,
    ///         under AOT, the first session to touch the document fails with
    ///         <c>NotSupportedException: 'ValueTypeIdentification`3[...]' is missing native code</c>.
    ///     </para>
    ///     <para>
    ///         The document type is part of the signature because the storage is closed over the document
    ///         as well as the id, so an id-only registration could not root it.
    ///     </para>
    /// </remarks>
    public void RegisterValueTypeId<TDoc, TWrapper, TInner>()
        where TDoc : notnull
        where TWrapper : struct
        where TInner : notnull
    {
        Polecat.Storage.ClosedShape.ValueTypeIdRegistry.Register<TDoc, TWrapper, TInner>();
    }

    /// <summary>
    ///     Configure the serialization settings for the document store.
    /// </summary>
    public void ConfigureSerialization(
        EnumStorage enumStorage = EnumStorage.AsInteger,
        Casing casing = Casing.CamelCase,
        CollectionStorage collectionStorage = CollectionStorage.Default,
        NonPublicMembersStorage nonPublicMembersStorage = NonPublicMembersStorage.Default,
        Action<JsonSerializerOptions>? configure = null)
    {
        var serializer = new Serializer();
        serializer.Casing = casing;
        serializer.EnumStorage = enumStorage;
        serializer.CollectionStorage = collectionStorage;
        serializer.NonPublicMembersStorage = nonPublicMembersStorage;
        if (configure != null) serializer.Configure(configure);
        Serializer = serializer;
    }

    /// <summary>
    ///     Configure the serialization settings with a custom base JsonSerializerOptions.
    /// </summary>
    public void ConfigureSerialization(
        JsonSerializerOptions options,
        EnumStorage enumStorage = EnumStorage.AsInteger,
        Casing casing = Casing.CamelCase,
        CollectionStorage collectionStorage = CollectionStorage.Default,
        NonPublicMembersStorage nonPublicMembersStorage = NonPublicMembersStorage.Default,
        Action<JsonSerializerOptions>? configure = null)
    {
        var serializer = new Serializer(options);
        serializer.Casing = casing;
        serializer.EnumStorage = enumStorage;
        serializer.CollectionStorage = collectionStorage;
        serializer.NonPublicMembersStorage = nonPublicMembersStorage;
        if (configure != null) serializer.Configure(configure);
        Serializer = serializer;
    }

    /// <summary>
    ///     Register a custom value type — a "strong typed identifier" wrapping a single <see cref="Guid" />,
    ///     <c>string</c>, <c>int</c> or <c>long</c>.
    ///     <para>
    ///     Polecat discovers these on its own, so calling this is never required. It exists because
    ///     Marten's <c>StoreOptions.RegisterValueType&lt;T&gt;()</c> does, and store-configuration source
    ///     shared across both — a single file compiled once per store — has to build against either
    ///     (polecat#459). Calling it here resolves the type eagerly and validates it, so a type that
    ///     cannot be a value wrapper fails at configuration time rather than at the first query.
    ///     </para>
    /// </summary>
    /// <typeparam name="TValueType">The wrapper type, e.g. <c>record struct OrderId(Guid Value)</c>.</typeparam>
    /// <returns>The resolved value type metadata, matching Marten's return type.</returns>
    /// <exception cref="JasperFx.Core.Reflection.InvalidValueTypeException">
    ///     <typeparamref name="TValueType" /> is not a usable value wrapper.
    /// </exception>
    public JasperFx.Core.Reflection.ValueTypeInfo RegisterValueType<TValueType>() where TValueType : notnull
        => ValueTypes.Register(typeof(TValueType));

    /// <summary>
    ///     Register a custom value type by <see cref="Type" />. See
    ///     <see cref="RegisterValueType{TValueType}" /> for why this exists.
    /// </summary>
    /// <exception cref="JasperFx.Core.Reflection.InvalidValueTypeException">
    ///     <paramref name="type" /> is not a usable value wrapper.
    /// </exception>
    public JasperFx.Core.Reflection.ValueTypeInfo RegisterValueType(Type type)
        => ValueTypes.Register(type);

    internal ConnectionFactory CreateConnectionFactory()
    {
        // #514: a configured tenancy already names every database the store will touch, so it can
        // seed the store's own connection string. Requiring the application to ALSO nominate one of
        // the tenant databases at the top level was ceremony that made that tenant's database
        // quietly special — and the store would throw on startup without it.
        if (string.IsNullOrWhiteSpace(_connectionString) && Tenancy?.SeedConnectionString is { } seeded)
        {
            _connectionString = seeded;
        }

        if (string.IsNullOrWhiteSpace(_connectionString))
        {
            throw new InvalidOperationException(
                "A connection string must be configured. Set StoreOptions.ConnectionString, or configure a tenancy (MultiTenantedDatabases / MultiTenantedMasterTable) that supplies one.");
        }

        return new ConnectionFactory(_connectionString, this);
    }
}

/// <summary>
///     Configuration specific to the event store.
/// </summary>
public class EventStoreOptions : IEventStoreInstrumentation
{
    internal EventGraph? EventGraph { get; set; }

    /// <summary>
    ///     Controls whether streams are identified by Guid or string.
    ///     Defaults to AsGuid.
    /// </summary>
    public StreamIdentity StreamIdentity { get; set; } = StreamIdentity.AsGuid;

    /// <summary>
    ///     Controls the tenancy style for the event store.
    ///     Defaults to Single (no multi-tenancy).
    /// </summary>
    public TenancyStyle TenancyStyle { get; set; } = TenancyStyle.Single;

    /// <summary>
    ///     Override the database schema name for event store tables.
    ///     If null, uses the StoreOptions.DatabaseSchemaName.
    /// </summary>
    public string? DatabaseSchemaName { get; set; }

    /// <summary>
    ///     Enable tracking of correlation id metadata on events. Off by default, as in Polecat 5 and Marten 10
    ///     (#1134, marten#6144). Turn it on for CritterWatch's event query filters, and to link a Wolverine
    ///     conversation to the events it appended. The <c>pc_events</c> column exists either way (#1116).
    /// </summary>
    public bool EnableCorrelationId { get; set; }

    /// <summary>
    ///     Enable tracking of causation id metadata on events. Off by default, as in Polecat 5 and Marten 10
    ///     (#1134, marten#6144). Turn it on for CritterWatch's event query filters, and to link a Wolverine
    ///     conversation to the events it appended. The <c>pc_events</c> column exists either way (#1116).
    /// </summary>
    public bool EnableCausationId { get; set; }

    /// <summary>
    ///     Enable tracking of custom headers metadata on events. Off by default, as in Polecat 5 and Marten 10
    ///     (#1134, marten#6144). The <c>pc_events</c> column exists either way (#1116).
    /// </summary>
    public bool EnableHeaders { get; set; }

    /// <summary>
    ///     #237: enable tracking of the user / last-modified-by metadata on events, persisted to the
    ///     <c>user_name</c> column (maps <see cref="JasperFx.Events.IEvent.UserName" />).
    ///     Mirrors Marten's opt-in <c>user_name</c> event-metadata column. Populated from the
    ///     session's <c>LastModifiedBy</c> when the event doesn't already carry one. Off by default, as in
    ///     Polecat 5 and Marten 10 (#1134, marten#6144); turn it on for CritterWatch's event query filter on
    ///     user name. The <c>pc_events</c> column exists either way (#1116).
    /// </summary>
    public bool EnableUserName { get; set; }

    /// <summary>
    ///     Method to enable all optional metadata fields on events: correlation id, causation id,
    ///     headers and the user name. This includes <see cref="EnableUserName" />, so the session's
    ///     <c>LastModifiedBy</c> is stored on every appended event. The same as Marten's
    ///     <c>Events.MetadataConfig.EnableAll()</c>. The four flags can still be set one at a time.
    /// </summary>
    public void EnableAllEventMetadata()
    {
        EnableCorrelationId = true;
        EnableCausationId = true;
        EnableHeaders = true;
        EnableUserName = true;
    }

    /// <summary>
    ///     Run inline projections' RaiseSideEffects (and other projection side effects) when an inline
    ///     projection is applied during SaveChangesAsync. On by default since Polecat 6, as in Marten 10;
    ///     <see cref="StoreOptions.RestoreV5Defaults" /> turns it back off. Mirrors Marten's
    ///     <c>StoreOptions.Events.EnableSideEffectsOnInlineProjections</c>. CritterWatch relies on this so
    ///     its inline ServiceSummary projection can publish SignalR notifications via the Wolverine outbox.
    ///     Side effects run inside every <c>SaveChangesAsync()</c> that touches the projection, in the same
    ///     transaction, so the store logs a warning at startup naming each Inline projection that overrides
    ///     <c>RaiseSideEffects()</c> (#1134, marten#6144).
    /// </summary>
    public bool EnableSideEffectsOnInlineProjections { get; set; } = true;

    /// <summary>
    ///     Write and read the extended columns of the event progression table, for CritterWatch alerting and
    ///     your own shard health checks: heartbeat, agent_status, pause_reason, running_on_node,
    ///     warning_behind_threshold, critical_behind_threshold, the #368 classified-failure columns
    ///     (failure_category, failure_event_sequence, failure_event_type, failure_event_tenant_id) that
    ///     carry <see cref="JasperFx.Events.Daemon.ShardFailure" /> onto the row, and parked_count. This is the
    ///     Polecat-named alias for <see cref="IEventStoreInstrumentation.ExtendedProgressionEnabled" />;
    ///     both read and write the same setting.
    /// </summary>
    /// <remarks>
    ///     #1116 (marten#5763): on by default since Polecat 6, as in Marten 10.
    ///     <see cref="StoreOptions.RestoreV5Defaults" /> turns it back off. The columns are part of
    ///     <c>pc_event_progression</c> either way (marten#5765); the flag only decides whether the daemon
    ///     writes and reads them.
    /// </remarks>
    public bool EnableExtendedProgressionTracking { get; set; } = true;

    /// <summary>
    ///     #813 (jasperfx#809): opt into persisted projection start floors, stored in
    ///     <c>pc_event_projection_floors</c>. Required by <c>AsyncOptions.SubscribeFromFirstRun()</c> and by
    ///     an operator's <c>IEventDatabase.SetProjectionFloorAsync</c>.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>On by default since Polecat 6</b>, which adds the table to the schema, as Marten 10 always
    ///         does. <see cref="StoreOptions.RestoreV5Defaults" /> turns it off and leaves the table out.
    ///     </para>
    ///     <para>
    ///         Off, the daemon still asks for each shard's stored floor on every start and is told "none"
    ///         without a round trip, so no projection behaves differently. Only the two floor WRITES are
    ///         refused, with a <see cref="NotSupportedException" /> naming this flag, rather than failing on
    ///         a missing table.
    ///     </para>
    /// </remarks>
    public bool EnableProjectionFloors { get; set; } = true;

    /// <summary>
    ///     #1054 (marten#6007): record every sequence range the async daemon's high water mark skips in
    ///     <c>pc_high_water_skips</c>, with the numbers in it that had no committed event. On by default since
    ///     Polecat 6, which adds <c>pc_high_water_skips</c> and <c>pc_high_water_late_events</c> to the schema.
    ///     <see cref="StoreOptions.RestoreV5Defaults" /> turns it off, and the two tables are left out with it.
    /// </summary>
    /// <remarks>
    ///     #1226 (marten#6309): recording a skip is all this does. Checking the recorded gaps for events that
    ///     commit late is <see cref="Polecat.Projections.PolecatProjectionOptions.EnableLateEventDetection" />,
    ///     off by default since Polecat 6.2. The rows are purged after
    ///     <see cref="Polecat.Projections.PolecatProjectionOptions.HighWaterSkipRetention" /> (marten#6312).
    /// </remarks>
    public bool EnableHighWaterSkipTracking { get; set; } = true;

    /// <summary>
    ///     Polecat 6.0 and 6.1's single switch for skip tracking and late event detection. Polecat 6.2 (#1226)
    ///     splits it in two: <see cref="EnableHighWaterSkipTracking" /> records the skips (on by default) and
    ///     <see cref="Polecat.Projections.PolecatProjectionOptions.EnableLateEventDetection" /> checks them for
    ///     late events (off by default).
    /// </summary>
    /// <remarks>
    ///     Setting this sets both. Reading it is true only when both are on.
    /// </remarks>
    [Obsolete("Use Events.EnableHighWaterSkipTracking to record skipped high water ranges and Projections.EnableLateEventDetection to check them for late events (#1226).")]
    public bool EnableLateEventDetection
    {
        get => EnableHighWaterSkipTracking && (ProjectionOptions?.EnableLateEventDetection ?? false);
        set
        {
            EnableHighWaterSkipTracking = value;
            if (ProjectionOptions != null) ProjectionOptions.EnableLateEventDetection = value;
        }
    }

    // #1226: what the obsolete EnableLateEventDetection forwards to
    internal Polecat.Projections.PolecatProjectionOptions? ProjectionOptions { get; set; }

    /// <summary>
    ///     jasperfx#1215 / #1222: keep the event-range marks in <c>pc_event_range_marks</c>, where a stored-event
    ///     rewrite run as a Wolverine job, and later a projection backfill, keep their ceiling and their cursor.
    ///     On by default since Polecat 6, which adds the table to the schema. <see cref="StoreOptions.RestoreV5Defaults" />
    ///     turns it off and leaves the table out; the store then refuses those jobs with a
    ///     <see cref="NotSupportedException" />. <c>Advanced.RewriteStoredEventsAsync()</c> works either way.
    /// </summary>
    public bool EnableEventRangeMarks { get; set; } = true;

    /// <summary>
    ///     marten#6003 / #1053: keep parked projection identities in <c>pc_parked_identities</c>, so an async projection
    ///     can park the one identity whose events fail instead of skipping the event or pausing the shard. On by
    ///     default since Polecat 6, which adds the table to the schema. <see cref="StoreOptions.RestoreV5Defaults" />
    ///     turns it off and leaves the table out; a projection set to park then pauses instead.
    /// </summary>
    public bool EnableParkedIdentities { get; set; } = true;

    /// <summary>
    ///     <see cref="JasperFx.Events.IEventStoreInstrumentation" /> surface (jasperfx#424). The
    ///     storage-agnostic toggle CritterWatch uses to enable extended projection-daemon monitoring
    ///     without referencing Polecat types. Backed by <see cref="EnableExtendedProgressionTracking" />.
    /// </summary>
    bool IEventStoreInstrumentation.ExtendedProgressionEnabled
    {
        get => EnableExtendedProgressionTracking;
        set => EnableExtendedProgressionTracking = value;
    }

    /// <summary>
    ///     <see cref="IEventStoreInstrumentation.AppendObserver" /> (jasperfx 2.15.0). Optional observer
    ///     invoked, best-effort after each successful <c>SaveChanges</c> commit, with the events appended
    ///     in that unit of work — so storage-agnostic lifecycle tooling (CritterWatch#500) can record
    ///     runtime-observed "appends" edges. Each <see cref="IEvent" /> carries event type, stream
    ///     id/key, aggregate type, tenant id, and timestamp. Combine observers with <c>+=</c>.
    /// </summary>
    public Action<IReadOnlyList<IEvent>>? AppendObserver { get; set; }

    /// <summary>
    ///     Outbox factory the projection daemon asks for an
    ///     <see cref="Polecat.Events.Aggregation.IMessageBatch"/> when a
    ///     projection in the current batch publishes a side-effect message.
    ///     Defaults to <see cref="Polecat.Events.Aggregation.NulloMessageOutbox"/>
    ///     so apps that don't integrate a message bus pay zero overhead.
    ///     Wolverine.Polecat (and other downstream integrations) plug their
    ///     own implementation in here.
    /// </summary>
    public Polecat.Events.Aggregation.IMessageOutbox MessageOutbox { get; set; }
        = Polecat.Events.Aggregation.NulloMessageOutbox.Instance;

    /// <summary>
    ///     Configures the SQL Server advisory lock the async daemon's projection coordinator takes per
    ///     shard set to decide which node runs it (#749). Leave it unset and the lock behaves exactly as
    ///     Weasel's three-argument <c>AdvisoryLock</c> constructor does: a 5 second monitor with a 5 second
    ///     probe timeout. The counterpart of Marten's <c>StoreOptions.Events.UseMonitoredAdvisoryLock</c>.
    /// </summary>
    /// <example>
    ///     <code>
    ///     opts.Events.ConfigureAdvisoryLock = lockOptions =>
    ///     {
    ///         lockOptions.MonitoringInterval = 10.Seconds();
    ///         lockOptions.ProbeTimeout = 3.Seconds();
    ///     };
    ///     </code>
    /// </example>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>Turning the monitor off re-opens weasel#695's split brain</b>, and is not a neutral
    ///         performance option. <c>sp_getapplock</c> holds are session-scoped: when SQL Server ends a
    ///         node's session — a failover, a gateway reconfiguration, a killed session — every lock goes
    ///         with it, and without the monitor that node goes on reporting them held while another node
    ///         takes them, so both run the same shard. A non-positive or infinite
    ///         <c>MonitoringInterval</c> is that opt-out.
    ///     </para>
    ///     <para>
    ///         The probe already short-circuits while a node holds no locks, so its query cost tracks the
    ///         shards a node actually holds rather than the databases configured. What opting out really
    ///         saves is one parked timer per database, which matters only at the scale of a deployment
    ///         with a thousand or more tenant databases (weasel#439).
    ///     </para>
    ///     <para>
    ///         Keep <c>ProbeTimeout</c> under the interval. Disposal waits behind an in-flight probe, so
    ///         the probe timeout bounds daemon shutdown as much as it bounds a query.
    ///     </para>
    ///     <para>
    ///         A configure action rather than one property per setting, deliberately diverging from
    ///         Marten's discrete bools: a later Weasel setting then needs no Polecat change at all, where
    ///         mirroring properties is a second description of Weasel's options kept in step by hand.
    ///         There is no <c>ReleaseTimeout</c>, unlike the PostgreSQL sibling — a pooled
    ///         <c>SqlConnection</c> keeps its session's locks when it closes, so an abandoned release would
    ///         strand the lock against the node that needs it next (see Weasel's
    ///         <c>AdvisoryLock.DisposeAsync</c>).
    ///     </para>
    ///     <para>
    ///         Invoked once when the coordinator is built, and the one result is shared by the lock of
    ///         every database it coordinates.
    ///     </para>
    /// </remarks>
    public Action<Weasel.SqlServer.SqlServerAdvisoryLockOptions>? ConfigureAdvisoryLock { get; set; }

    internal Weasel.SqlServer.SqlServerAdvisoryLockOptions BuildAdvisoryLockOptions()
    {
        var options = new Weasel.SqlServer.SqlServerAdvisoryLockOptions();
        ConfigureAdvisoryLock?.Invoke(options);
        return options;
    }

    /// <summary>
    ///     Pre-register an event type with the event store. Mirrors Marten's
    ///     <c>StoreOptions.Events.AddEventType&lt;TEvent&gt;()</c>. Not strictly necessary — event types are
    ///     registered on the fly as they are appended — but pre-registration can help with asynchronous
    ///     projections where the daemon process hasn't yet encountered the event type, and lets the
    ///     event type name alias be resolved before the first append.
    /// </summary>
    public void AddEventType<TEvent>() where TEvent : notnull
    {
        EventGraph!.AddEventType(typeof(TEvent));
    }

    /// <summary>
    ///     Pre-register an event type with the event store. Mirrors Marten's
    ///     <c>StoreOptions.Events.AddEventType(Type)</c>.
    /// </summary>
    public void AddEventType(Type eventType)
    {
        EventGraph!.AddEventType(eventType);
    }

    /// <summary>
    ///     Pre-register several event types with the event store in one call. Mirrors Marten's
    ///     <c>StoreOptions.Events.AddEventTypes(IEnumerable&lt;Type&gt;)</c>.
    /// </summary>
    public void AddEventTypes(IEnumerable<Type> eventTypes)
    {
        foreach (var eventType in eventTypes) EventGraph!.AddEventType(eventType);
    }

    /// <summary>
    ///     #424: register a policy for how to remove or mask protected information for an event type
    ///     <typeparamref name="T" /> or any event type assignable to it, mutating the event data in
    ///     place. Rules are applied by <c>IDocumentStore.Advanced.ApplyEventDataMasking(...)</c>.
    ///     Mirrors Marten's <c>opts.Events.AddMaskingRuleForProtectedInformation&lt;T&gt;(...)</c> —
    ///     the rule was previously only reachable through the <c>StoreOptions.EventGraph</c> escape
    ///     hatch, which is not how the rest of the store is configured.
    /// </summary>
    public void AddMaskingRuleForProtectedInformation<T>(Action<T> action) where T : notnull
    {
        EventGraph!.AddMaskingRuleForProtectedInformation(action);
    }

    /// <summary>
    ///     #424: register a policy for how to remove or mask protected information for an event type
    ///     <typeparamref name="T" /> or any event type assignable to it, replacing the event data
    ///     with a new instance — the overload records and other immutable event types need. Mirrors
    ///     Marten's <c>opts.Events.AddMaskingRuleForProtectedInformation&lt;T&gt;(...)</c>.
    /// </summary>
    public void AddMaskingRuleForProtectedInformation<T>(Func<T, T> func) where T : notnull
    {
        EventGraph!.AddMaskingRuleForProtectedInformation(func);
    }

    /// <summary>
    ///     jasperfx#1215: register a named transform that a stored-event rewrite
    ///     (<c>EventRewriteDefinition.Transforms</c>) can refer to, to change events read as
    ///     <typeparamref name="T" />, or a type assignable to it, before the rewrite writes them back. Mirrors
    ///     Marten 10's <c>opts.Events.AddRewriteTransform&lt;T&gt;(...)</c> (marten#6162) and Fisher's, so the
    ///     same registration compiles against every store. It was only reachable through the
    ///     <c>StoreOptions.EventGraph</c> escape hatch before (polecat#1137).
    /// </summary>
    /// <remarks>
    ///     This rewrites history. Nothing derived from the old events, such as projections, natural keys or tags,
    ///     is updated.
    /// </remarks>
    /// <param name="name">The name a rewrite definition uses to refer to this transform</param>
    /// <param name="transform">Returns the event to write back in place of the stored one</param>
    /// <typeparam name="T">The event type, or a base type of it</typeparam>
    /// <exception cref="InvalidOperationException">A transform with this name is already registered.</exception>
    public void AddRewriteTransform<T>(string name, Func<T, T> transform) where T : class
    {
        EventGraph!.AddRewriteTransform(name, transform);
    }

    /// <summary>
    ///     #561 / jasperfx#752: the event upcasting registry — how an event stored under an older
    ///     schema is transformed on READ into the current CLR event type, so aggregations,
    ///     projections and subscriptions only ever see the new type.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The registry itself is shared (<c>JasperFx.Events.Upcasting.UpcastingRegistry</c>, hung
    ///         off the shared <c>EventRegistry</c>), so a consumer compiling one body of source against
    ///         several stores writes ONE upcaster. The <c>Upcast</c> methods below are the Polecat
    ///         spelling of Marten's <c>StoreOptions.Events.Upcast(...)</c> family and forward straight
    ///         into it.
    ///     </para>
    ///     <para>
    ///         Registration is <b>last-wins per stored event type name</b>, and a registered
    ///         transformation is the <b>authoritative</b> interpretation of that name on read — the
    ///         stored <c>dotnet_type</c> hint does not override it (marten#4680). See
    ///         <c>PolecatEventRowReader</c>.
    ///     </para>
    /// </remarks>
    public UpcastingRegistry Upcasters => EventGraph!.Upcasters;

    /// <summary>
    ///     Upcast an event stored under <typeparamref name="TOldEvent" />'s conventional event type
    ///     name into <typeparamref name="TEvent" />, deserializing the stored payload as the old CLR
    ///     type first.
    /// </summary>
    public EventStoreOptions Upcast<TOldEvent, TEvent>(Func<TOldEvent, TEvent> upcast)
        where TOldEvent : notnull where TEvent : notnull
    {
        Upcasters.Upcast(upcast);
        return this;
    }

    /// <summary>
    ///     Upcast an event stored under an explicit event type name into <typeparamref name="TEvent" />,
    ///     deserializing the stored payload as <typeparamref name="TOldEvent" /> first.
    /// </summary>
    public EventStoreOptions Upcast<TOldEvent, TEvent>(string eventTypeName, Func<TOldEvent, TEvent> upcast)
        where TOldEvent : notnull where TEvent : notnull
    {
        Upcasters.Upcast(eventTypeName, upcast);
        EventGraph!.RecordUpcastSource(typeof(TOldEvent), typeof(TEvent));
        return this;
    }

    /// <summary>
    ///     Async-only typed upcast. Usable only on Polecat's asynchronous read paths; the synchronous
    ///     ones throw <see cref="UpcastingException" />.
    /// </summary>
    /// <remarks>
    ///     Prefer the synchronous overloads. An async transformation runs once per stored event, so it
    ///     invites N+1 behaviour on a long stream.
    /// </remarks>
    public EventStoreOptions Upcast<TOldEvent, TEvent>(Func<TOldEvent, CancellationToken, Task<TEvent>> upcastAsync)
        where TOldEvent : notnull where TEvent : notnull
    {
        Upcasters.Upcast(upcastAsync);
        return this;
    }

    /// <inheritdoc cref="Upcast{TOldEvent,TEvent}(Func{TOldEvent,CancellationToken,Task{TEvent}})" />
    public EventStoreOptions Upcast<TOldEvent, TEvent>(string eventTypeName,
        Func<TOldEvent, CancellationToken, Task<TEvent>> upcastAsync)
        where TOldEvent : notnull where TEvent : notnull
    {
        Upcasters.Upcast(eventTypeName, upcastAsync);
        EventGraph!.RecordUpcastSource(typeof(TOldEvent), typeof(TEvent));
        return this;
    }

    /// <summary>
    ///     Raw System.Text.Json upcast for the stored event type name matching
    ///     <typeparamref name="TEvent" />'s conventional name — the "same name, older JSON schema"
    ///     case, and the one that lets the old CLR type be deleted from the codebase entirely.
    /// </summary>
    public EventStoreOptions Upcast<TEvent>(Func<JsonDocument, TEvent> upcast) where TEvent : notnull
    {
        Upcasters.Upcast(upcast);
        return this;
    }

    /// <summary>
    ///     Raw System.Text.Json upcast claiming an explicit stored event type name.
    /// </summary>
    public EventStoreOptions Upcast<TEvent>(string eventTypeName, Func<JsonDocument, TEvent> upcast)
        where TEvent : notnull
    {
        Upcasters.Upcast(eventTypeName, upcast);
        return this;
    }

    /// <summary>
    ///     Register one or more class-based upcasters. Derive from the shared bases in
    ///     <c>JasperFx.Events.Upcasting</c> / <c>JasperFx.Events.Upcasting.SystemTextJson</c>.
    /// </summary>
    public EventStoreOptions Upcast(params IEventUpcaster[] upcasters)
    {
        Upcasters.Upcast(upcasters);
        return this;
    }

    /// <summary>
    ///     Register a class-based upcaster by type.
    /// </summary>
    public EventStoreOptions Upcast<TUpcaster>() where TUpcaster : IEventUpcaster, new()
    {
        Upcasters.Upcast<TUpcaster>();
        return this;
    }

    /// <summary>
    ///     #478 / jasperfx#674: the second-level cache of aggregate snapshots behind
    ///     <c>FetchForWriting</c>. Off for every aggregate type by default.
    /// </summary>
    /// <remarks>
    ///     Reach for <see cref="CacheAggregatesForWriting{T}" /> to enroll a type; this is here for
    ///     the rest of the surface — <c>SizeLimit</c>, and <c>Cache</c> for supplying your own
    ///     implementation instead of the bounded node-local default.
    /// </remarks>
    public AggregateWriteCacheOptions AggregateWriteCaching => EventGraph!.AggregateWriteCaching;

    /// <summary>
    ///     #478 / jasperfx#674: cache <typeparamref name="T" />'s snapshot across
    ///     <c>FetchForWriting</c> calls, so a fetch folds only the events committed since the cached
    ///     baseline instead of re-reading the stream from the beginning.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Per aggregate type rather than store-wide, because the win is proportional to how
    ///         often one stream is fetched for writing — real on a hot aggregate under high message
    ///         volume, and only overhead on an aggregate written once.
    ///     </para>
    ///     <para>
    ///         The cached snapshot is a <b>baseline</b> and nothing more: the stream version and
    ///         every event after the baseline are still read on every call, and optimistic
    ///         concurrency is untouched. Turning this on is unobservable except in latency.
    ///     </para>
    /// </remarks>
    public EventStoreOptions CacheAggregatesForWriting<T>(int sizeLimit = 1000) where T : class
    {
        EventGraph!.CacheAggregatesForWriting<T>(sizeLimit);
        return this;
    }

    /// <summary>
    ///     #388 / #475: store-wide fallback <see cref="JasperFx.Events.IEventBinarySerializer" /> for
    ///     event types marked with <see cref="JasperFx.Events.BinaryEventAttribute" /> that have no
    ///     explicit per-type registration via <see cref="UseBinarySerializer{TEvent}" />. Null by
    ///     default — every event type stays on the JSON path.
    /// </summary>
    /// <remarks>
    ///     ⚠️ #475 widened this from Polecat's own interface to the shared one JasperFx 2.50.0 promoted
    ///     out of Marten, and <b>removed</b> <c>Polecat.Events.IEventBinarySerializer</c> and
    ///     <c>Polecat.Events.BinaryEventAttribute</c> rather than keeping them as deriving aliases: a
    ///     consumer with both <c>JasperFx.Events</c> and <c>Polecat.Events</c> in scope got CS0104 on
    ///     the bare name, which is the exact shape the promotion exists to serve. A serializer written
    ///     against #388 needs its interface reference re-pointed at <c>JasperFx.Events</c> — a compile
    ///     error, never a silent behavior change. In return a consumer compiling one body of source
    ///     against Marten, Polecat and Fisher writes one implementation instead of three identical ones.
    /// </remarks>
    public JasperFx.Events.IEventBinarySerializer? DefaultBinarySerializer
    {
        get => EventGraph!.DefaultBinarySerializer;
        set => EventGraph!.DefaultBinarySerializer = value;
    }

    /// <summary>
    ///     #388 / #475: opt <typeparamref name="TEvent" /> into binary serialization — its payload is
    ///     written to the <c>pc_events.bdata</c> column instead of <c>data</c>, and read back through
    ///     the same serializer. Per event type rather than store-wide, so JSON and binary rows coexist
    ///     in one table and the feature can be switched on (or back off) for an existing store with no
    ///     data migration.
    /// </summary>
    /// <inheritdoc cref="DefaultBinarySerializer" path="/remarks" />
    public EventStoreOptions UseBinarySerializer<TEvent>(JasperFx.Events.IEventBinarySerializer serializer)
        where TEvent : notnull
    {
        EventGraph!.UseBinarySerializer<TEvent>(serializer);
        return this;
    }

    /// <summary>
    ///     polecat#973 (marten#5887): what makes a later append conflict with a boundary read by
    ///     <c>FetchForWritingByTags</c>. The default, <see cref="Polecat.Events.DcbConflictScope.TagValueAndEventType" />,
    ///     honours the event types a query condition names, as the DCB specification's append condition does.
    ///     <see cref="Polecat.Events.DcbConflictScope.TagValue" /> is what Polecat 5 did. Read the remarks on
    ///     <see cref="Polecat.Events.DcbConflictScope" /> before changing it on a running system, and before
    ///     rolling Polecat 6 out beside Polecat 5 nodes.
    /// </summary>
    public Polecat.Events.DcbConflictScope DcbConflictScope { get; set; } =
        Polecat.Events.DcbConflictScope.TagValueAndEventType;

    /// <summary>
    ///     Whether the strong-typed identifier of each aggregate projection is registered as a Dynamic Consistency
    ///     Boundary (DCB) tag type when the store is built, so a projection keyed by, say, <c>TicketId</c> can be
    ///     queried by that tag with no <see cref="RegisterTagType{TTag}()" /> call. Primitive identities
    ///     (<see cref="Guid" />, <see cref="string" />, <see cref="int" />, <see cref="long" />, <see cref="short" />)
    ///     are never tags, and an explicit registration wins over a discovered one. On by default since Polecat 6,
    ///     as in Marten. <see cref="StoreOptions.RestoreV5Defaults" /> turns it off.
    /// </summary>
    /// <remarks>
    ///     #1183 (jasperfx#1349). A discovered tag type is a schema change like a registered one: it gets its
    ///     <c>pc_event_tag_{suffix}</c> table, and the first tag type also brings the DCB tag version table and its
    ///     sequence. Turn this off if you use strong-typed identifiers but not DCB. An identity that can't be
    ///     registered (under Native AOT, or with its members trimmed away) is logged as a warning naming the
    ///     <c>RegisterTagType&lt;TTag, TInner&gt;</c> line that replaces discovery, and never stops the store.
    /// </remarks>
    public bool AutoDiscoverTagTypes
    {
        get => EventGraph!.AutoDiscoverTagTypes;
        set => EventGraph!.AutoDiscoverTagTypes = value;
    }

    /// <summary>
    ///     Register a tag type for Dynamic Consistency Boundary (DCB) support.
    ///     Creates a tag table with an auto-generated suffix.
    /// </summary>
    [RequiresUnreferencedCode("Discovers the tag type's inner value by reflecting over its members. Under trimming or Native AOT use RegisterTagType<TTag, TInner>(Func<TTag, TInner>), which builds the registration from TagTypeRegistration.FromUnwrapper<TTag, TInner>.")]
    [RequiresDynamicCode("Closes TagTypeRegistration<TTag, TInner> with MakeGenericType. Under Native AOT use RegisterTagType<TTag, TInner>(Func<TTag, TInner>), which builds the registration from TagTypeRegistration.FromUnwrapper<TTag, TInner>.")]
    public ITagTypeRegistration RegisterTagType<TTag>() where TTag : notnull
    {
        return EventGraph!.RegisterTagType<TTag>();
    }

    /// <summary>
    ///     Register a tag type with an explicit table suffix for DCB support.
    /// </summary>
    [RequiresUnreferencedCode("Discovers the tag type's inner value by reflecting over its members. Under trimming or Native AOT use RegisterTagType<TTag, TInner>(Func<TTag, TInner>), which builds the registration from TagTypeRegistration.FromUnwrapper<TTag, TInner>.")]
    [RequiresDynamicCode("Closes TagTypeRegistration<TTag, TInner> with MakeGenericType. Under Native AOT use RegisterTagType<TTag, TInner>(Func<TTag, TInner>), which builds the registration from TagTypeRegistration.FromUnwrapper<TTag, TInner>.")]
    public ITagTypeRegistration RegisterTagType<TTag>(string tableSuffix) where TTag : notnull
    {
        return EventGraph!.RegisterTagType<TTag>(tableSuffix);
    }

    /// <summary>
    ///     Register a tag type for DCB support from an explicit unwrapper that returns the tag's
    ///     inner value, for example <c>RegisterTagType&lt;StudentId, Guid&gt;(x =&gt; x.Value)</c>.
    ///     Trim and Native AOT safe. The table suffix defaults to the tag type's name.
    /// </summary>
    public ITagTypeRegistration RegisterTagType<TTag, TInner>(Func<TTag, TInner> unwrapper, string? tableSuffix = null)
        where TTag : notnull
    {
        return EventGraph!.RegisterTagType(unwrapper, tableSuffix);
    }

    /// <summary>
    ///     Derive a DCB tag from an event's own data, for every event appended through this store: ordinary appends,
    ///     <c>StartStream</c>, aggregate handlers and DCB boundaries alike. Return null to leave an event untagged. A
    ///     rule declared on a base type or interface applies to every event assignable to it. A tag type already on
    ///     the event (an explicit <c>WithTag</c> or a <see cref="JasperFx.Events.DcbTagAttribute" /> member) is left
    ///     alone, and a rule that produces a tag type that is not registered throws when the event is built.
    /// </summary>
    /// <remarks>
    ///     #1179: the shared rule from JasperFx.Events' <c>EventRegistry</c> (jasperfx#1343), the same one Marten's
    ///     <c>opts.Events.TagWith</c> uses.
    /// </remarks>
    /// <example>
    ///     <code>
    ///     opts.Events.RegisterTagType&lt;InvoiceId&gt;("invoice");
    ///     opts.Events.TagWith&lt;InvoiceCreated&gt;(e =&gt; new InvoiceId(e.Invoice));
    ///     </code>
    /// </example>
    public EventStoreOptions TagWith<TEvent>(Func<TEvent, object?> rule) where TEvent : notnull
    {
        EventGraph!.TagWith(rule);
        return this;
    }

    /// <summary>
    ///     Derive a DCB tag of type <typeparamref name="TTag" /> from an event's own data, for every event appended
    ///     through this store. Prefer it to <see cref="TagWith{TEvent}" />: it tags exactly the same way, and it also
    ///     records the tag type on the rule (<see cref="IEventTagRule.TagType" />), so an Event Model can report the
    ///     tag and <c>EventRegistry.TagTypesFromRules</c> can list it without running the rule. Return null to leave
    ///     an event untagged. This overload is for a reference-type tag; a <see langword="struct" /> tag type binds to
    ///     its <see cref="Nullable{T}" /> sibling.
    /// </summary>
    /// <remarks>
    ///     #1187: forwards to the typed <c>EventRegistry.TagWith&lt;TEvent, TTag&gt;</c> (jasperfx#1356).
    /// </remarks>
    /// <example>
    ///     <code>
    ///     opts.Events.RegisterTagType&lt;InvoiceId&gt;("invoice");
    ///     opts.Events.TagWith&lt;InvoiceCreated, InvoiceId&gt;(e =&gt; new InvoiceId(e.Invoice));
    ///     </code>
    /// </example>
    public EventStoreOptions TagWith<TEvent, TTag>(Func<TEvent, TTag?> rule) where TEvent : notnull where TTag : class
    {
        EventGraph!.TagWith<TEvent, TTag>(rule);
        return this;
    }

    /// <summary>
    ///     Derive a DCB tag of the <see langword="struct" /> type <typeparamref name="TTag" /> from an event's own
    ///     data, recording the tag type on the rule exactly as the reference-type overload does. Return null to leave
    ///     an event untagged.
    /// </summary>
    /// <remarks>
    ///     #1187: forwards to the typed <c>EventRegistry.TagWith&lt;TEvent, TTag&gt;</c> (jasperfx#1356).
    /// </remarks>
    public EventStoreOptions TagWith<TEvent, TTag>(Func<TEvent, TTag?> rule) where TEvent : notnull where TTag : struct
    {
        EventGraph!.TagWith<TEvent, TTag>(rule);
        return this;
    }

    /// <summary>
    ///     Derive every DCB tag an event carries from one store-wide rule. Return null or an empty sequence for an
    ///     event with no tags. Composes with <see cref="TagWith{TEvent}" /> exactly as a second rule would.
    /// </summary>
    public EventStoreOptions TagEventsBy(Func<object, IEnumerable<object>?> tagger)
    {
        EventGraph!.TagEventsBy(tagger);
        return this;
    }

    /// <summary>
    ///     The registered tag rules, in registration order. See <see cref="TagWith{TEvent}" /> and
    ///     <see cref="TagEventsBy" />.
    /// </summary>
    public IReadOnlyList<IEventTagRule> TagRules => EventGraph!.TagRules;
}
