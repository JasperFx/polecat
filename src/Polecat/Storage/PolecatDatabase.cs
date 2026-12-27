using System.Diagnostics.CodeAnalysis;
using JasperFx;
using JasperFx.Core.Reflection;
using JasperFx.Descriptors;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Daemon;
using JasperFx.Events.Daemon.HighWater;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Polecat.Events;
using Polecat.Events.Daemon;
using Polecat.Events.Schema;
using Polecat.Linq;
using Polly;
using Weasel.Core;
using Weasel.Core.Migrations;
using Weasel.SqlServer;

using Polecat.Internal;
namespace Polecat.Storage;

/// <summary>
///     Manages the Polecat database schema lifecycle using Weasel.
///     Handles auto-creation and migration of event store tables.
///     Implements IEventDatabase for async daemon infrastructure.
/// </summary>
public partial class PolecatDatabase : DatabaseBase<SqlConnection>, IEventDatabase, IProjectionDatabase,
    ICrossTenantRebuildSource, Weasel.Storage.IStorageDatabase, IDatabase
{
    private readonly StoreOptions _options;
    private readonly EventGraph _events;
    private readonly string _connectionString;
    private readonly ResiliencePipeline _resilience;

    public PolecatDatabase(StoreOptions options)
        : this(options, options.ConnectionString, "Polecat")
    {
    }

    /// <summary>
    ///     Runs a command through the store's resilience pipeline, and reports it being cancelled as an
    ///     <see cref="OperationCanceledException" /> (#896).
    /// </summary>
    /// <remarks>
    ///     SqlClient reports a command cancelled while it runs as a <c>SqlException</c> ("Operation cancelled by
    ///     user", "A severe error occurred on the current command"). The async daemon only treats an
    ///     <see cref="OperationCanceledException" /> as the stop it asked for, so a shard stopped while one of these
    ///     reads was in flight, as <c>CatchUpAsync</c> stops the running shards, recorded the stop as a failure and
    ///     failed the catch-up. See <see cref="Internal.SqlCancellation" />.
    /// </remarks>
    private async ValueTask<TResult> executeAsync<TResult, TState>(
        Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, CancellationToken token)
    {
        try
        {
            return await _resilience.ExecuteAsync(callback, state, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (token.IsCancellationRequested && ex is not OperationCanceledException)
        {
            throw new OperationCanceledException($"A command against database '{Identifier}' was cancelled.", ex, token);
        }
    }

    /// <inheritdoc cref="executeAsync{TResult, TState}" />
    private async ValueTask executeAsync<TState>(Func<TState, CancellationToken, ValueTask> callback, TState state,
        CancellationToken token)
    {
        try
        {
            await _resilience.ExecuteAsync(callback, state, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (token.IsCancellationRequested && ex is not OperationCanceledException)
        {
            throw new OperationCanceledException($"A command against database '{Identifier}' was cancelled.", ex, token);
        }
    }

    internal PolecatDatabase(StoreOptions options, string connectionString, string identifier)
        : base(
            // #1215: the store's logger, so every database the store builds, tenant databases included, writes its
            // DDL to the same place
            options.MigrationLogger,
            options.AutoCreateSchemaObjects,
            // #1184: the test harness can shrink the batched catalog read; null everywhere else
            SchemaIntrospectionBudget.CreateMigrator(SchemaIntrospectionBudget.ParameterBudget),
            identifier,
            // #1206: Weasel's migrations open their connections through this, so they get the callback too
            () => options.CreateConnection(connectionString))
    {
        _options = options;
        _events = options.EventGraph;
        _connectionString = connectionString;
        _resilience = options.ResiliencePipeline;
        Tracker = new ShardStateTracker(NullLogger.Instance);
        // Mutates Skipped ShardStates in-place to set SkippedEventsCount.
        // Must be subscribed before any downstream consumers so the augmented
        // count is visible when they observe the state. The lifted observer
        // (jasperfx#329) adds a ShardName == HighWaterMark guard — harmless here
        // since Polecat only ever subscribes it for the HWM tracker.
        Tracker.Subscribe(new SkippedEventsCountObserver());

        // #1047: server + database name, the same identity Marten's databases (Weasel's PostgresqlDatabase)
        // and Wolverine's agent URIs use. The base class only sets Id when the identifier happens to parse
        // as one ("Polecat" and "Polecat_{tenant}" never do), so every Polecat database had a null Id.
        var descriptor = Describe();
        Id = new DatabaseId(descriptor.ServerName, descriptor.DatabaseName);
    }

    /// <summary>
    ///     The connection string this database instance uses.
    /// </summary>
    public string ConnectionString => _connectionString;

    /// <summary>
    ///     #1206: <see cref="ConnectionString" /> with the store's connection callback
    ///     (<see cref="StoreOptions.ConfigureConnections" />). Every connection this database makes comes from here.
    /// </summary>
    internal SqlConnectionSource Connections => _options.ConnectionSourceFor(_connectionString);

    /// <summary>
    ///     This database again, for handing to something that makes its own commands and takes no timeout,
    ///     as Weasel's partition management does for everything but a SPLIT: the connection string is the
    ///     only place left to say it.
    ///     Never raises a limit the connection string already sets lower.
    /// </summary>
    internal PolecatDatabase WithCommandTimeout(int seconds)
    {
        var builder = new SqlConnectionStringBuilder(_connectionString);
        if (builder.CommandTimeout == 0 || builder.CommandTimeout > seconds)
        {
            builder.CommandTimeout = seconds;
        }

        // The same database, so the same logger, including one set on this database alone
        return new PolecatDatabase(_options, builder.ConnectionString, Identifier) { MigrationLogger = MigrationLogger };
    }

    /// <summary>
    ///     <paramref name="seconds" />, or the connection string's own command timeout when that is shorter,
    ///     for a limit handed to Weasel per command (the SPLIT in #1058). Like
    ///     <see cref="WithCommandTimeout" />, never raises a limit the connection string already sets lower.
    /// </summary>
    internal TimeSpan CommandTimeoutNoLongerThan(int seconds)
    {
        var configured = new SqlConnectionStringBuilder(_connectionString).CommandTimeout;
        return TimeSpan.FromSeconds(configured == 0 || configured > seconds ? seconds : configured);
    }

    internal EventGraph Events => _events;

    /// <summary>
    ///     Back-reference to the owning store. Lets the database open sessions for the dead-letter
    ///     document store / count queries (it has no store or session of its own otherwise).
    /// </summary>
    internal DocumentStore? Store => _options.Store;

    private DocumentStore RequireStore() =>
        Store ?? throw new InvalidOperationException(
            "PolecatDatabase.Store has not been wired; dead-letter document operations require the owning DocumentStore.");

    public ShardStateTracker Tracker { get; internal set; }

    public Uri DatabaseUri
    {
        get
        {
            var desc = Describe();
            return desc.DatabaseUri();
        }
    }

    public string StorageIdentifier => Identifier;

    public override IFeatureSchema[] BuildFeatureSchemas()
    {
        var schemas = new List<IFeatureSchema>
        {
            new EventStoreFeatureSchema(_options)
        };

        // #573: force the providers the CONFIGURATION implies before asking whether there are any.
        // Providers are materialized lazily on first GetProvider<T>(), so a process that configured a
        // store and never used it — which is exactly what `db-ef-migration add` is — saw an empty
        // registry and declared no document tables at all. The generated migration carried the event
        // store and nothing else, while Marten's equivalent carried the projection's document table.
        if (_options.Providers != null)
        {
            Internal.ConfiguredDocumentProviders.MaterializeConfigured(_options);

            if (_options.Providers.AllProviders.Any())
            {
                schemas.Add(new DocumentFeatureSchema(_options));
            }
        }

        if (_options.ExtendedSchemaObjects.Count > 0)
        {
            schemas.Add(new ExtendedObjectsFeatureSchema(_options.ExtendedSchemaObjects));
        }

        return schemas.ToArray();
    }

    /// <summary>
    ///     The TCP port in a SQL Server data source, <c>host,1433</c> or <c>tcp:host,1433</c>, or null when it names
    ///     none (the default instance's port, or a named instance resolved through the SQL Browser).
    /// </summary>
    internal static int? PortOf(string? dataSource)
    {
        if (string.IsNullOrWhiteSpace(dataSource)) return null;

        var comma = dataSource.LastIndexOf(',');
        if (comma < 0) return null;

        return int.TryParse(dataSource[(comma + 1)..].Trim(), System.Globalization.NumberStyles.None,
            System.Globalization.CultureInfo.InvariantCulture, out var port)
            ? port
            : null;
    }

    /// <summary>
    ///     #583 — the descriptor JasperFx's <c>db-list</c> renders, and the shape monitoring tools key on.
    ///     Mirrors <c>MartenDatabase.Describe()</c> field for field; the two properties below were the
    ///     ones Polecat left at their defaults, and both of them show up in <c>db-list</c> output.
    /// </summary>
    public override DatabaseDescriptor Describe()
    {
        var builder = new SqlConnectionStringBuilder(_connectionString);
        return new DatabaseDescriptor
        {
            Engine = SqlServerProvider.EngineName,
            ServerName = builder.DataSource ?? string.Empty,

            // JasperFx 3.39: ServerKey, what build-slot limits and Wolverine's placement key on, is the host plus this
            // port, so two databases on one host but different ports count as two servers. ServerName keeps the
            // data source as written, since DatabaseUri() is built from it and is persisted elsewhere.
            Port = PortOf(builder.DataSource),
            DatabaseName = builder.InitialCatalog ?? string.Empty,

            // Without this, DatabaseDescriptor.SubjectUri keeps its "database://unknown" default and
            // db-list reports a Polecat store as belonging to nothing, where the equivalent Marten
            // app reports "marten://store". Static rather than per-store, matching
            // MartenDatabase.Describe(): the SystemPart's own subject is what distinguishes ancillary
            // stores in the resource model (see PolecatSystemPart<T>).
            SubjectUri = PolecatSystemPart.PolecatStoreUri,

            // DatabaseUri() is {engine}://{server}/{database}/{schema} with the empty parts dropped, so
            // leaving this unset rendered "sqlserver://localhost/" — no schema, while the Wolverine
            // database sitting next to it in the same table rendered "sqlserver://localhost/dbo".
            SchemaOrNamespace = _options.DatabaseSchemaName,

            Subject = GetType().FullNameInCode(),
            Identifier = Identifier
        };
    }

    public async Task<long> ProjectionProgressFor(ShardName name, CancellationToken token = default)
    {
        try
        {
            // #148: route through Options.ResiliencePipeline like the rest of the
            // database access. PolecatDatabase owns its own connection (it has no
            // session), so it wraps the work in the pipeline directly.
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, progressionTable, identity, unicode) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"""
                    SELECT last_seq_id FROM {progressionTable}
                    WHERE name = @name;
                    """;
                cmd.Parameters.AddKey("@name", identity, unicode);

                var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return result is long seq ? seq : 0;
            }, (Connections, _events.ProgressionTableName, name.Identity, _events.UnicodeKeys), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no progression storage means nothing has been observed, which is what a missing row
            // already reports. See MissingStorageDetection.
            return 0;
        }
    }

    // #220 (jasperfx#473 / #474, JasperFx.Events 2.16.0): exact-identity progression delete.
    // The JasperFx.Events default throws NotSupportedException, so Polecat must override this or
    // the operation is inert. Unlike the prefix-LIKE DeleteProjectionProgressAsync path on
    // DocumentStore.EventStore.cs, this matches the *raw* ShardName.Identity with exact equality so
    // ejecting (e.g.) "claim_lines:V9:All" cannot drop "claim_lines:V9:AllOther"-style siblings.
    // No registration check by design: the abstraction targets orphaned/unregistered shards too
    // (CritterWatch #476 "Eject Shard"). A non-existent identity is a clean zero-row no-op.
    public async Task DeleteProjectionProgressByShardNameAsync(string shardIdentity, CancellationToken token = default)
    {
        // #677: the ONE write covered by the missing-storage guard, for the reason the comment above
        // already gives — this method's contract is a clean no-op for a row that is not there, and a
        // whole missing table is the same answer for the same reason. Every other write still throws:
        // silently dropping a progression or telemetry write is worse than a read returning nothing.
        // Marten drew the line in exactly this place (marten#5512).
        try
        {
            await executeAsync(static async (state, ct) =>
            {
                var (connections, progressionTable, identity, unicode) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"DELETE FROM {progressionTable} WHERE name = @identity;";
                cmd.Parameters.AddKey("@identity", identity, unicode);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }, (Connections, _events.ProgressionTableName, shardIdentity, _events.UnicodeKeys), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
        }

        // marten#6003 / #1053: an ejected shard starts again from nothing, so its parks and slice index rows go with
        // its progression. That covers ejecting a retired projection version too.
        await deleteParkingForShardAsync(shardIdentity, token).ConfigureAwait(false);
    }

    // marten#5001 / CritterWatch#750: persist the async daemon's extended telemetry (heartbeat,
    // agent_status, pause_reason, running_on_node) that the shared ExtendedProgressionWriter drives
    // through IEventDatabase.WriteExtendedProgressionAsync (the default is a no-op). Mirrors Marten's
    // mt_mark_event_progression_extended: TELEMETRY — decorate a progression row's extended columns and
    // never touch an existing row's last_seq_id/last_updated, because the row's position is owned by the
    // projection batch commit, and updating last_seq_id on a throttled heartbeat would roll committed
    // progress backwards (the "clobber" defect). A state WITHOUT a failure is an UPDATE of an existing row,
    // so a shard with no row yet is skipped until the first commit creates it. running_on_node stays NULL
    // until a distribution layer stamps AssignedNodeNumber onto the published ShardState
    // (Wolverine-managed distribution), which the writer carries into RunningOnNode.
    //
    // #1112 (marten#6127, fisher#660): a state that CARRIES a failure creates the row when there isn't one.
    // A shard that pauses on its first batch, a ParkedLimitReached pause included, has never committed, so
    // its failure was written nowhere, and nothing reading the database (the parked identities health check
    // on another node, the CLI, CritterWatch) could see it. The row goes in at max(state.Sequence, 0), which
    // for a shard that never committed is the floor it started from, so it does not change where the shard
    // starts next time. An existing row only gets the telemetry and failure columns, never a new
    // last_seq_id. The shard's first commit, a MERGE (RecordProgressionOperation), takes a row at 0 over and
    // clears the failure it carried.
    //
    // #368 / jasperfx#565: the four failure_* columns follow a DIFFERENT rule from the rest. They are
    // written when the state carries a ShardFailure, CLEARED when a ShardAction.Started arrives without
    // one (a recovered shard must stop reporting the reason it paused an hour ago, or every supervisor
    // built on this alerts forever), and otherwise LEFT ALONE. That last case is load-bearing:
    // SubscriptionAgent publishes a plain Stopped right behind a Paused, and an unconditional write would
    // erase the reason microseconds after recording it. The CASE expressions keep that conditional in the
    // one statement rather than branching the SQL.
    public Task WriteExtendedProgressionAsync(ShardState state, CancellationToken token = default)
        => WriteExtendedProgressionAsync([state], token);

    // #437 (marten 334283ee7 + marten#5167 / ef2c117db): the batch overload. JasperFx's
    // ExtendedProgressionWriter coalesces a database's shard states and hands the whole flush over
    // here; the default interface member just looped the single-state overload, and Polecat never
    // overrode it — so a flush of N states rented N connections. Under per-tenant agent fan-out
    // (agents = projections x tenants) that drove a sharded deployment straight into its server's
    // connection ceiling (jasperfx#553).
    //
    // What this is NOT is one statement or one transaction, and both halves are deliberate:
    //
    //   * NOT one multi-row statement. Marten's first cut (334283ee7) was exactly that, and it built
    //     a lock convoy (marten#5167): a multi-row UPDATE takes a row lock on EVERY row it matches
    //     and holds all of them to commit, so one slow projection batch sitting on one progression
    //     row stalled the telemetry write of every OTHER shard on the database, and transitively
    //     whatever those shards had queued behind it. SQL Server is at least as exposed as
    //     PostgreSQL here — arguably more, given lock escalation on a small hot table. Blast radius
    //     has to be "the shard this write is about", not "every shard on this database".
    //   * NOT one transaction. Each ExecuteNonQueryAsync below is its own implicit transaction, so
    //     the loop never holds more than a single row lock at a time. The saving that jasperfx#553
    //     asked for is the CONNECTION, and N statements on one connection cost one rent.
    //
    // Writes go in shard-name order so two writers racing over the same rows cannot take their locks
    // in opposite orders and deadlock. The NOT EXISTS(... INTERSECT ...) guard makes replaying
    // unchanged telemetry a zero-row write rather than a fresh row version — the SET list is
    // unconditional, so without it every flush rewrote every matched row whether anything had changed
    // or not, and each avoided rewrite is also an avoided row lock. INTERSECT is used rather than
    // `IS DISTINCT FROM` because it treats NULLs as equal on every supported server version.
    public async Task WriteExtendedProgressionAsync(IReadOnlyList<ShardState> states,
        CancellationToken token = default)
    {
        if (states.Count == 0)
        {
            return;
        }

        // The writer already hands these over sorted, but a direct caller need not, and the ordering
        // is what keeps two racing writers from deadlocking against each other.
        var ordered = states.OrderBy(x => x.ShardName, StringComparer.Ordinal).ToArray();

        await executeAsync(static async (s, ct) =>
        {
            var (connections, progressionTable, shardStates, unicode) = s;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var update = conn.CreateCommand();
            update.CommandText = extendedProgressionUpdateSql(progressionTable);
            var updateParameters = new ExtendedProgressionParameters(update, unicode, withStartPosition: false);

            // #1112: only built when a flush carries a failure, which is rare
            SqlCommand? upsert = null;
            ExtendedProgressionParameters? upsertParameters = null;

            try
            {
                foreach (var shardState in shardStates)
                {
                    if (shardState.Failure == null)
                    {
                        updateParameters.Apply(shardState);

                        // One ExecuteNonQueryAsync per shard, deliberately: each is its own implicit
                        // transaction, so this loop never holds more than a single row lock at a time.
                        await update.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        continue;
                    }

                    // #1112: a failure must land even when the shard has never committed, so it creates the
                    // row at the position the shard started from if there isn't one. Still one row, one statement.
                    if (upsert == null)
                    {
                        upsert = conn.CreateCommand();
                        upsert.CommandText = extendedProgressionUpsertSql(progressionTable);
                        upsertParameters = new ExtendedProgressionParameters(upsert, unicode, withStartPosition: true);
                    }

                    upsertParameters!.Apply(shardState);
                    await upsert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }
            finally
            {
                if (upsert != null)
                {
                    await upsert.DisposeAsync().ConfigureAwait(false);
                }
            }
        }, (Connections, _events.ProgressionTableName, ordered, _events.UnicodeKeys), token).ConfigureAwait(false);
    }

    // The failure_* columns of a state without a failure: written only when @touchFailure says so (#368)
    private const string TouchedFailureCategory =
        "CASE WHEN @touchFailure = 1 THEN @failureCategory ELSE failure_category END";

    private const string TouchedFailureSequence =
        "CASE WHEN @touchFailure = 1 THEN @failureSequence ELSE failure_event_sequence END";

    private const string TouchedFailureEventType =
        "CASE WHEN @touchFailure = 1 THEN @failureEventType ELSE failure_event_type END";

    private const string TouchedFailureTenantId =
        "CASE WHEN @touchFailure = 1 THEN @failureTenantId ELSE failure_event_tenant_id END";

    private static string extendedProgressionUpdateSql(string progressionTable) => $"""
        UPDATE {progressionTable}
        SET heartbeat = @heartbeat,
            agent_status = @status,
            pause_reason = @reason,
            running_on_node = @node,
            failure_category = {TouchedFailureCategory},
            failure_event_sequence = {TouchedFailureSequence},
            failure_event_type = {TouchedFailureEventType},
            failure_event_tenant_id = {TouchedFailureTenantId},
            parked_count = COALESCE(@parked, parked_count)
        WHERE name = @name
          AND NOT EXISTS (
              SELECT heartbeat, agent_status, pause_reason, running_on_node,
                     failure_category, failure_event_sequence, failure_event_type, failure_event_tenant_id,
                     parked_count
              INTERSECT
              SELECT @heartbeat, @status, @reason, @node,
                     {TouchedFailureCategory},
                     {TouchedFailureSequence},
                     {TouchedFailureEventType},
                     {TouchedFailureTenantId},
                     COALESCE(@parked, parked_count)
          );
        """;

    // #1112 (marten#6127): the write for a state that carries a failure. The update branch is the statement
    // above with the failure always written; the insert branch creates the row of a shard that has not
    // committed yet, at its start position. last_seq_id is only ever set by the insert, never by the update,
    // so a committed position is never moved. UPDLOCK, HOLDLOCK for the same reason as the first commit's
    // MERGE (#500): without it this and the shard's first commit could both miss the row and both insert.
    private static string extendedProgressionUpsertSql(string progressionTable) => $"""
        MERGE {progressionTable} WITH (UPDLOCK, HOLDLOCK) AS target
        USING (SELECT @name AS name) AS source ON target.name = source.name
        WHEN MATCHED AND NOT EXISTS (
                SELECT target.heartbeat, target.agent_status, target.pause_reason, target.running_on_node,
                       target.failure_category, target.failure_event_sequence, target.failure_event_type,
                       target.failure_event_tenant_id, target.parked_count
                INTERSECT
                SELECT @heartbeat, @status, @reason, @node,
                       @failureCategory, @failureSequence, @failureEventType, @failureTenantId,
                       COALESCE(@parked, target.parked_count)
            ) THEN UPDATE SET
                heartbeat = @heartbeat,
                agent_status = @status,
                pause_reason = @reason,
                running_on_node = @node,
                failure_category = @failureCategory,
                failure_event_sequence = @failureSequence,
                failure_event_type = @failureEventType,
                failure_event_tenant_id = @failureTenantId,
                parked_count = COALESCE(@parked, target.parked_count)
        WHEN NOT MATCHED THEN INSERT
                (name, last_seq_id, heartbeat, agent_status, pause_reason, running_on_node, failure_category,
                 failure_event_sequence, failure_event_type, failure_event_tenant_id, parked_count)
            VALUES (source.name, @startPosition, @heartbeat, @status, @reason, @node, @failureCategory,
                    @failureSequence, @failureEventType, @failureTenantId, @parked);
        """;

    // The parameters both extended progression statements bind, by name
    private sealed class ExtendedProgressionParameters
    {
        private readonly SqlParameter _name;
        private readonly SqlParameter _heartbeat;
        private readonly SqlParameter _status;
        private readonly SqlParameter _reason;
        private readonly SqlParameter _node;
        private readonly SqlParameter? _touchFailure;
        private readonly SqlParameter _failureCategory;
        private readonly SqlParameter _failureSequence;
        private readonly SqlParameter _failureEventType;
        private readonly SqlParameter _failureTenantId;
        private readonly SqlParameter _parked;
        private readonly SqlParameter? _startPosition;

        public ExtendedProgressionParameters(SqlCommand command, bool unicode, bool withStartPosition)
        {
            _name = command.Parameters.AddKey("@name", null, unicode);
            _heartbeat = command.Parameters.AddWithValue("@heartbeat", DBNull.Value);
            _status = command.Parameters.AddWithValue("@status", DBNull.Value);
            _reason = command.Parameters.AddWithValue("@reason", DBNull.Value);
            _node = command.Parameters.AddWithValue("@node", DBNull.Value);
            _failureCategory = command.Parameters.AddVarChar("@failureCategory", null);
            _failureSequence = command.Parameters.AddWithValue("@failureSequence", DBNull.Value);
            _failureEventType = command.Parameters.AddVarChar("@failureEventType", null);
            _failureTenantId = command.Parameters.AddKey("@failureTenantId", null, unicode);

            // #1053: null when the state doesn't say (a shard that doesn't park), which leaves the column alone
            _parked = command.Parameters.Add("@parked", System.Data.SqlDbType.Int);

            // The upsert always writes the failure it was handed, so it has no use for @touchFailure
            if (withStartPosition)
            {
                _startPosition = command.Parameters.Add("@startPosition", System.Data.SqlDbType.BigInt);
            }
            else
            {
                _touchFailure = command.Parameters.AddWithValue("@touchFailure", 0);
            }
        }

        public void Apply(ShardState state)
        {
            var failure = state.Failure;

            _name.Value = state.ShardName;
            _heartbeat.Value = (object?)state.LastHeartbeat ?? DBNull.Value;
            _status.Value = (object?)state.AgentStatus ?? DBNull.Value;
            _reason.Value = (object?)state.PauseReason ?? DBNull.Value;
            _node.Value = (object?)state.RunningOnNode ?? DBNull.Value;

            if (_touchFailure != null)
            {
                // #368 / jasperfx#565: the failure_* columns are written when the state carries a
                // ShardFailure, CLEARED when a ShardAction.Started arrives without one, and otherwise
                // LEFT ALONE — SubscriptionAgent publishes a plain Stopped right behind a Paused, and
                // an unconditional write would erase the reason microseconds after recording it.
                _touchFailure.Value = failure != null || state.Action == ShardAction.Started ? 1 : 0;
            }

            // The enum NAME, never the ordinal — reordering ShardFailureCategory must not silently
            // re-label rows written by an older deployment.
            _failureCategory.Value = (object?)failure?.Category.ToString() ?? DBNull.Value;
            _failureSequence.Value = (object?)failure?.Event?.Sequence ?? DBNull.Value;
            _failureEventType.Value = (object?)failure?.Event?.EventTypeName ?? DBNull.Value;
            _failureTenantId.Value = (object?)failure?.Event?.TenantId ?? DBNull.Value;
            _parked.Value = (object?)state.ParkedCount ?? DBNull.Value;

            if (_startPosition != null)
            {
                // #1112: a shard that never committed publishes the floor it started from as its sequence
                // (SubscriptionAgent sets LastCommitted to the start floor), so this is where it starts again
                _startPosition.Value = Math.Max(state.Sequence, 0);
            }
        }
    }

    public Task<IReadOnlyList<ShardState>> AllProjectionProgress(CancellationToken token = default)
        => AllProjectionProgress(tenantId: null, token);

    /// <summary>
    ///     #441: the tenant-filtered progression read. The JasperFx abstraction has carried this overload
    ///     since jasperfx#407 with a default that <em>throws</em> for a non-null tenant, and Polecat had
    ///     never overridden it — so every consumer reading progression through the shared contracts
    ///     (per-tenant progression views, per-tenant rebuild scoping) simply could not scope to a tenant on
    ///     the SQL Server flavour.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         A null <paramref name="tenantId" /> is store-global and returns every row, which is the
    ///         tenant-less overload's behaviour unchanged.
    ///     </para>
    ///     <para>
    ///         Rows are matched <b>structurally</b>, by parsing each name back into a
    ///         <see cref="ShardName" /> and comparing its <c>TenantId</c> — never by testing whether the
    ///         name ends with the tenant id. That is the marten#5179 lesson: the shard grammar has
    ///         versioned and tenant-scoped forms (<c>Name:V2:All:tenant</c>), a tenant id may legally
    ///         contain a <c>:</c> or end with another tenant's id as a suffix, and a string test gets all
    ///         of those wrong in a way that silently returns another tenant's progress.
    ///     </para>
    ///     <para>
    ///         The SQL <c>LIKE</c> is a narrowing pass only, so a fleet with thousands of tenants does not
    ///         drag every projection x tenant row across the wire to keep a handful. Its pattern is
    ///         escaped and anchored on the <c>:</c> separator (see <c>ProgressionNameFilter</c>), and the
    ///         <c>ShardName.TryParse</c> check above remains the authority on what actually matches.
    ///     </para>
    /// </remarks>
    public async Task<IReadOnlyList<ShardState>> AllProjectionProgress(string? tenantId,
        CancellationToken token = default)
    {
        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, events, tenant) = state;
                var list = new List<ShardState>();

                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                // #705 / jasperfx#924: last_updated comes back on BOTH shapes and sits last, after the
                // optional extended block, so the ordinals of everything already read stay put.
                var columns = events.EnableExtendedProgressionTracking
                    ? "name, last_seq_id, heartbeat, agent_status, pause_reason, running_on_node, warning_behind_threshold, critical_behind_threshold, failure_category, failure_event_sequence, failure_event_type, failure_event_tenant_id, last_updated, parked_count"
                    : "name, last_seq_id, last_updated";

                if (tenant == null)
                {
                    cmd.CommandText = $"SELECT {columns} FROM {events.ProgressionTableName};";
                }
                else
                {
                    cmd.CommandText =
                        $"SELECT {columns} FROM {events.ProgressionTableName} WHERE name LIKE @tenantSuffix ESCAPE '{ProgressionNameFilter.LikeEscapeCharacter}';";
                    cmd.Parameters.AddKey("@tenantSuffix",
                        "%:" + ProgressionNameFilter.EscapeLikePattern(tenant), events.UnicodeKeys);
                }

                await using var reader = (await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false));
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    var name = reader.GetString(0);

                    // The LIKE above only narrows. Whether a row genuinely belongs to this tenant is decided
                    // structurally, on the parsed ShardName — a tenant id containing a ':' or ending with
                    // another tenant's id would fool any string test (marten#5179).
                    if (tenant != null &&
                        !(ShardName.TryParse(name, out var parsed) && parsed?.TenantId == tenant))
                    {
                        continue;
                    }

                    var seq = reader.GetInt64(1);
                    var shardState = new ShardState(name, seq);

                    // #705 — LIVENESS, not progress: the progression row's own last_updated. Without it a
                    // monitor reading AllProjectionProgress cannot tell "caught up, no new events" from
                    // "no longer maintained" (CritterWatch#1359). The ordinal differs by shape, hence the
                    // conditional rather than a fixed index.
                    var lastUpdatedOrdinal = events.EnableExtendedProgressionTracking ? 12 : 2;
                    if (!reader.IsDBNull(lastUpdatedOrdinal))
                    {
                        shardState.LastUpdated = reader.GetDateTimeOffset(lastUpdatedOrdinal);
                    }

                    if (events.EnableExtendedProgressionTracking)
                    {
                        if (!reader.IsDBNull(2)) shardState.LastHeartbeat = reader.GetDateTimeOffset(2);
                        if (!reader.IsDBNull(3)) shardState.AgentStatus = reader.GetString(3);
                        if (!reader.IsDBNull(4)) shardState.PauseReason = reader.GetString(4);
                        if (!reader.IsDBNull(5)) shardState.RunningOnNode = reader.GetInt32(5);
                        if (!reader.IsDBNull(6)) shardState.WarningBehindThreshold = reader.GetInt64(6);
                        if (!reader.IsDBNull(7)) shardState.CriticalBehindThreshold = reader.GetInt64(7);

                        // #368 / jasperfx#565: rehydrate the classified failure so a consumer polling the
                        // database — which is the only channel left when the publishing node is down — gets
                        // the same shape a live ShardState observer does, rather than only being able to see
                        // that the shard is Paused.
                        shardState.Failure = BuildFailure(
                            reader.IsDBNull(8) ? null : reader.GetString(8),
                            reader.IsDBNull(9) ? null : reader.GetInt64(9),
                            reader.IsDBNull(10) ? null : reader.GetString(10),
                            reader.IsDBNull(11) ? null : reader.GetString(11),
                            shardState);

                        // #1053 (marten#6003): after last_updated, so no earlier ordinal moved
                        if (!reader.IsDBNull(13)) shardState.ParkedCount = reader.GetInt32(13);
                    }

                    list.Add(shardState);
                }

                return (IReadOnlyList<ShardState>)list;
            }, (Connections, _events, tenantId), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: nothing observed. Note this read is the 207 case as much as the 208 one — it selects
            // heartbeat/agent_status/... under EnableExtendedProgressionTracking, none of which exist on a
            // pc_event_progression created before that feature was migrated in.
            return [];
        }
    }

    /// <summary>
    ///     Placeholder for <see cref="ShardFailure.ExceptionType" /> / <see cref="ShardFailure.RootExceptionType" />
    ///     on a failure rehydrated from the database, where the exception types were never persisted. Both
    ///     members are <c>required</c> on the record, so a sentinel is unavoidable; a distinctive one beats
    ///     an empty string that reads like a real (blank) type name.
    /// </summary>
    internal const string UnknownExceptionType = "Unknown";

    /// <summary>
    ///     #368 / jasperfx#565: the persisted row is a lossy projection of <see cref="ShardFailure" /> — by
    ///     design, since the columns exist to answer "why is this shard down" and not to reconstitute an
    ///     exception. <c>failure_category</c> is the presence flag: no category means no failure to report,
    ///     and an unparseable one (a category name written by a newer deployment) is treated the same way
    ///     rather than guessing.
    /// </summary>
    private static ShardFailure? BuildFailure(string? category, long? sequence, string? eventTypeName,
        string? tenantId, ShardState state)
    {
        if (string.IsNullOrEmpty(category) || !Enum.TryParse<ShardFailureCategory>(category, out var parsed))
        {
            return null;
        }

        // ShardFailure.Detail is exactly what PauseReason has always carried, which is why the text needed
        // no column of its own. Message is the same text here: the short form is a property of the live
        // Exception, and that is not persisted.
        var detail = state.PauseReason ?? string.Empty;

        return new ShardFailure
        {
            Category = parsed,
            // Not persisted — the reason text in Detail is what an operator acts on, and inventing a type
            // name would be worse than admitting we don't have one.
            ExceptionType = UnknownExceptionType,
            RootExceptionType = UnknownExceptionType,
            Message = detail,
            Detail = detail,
            // The pause/stop publication stamps LastHeartbeat at the moment it classifies the failure, so
            // the persisted heartbeat is the closest thing the row has to the failure's timestamp.
            OccurredAt = state.LastHeartbeat ?? default,
            Event = sequence.HasValue
                ? new EventFailureDetails
                {
                    Sequence = sequence.Value, EventTypeName = eventTypeName, TenantId = tenantId
                }
                : null
        };
    }

    // #324 (jasperfx#435 / jasperfx#518): targeted per-cell progression read. The JasperFx.Events
    // default throws NotSupportedException — null is the meaningful "no row yet" answer, so a store
    // that has not implemented this must not report a live cell as absent. This override reads the
    // single (projection, tenant) row from pc_event_progression.
    //
    // The progression row is keyed by ShardName.Identity (the daemon writes range.ShardName.Identity;
    // see PolecatProjectionBatch.RecordProgress). Tenant is always the trailing ":{tenant}" segment of
    // the identity grammar (ShardName ctor), and a null/default tenant carries no suffix — matching the
    // abstraction's "null tenantId => store-global on a non-tenanted store, or the default-tenant row
    // on a tenanted store". So the lookup key is projectionName as-is when tenantId is null, or
    // "{projectionName}:{tenantId}" otherwise. heartbeat + agent_status are only present under
    // EnableExtendedProgressionTracking; without it, AgentStatus/LastHeartbeat come back null.
    public async ValueTask<ProjectionProgressRow?> ReadProjectionProgressAsync(
        string projectionName, string? tenantId, CancellationToken token)
    {
        try
        {
            var name = string.IsNullOrEmpty(tenantId) ? projectionName : $"{projectionName}:{tenantId}";

            return await executeAsync(static async (state, ct) =>
            {
                var (connections, events, projName, tenant, lookupName) = state;

                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                // #705: last_updated last on both shapes, so existing ordinals do not move.
                cmd.CommandText = events.EnableExtendedProgressionTracking
                    ? $"SELECT last_seq_id, heartbeat, agent_status, last_updated FROM {events.ProgressionTableName} WHERE name = @name;"
                    : $"SELECT last_seq_id, last_updated FROM {events.ProgressionTableName} WHERE name = @name;";
                cmd.Parameters.AddKey("@name", lookupName, events.UnicodeKeys);

                await using var reader = (await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false));
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    // No row for this (projection, tenant) pair yet — the meaningful "not observed" answer.
                    return (ProjectionProgressRow?)null;
                }

                var seq = reader.GetInt64(0);
                DateTimeOffset? heartbeat = null;
                string? agentStatus = null;
                if (events.EnableExtendedProgressionTracking)
                {
                    if (!reader.IsDBNull(1)) heartbeat = reader.GetDateTimeOffset(1);
                    if (!reader.IsDBNull(2)) agentStatus = reader.GetString(2);
                }

                var lastUpdatedOrdinal = events.EnableExtendedProgressionTracking ? 3 : 1;
                DateTimeOffset? lastUpdated = reader.IsDBNull(lastUpdatedOrdinal)
                    ? null
                    : reader.GetDateTimeOffset(lastUpdatedOrdinal);

                return new ProjectionProgressRow(projName, tenant, seq, agentStatus, heartbeat)
                {
                    LastUpdated = lastUpdated
                };
            }, (Connections, _events, projectionName, tenantId, name), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no progression storage means nothing has been observed, which is the same answer a
            // missing row already gives. See MissingStorageDetection.
            return null;
        }
    }

    // #333 / jasperfx#529 — exact per-cell progression read. Unlike the (projectionName, tenantId) overload
    // above this does no collapsing: it looks up the single pc_event_progression row whose name equals the
    // full ShardName.Identity verbatim (the daemon writes range.ShardName.Identity), so a blue/green deploy's
    // versions, a sliced projection's shard keys, and per-tenant partitions each address their own row. A
    // ShardKey of "All" is the projection's global cell. heartbeat + agent_status are only present under
    // EnableExtendedProgressionTracking; without it AgentStatus/LastHeartbeat come back null.
    public async ValueTask<ProjectionProgressRow?> ReadProjectionProgressAsync(
        ShardName name, CancellationToken token)
    {
        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, events, shard) = state;

                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                // #705: last_updated last on both shapes, so existing ordinals do not move.
                cmd.CommandText = events.EnableExtendedProgressionTracking
                    ? $"SELECT last_seq_id, heartbeat, agent_status, last_updated FROM {events.ProgressionTableName} WHERE name = @name;"
                    : $"SELECT last_seq_id, last_updated FROM {events.ProgressionTableName} WHERE name = @name;";
                cmd.Parameters.AddKey("@name", shard.Identity, events.UnicodeKeys);

                await using var reader = (await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false));
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    // No row for this identity yet — the meaningful "not observed" answer.
                    return (ProjectionProgressRow?)null;
                }

                var seq = reader.GetInt64(0);
                DateTimeOffset? heartbeat = null;
                string? agentStatus = null;
                if (events.EnableExtendedProgressionTracking)
                {
                    if (!reader.IsDBNull(1)) heartbeat = reader.GetDateTimeOffset(1);
                    if (!reader.IsDBNull(2)) agentStatus = reader.GetString(2);
                }

                var lastUpdatedOrdinal = events.EnableExtendedProgressionTracking ? 3 : 1;
                DateTimeOffset? lastUpdated = reader.IsDBNull(lastUpdatedOrdinal)
                    ? null
                    : reader.GetDateTimeOffset(lastUpdatedOrdinal);

                return new ProjectionProgressRow(shard.Name, shard.TenantId, seq, agentStatus, heartbeat)
                {
                    LastUpdated = lastUpdated
                };
            }, (Connections, _events, name), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no progression storage means nothing has been observed, which is the same answer a
            // missing row already gives. See MissingStorageDetection.
            return null;
        }
    }

    public async Task<long> FetchHighestEventSequenceNumber(CancellationToken token)
    {
        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, eventsTable) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT ISNULL(MAX(seq_id), 0) FROM {eventsTable};";

                var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return result is long seq ? seq : 0;
            }, (Connections, _events.EventsTableName), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no events table, so no sequence has been assigned — which is what an empty one reports.
            return 0;
        }
    }

    /// <summary>
    ///     #1250 (jasperfx#503, TenantPartitionedEventsCompliance): the head of one tenant's own sequence under
    ///     <c>Events.UseTenantPartitionedEvents</c>, where each tenant draws its own seq_id. Null is store-global.
    /// </summary>
    async Task<long> IEventDatabase.FetchHighestEventSequenceNumber(string? tenantId, CancellationToken token)
    {
        if (tenantId == null) return await FetchHighestEventSequenceNumber(token).ConfigureAwait(false);

        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, eventsTable, tenant) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT ISNULL(MAX(seq_id), 0) FROM {eventsTable} WHERE tenant_id = @tenant_id;";
                cmd.Parameters.AddWithValue("@tenant_id", tenant);

                var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return result is long seq ? seq : 0;
            }, (Connections, _events.EventsTableName, tenantId), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            return 0;
        }
    }

    public async Task<long?> FindEventStoreFloorAtTimeAsync(DateTimeOffset timestamp, CancellationToken token)
    {
        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, eventsTable, ts) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                // Mirror Marten's MartenDatabase.FindEventStoreFloorAtTimeAsync: the floor is the
                // earliest event at or AFTER the target timestamp (the first sequence the rewind
                // re-applies from). A target before all events therefore resolves to the earliest
                // event's seq_id rather than NULL, so a ToTimestamp rewind re-applies the full stream
                // (within the documented one-event daemon floor boundary). See polecat#205.
                cmd.CommandText = $"""
                    SELECT MIN(seq_id) FROM {eventsTable}
                    WHERE timestamp >= @ts;
                    """;
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime());

                var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return result is long seq ? (long?)seq : null;
            }, (Connections, _events.EventsTableName, timestamp), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no events table, so there is no floor to rewind to.
            return null;
        }
    }

    /// <summary>
    ///     The floor at <paramref name="timestamp" /> within ONE tenant's events — the earliest seq_id at
    ///     or after it that belongs to <paramref name="tenantId" />. A null tenant is the store-global
    ///     floor above.
    /// </summary>
    /// <remarks>
    ///     jasperfx#1025 (JasperFx 2.91.0): under per-tenant event partitioning the daemon rewinds a
    ///     subscription tenant by tenant, and resolves a timestamp rewind through this overload. Each
    ///     tenant draws its own sequence there, so the store-global floor is a position in some OTHER
    ///     tenant's numbering. The interface default throws <see cref="NotSupportedException" /> for a
    ///     tenant, which made every per-tenant timestamp rewind fail. Mirrors Marten's
    ///     <c>MartenDatabase.FindEventStoreFloorAtTimeAsync(timestamp, tenantId, token)</c>.
    /// </remarks>
    public async Task<long?> FindEventStoreFloorAtTimeAsync(DateTimeOffset timestamp, string? tenantId,
        CancellationToken token)
    {
        if (tenantId == null)
        {
            return await FindEventStoreFloorAtTimeAsync(timestamp, token).ConfigureAwait(false);
        }

        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, eventsTable, ts, tenant, unicode) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"""
                    SELECT MIN(seq_id) FROM {eventsTable}
                    WHERE timestamp >= @ts AND tenant_id = @tenant_id;
                    """;
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime());
                // #363: tenant_id is varchar, so bind varchar or the predicate scans.
                cmd.Parameters.AddKey("@tenant_id", tenant, unicode);

                var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return result is long seq ? (long?)seq : null;
            }, (Connections, _events.EventsTableName, timestamp, tenantId, _events.UnicodeKeys), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no events table, so there is no floor to rewind to.
            return null;
        }
    }

    /// <summary>
    ///     jasperfx#1150: for each position, the timestamp of the first live (unarchived) event after it, or
    ///     null when there is none. Monitoring turns a projection shard's lag in events into a lag in time
    ///     with it.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>One command, one round trip, whatever the number of positions.</b> SQL Server has no array
    ///         parameters, so the positions travel as one JSON array and <c>OPENJSON</c> unpacks them (the #363
    ///         id-list pattern), each lookup being an <c>OUTER APPLY</c> of <c>TOP (1) ... ORDER BY seq_id</c>.
    ///         One parameter also keeps a large fleet (shards times tenants) clear of the 2100-parameter limit,
    ///         and the text is fixed per store configuration, so the plan is reused across polls.
    ///     </para>
    ///     <para>
    ///         <b>Every lookup is a seek on the clustered key</b>, which leads with <c>seq_id</c> in every
    ///         table shape: never a <c>COUNT</c>, never a scan. <c>is_archived = 0</c> skips archived events as
    ///         <see cref="PolecatEventLoader" /> does, and under archived-stream partitioning it also confines
    ///         the seek to the active partition.
    ///     </para>
    ///     <para>
    ///         <b>Which tenant a position names.</b> A null tenant means every tenant. A named one filters
    ///         only where events carry a tenant (conjoined tenancy); under single tenancy every event is the
    ///         default tenant's and the tenant is ignored. Conjoined without per-tenant sequencing keeps one
    ///         global <c>seq_id</c>, so the tenant is a residual predicate on the same seek, as it is on the
    ///         daemon's tenant-scoped load.
    ///     </para>
    ///     <para>
    ///         Under <see cref="Events.EventGraph.UseTenantPartitionedEvents" /> each tenant numbers its own
    ///         events, so a tenant's position only means anything in its own partition. The lookup names the
    ///         tenant's CURRENT <c>tenant_ordinal</c> from the registry, which is the partition its sequence
    ///         belongs to, so the seek is confined to it. Without the ordinal it would seek every partition and
    ///         walk the other tenants' rows past the position, which is the scan this must not be. A tenant
    ///         the registry does not have has appended nothing, so it is caught up. Events a tenant left on
    ///         an earlier ordinal (removed with <c>RetainData</c> and added back on another) are outside its
    ///         current sequence, and are not looked at.
    ///     </para>
    ///     <para>
    ///         Duplicate positions are looked up once and answered once each, in the order asked.
    ///     </para>
    /// </remarks>
    public async Task<IReadOnlyList<PendingEventAge>> FetchFirstEventTimestampsAfterAsync(
        IReadOnlyList<(string? TenantId, long Sequence)> positions, CancellationToken token = default)
    {
        if (positions.Count == 0) return [];

        // Single tenancy: every event is the default tenant's, so a named tenant narrows nothing.
        var filtersByTenant = _events.TenancyStyle == TenancyStyle.Conjoined;

        var lookups = new Dictionary<(string? TenantId, long Sequence), int>();
        var lookupIndexes = new int[positions.Count];
        for (var i = 0; i < positions.Count; i++)
        {
            var key = (filtersByTenant ? positions[i].TenantId : null, positions[i].Sequence);
            if (!lookups.TryGetValue(key, out var index))
            {
                index = lookups.Count;
                lookups.Add(key, index);
            }

            lookupIndexes[i] = index;
        }

        var timestamps = new DateTimeOffset?[lookups.Count];

        try
        {
            await executeAsync(static async (state, ct) =>
            {
                var (connections, events, lookups, timestamps) = state;

                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = FirstEventTimestampsAfterSql(events);
                cmd.Parameters.Add(new SqlParameter("@positions", WritePositionsAsJsonArray(lookups))
                {
                    SqlDbType = System.Data.SqlDbType.NVarChar
                });

                await using var reader = (await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false));
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    // pc_events.timestamp is datetimeoffset, so the offset it was stamped with comes back as is
                    timestamps[reader.GetInt32(0)] = reader.IsDBNull(1) ? null : reader.GetDateTimeOffset(1);
                }
            }, (Connections, _events, lookups, timestamps), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no events table, so nothing has been appended and every position is caught up.
        }

        var ages = new PendingEventAge[positions.Count];
        for (var i = 0; i < positions.Count; i++)
        {
            ages[i] = new PendingEventAge(positions[i].TenantId, positions[i].Sequence,
                timestamps[lookupIndexes[i]]);
        }

        return ages;
    }

    /// <summary>
    ///     The statement behind <see cref="FetchFirstEventTimestampsAfterAsync" />: one row per lookup, its
    ///     index and the timestamp of the first live event after its position (null when there is none).
    /// </summary>
    /// <remarks>
    ///     The <c>WITH</c> clause types the tenant as <c>varchar(250)</c>, the column's own type, so the
    ///     comparison carries no <c>CONVERT_IMPLICIT</c> (#363).
    ///     <para>
    ///         Under per-tenant partitioning a null tenant and a named one take different applies: an
    ///         <c>OR</c> between them in one predicate would cost the named tenant its partition elimination.
    ///         The null tenant does not seek <c>pc_events</c> as a whole either. <c>TOP (1) ORDER BY seq_id</c>
    ///         across partitions has no ordered seek to use, and SQL Server answers it with a clustered index
    ///         scan and a sort. So it takes each registered tenant's first event past the position, one
    ///         partition-eliminated seek each, and keeps the lowest sequence of those (the older timestamp
    ///         on a tie, since tenants' sequences overlap).
    ///     </para>
    /// </remarks>
    internal static string FirstEventTimestampsAfterSql(EventGraph events)
    {
        var positions = $"""
            OPENJSON(@positions) WITH (i int '$.i', s bigint '$.s', t {events.KeyText()} '$.t') p
            """;

        if (events.UseTenantPartitionedEvents)
        {
            return $"""
                SELECT p.i, COALESCE(any_tenant.timestamp, own_tenant.timestamp)
                FROM {positions}
                LEFT JOIN {events.TenantPartitionsTableName} r WITH (NOLOCK) ON r.tenant_id = p.t
                OUTER APPLY (SELECT TOP (1) f.timestamp
                             FROM {events.TenantPartitionsTableName} every_tenant WITH (NOLOCK)
                             CROSS APPLY (SELECT TOP (1) e.seq_id, e.timestamp FROM {events.EventsTableName} e
                                          WHERE e.{events.TenantPartitionManager.Column} = every_tenant.ordinal
                                            AND e.seq_id > p.s AND e.is_archived = 0
                                          ORDER BY e.seq_id) f
                             WHERE p.t IS NULL
                             ORDER BY f.seq_id, f.timestamp) any_tenant
                OUTER APPLY (SELECT TOP (1) e.timestamp FROM {events.EventsTableName} e
                             WHERE e.{events.TenantPartitionManager.Column} = r.ordinal AND e.tenant_id = p.t
                               AND e.seq_id > p.s AND e.is_archived = 0
                             ORDER BY e.seq_id) own_tenant;
                """;
        }

        var tenantPredicate = events.TenancyStyle == TenancyStyle.Conjoined
            ? " AND (p.t IS NULL OR e.tenant_id = p.t)"
            : "";

        return $"""
            SELECT p.i, first_event.timestamp
            FROM {positions}
            OUTER APPLY (SELECT TOP (1) e.timestamp FROM {events.EventsTableName} e
                         WHERE e.seq_id > p.s AND e.is_archived = 0{tenantPredicate}
                         ORDER BY e.seq_id) first_event;
            """;
    }

    /// <summary>
    ///     The lookups as one JSON array of <c>{"i":index,"s":sequence,"t":tenant}</c> for <c>OPENJSON</c>,
    ///     written by hand like the other id lists so this stays trim/AOT-clean.
    /// </summary>
    private static string WritePositionsAsJsonArray(Dictionary<(string? TenantId, long Sequence), int> lookups)
    {
        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
        using (var writer = new System.Text.Json.Utf8JsonWriter(buffer))
        {
            writer.WriteStartArray();
            foreach (var ((tenantId, sequence), index) in lookups)
            {
                writer.WriteStartObject();
                writer.WriteNumber("i", index);
                writer.WriteNumber("s", sequence);
                if (tenantId == null)
                {
                    writer.WriteNull("t");
                }
                else
                {
                    writer.WriteString("t", tenantId);
                }

                writer.WriteEndObject();
            }

            writer.WriteEndArray();
        }

        return System.Text.Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>
    ///     #163 Phase 2 — <see cref="ICrossTenantRebuildSource" />: the tenants to rebuild when
    ///     rebuilding <paramref name="projectionName" /> across all tenants. Source of truth is the
    ///     registered partitions in <c>pc_tenant_partitions</c> (every tenant that has appended events
    ///     has a partition). Returns empty when per-tenant partitioning is off. Mirrors Marten's
    ///     <c>MartenDatabase.FindRebuildTenantsAsync</c>.
    /// </summary>
    public Task<IReadOnlyList<string>> FindRebuildTenantsAsync(string projectionName,
        CancellationToken token)
        => PartitionedTenantIdsAsync(token);

    /// <summary>
    ///     Every tenant partitioned into this database, from the <c>pc_tenant_partitions</c> registry.
    ///     Empty when the store does not sequence events per tenant, because then there are no
    ///     partitioned tenants — not because the answer is unknown.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Two callers with the same question, which is why this is its own method rather than
    ///         something <see cref="FindRebuildTenantsAsync" /> owns: the rebuild path asks "which
    ///         tenants do I replay", and <see cref="DescribeAsync" /> asks "which tenants do I tell a
    ///         monitoring tool about". <c>FindRebuildTenantsAsync</c> takes a projection name it has
    ///         never used, so making the descriptor call it would have meant passing a projection name
    ///         that means nothing.
    ///     </para>
    ///     <para>
    ///         Guarded on the table existing. This is reached from the descriptor, which a host can
    ///         build before any schema has been created — and #677's lesson was that a diagnostic read
    ///         should answer "nothing to report" rather than throw.
    ///     </para>
    /// </remarks>
    public async Task<IReadOnlyList<string>> PartitionedTenantIdsAsync(CancellationToken token = default)
    {
        if (!_events.UseTenantPartitionedEvents) return [];

        return await executeAsync(static async (state, ct) =>
        {
            var (connections, tenantPartitionsTable) = state;
            var tenants = new List<string>();

            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                IF OBJECT_ID('{tenantPartitionsTable}', 'U') IS NOT NULL
                SELECT tenant_id FROM {tenantPartitionsTable} ORDER BY tenant_id;
                """;

            await using var reader = (await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false));
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                tenants.Add(reader.GetString(0));
            }

            return (IReadOnlyList<string>)tenants;
        }, (Connections, _events.TenantPartitionsTableName), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     #703 — <see cref="Describe" /> plus the tenants partitioned into this database.
    /// </summary>
    /// <remarks>
    ///     Wolverine's <c>EventStoreAgents.SupportedAgentsAsync</c> fans a shard out per tenant only
    ///     when <c>DistributesAgentsPerTenant &amp;&amp; database.TenantIds.Count > 0</c>, and it reads
    ///     those ids off this descriptor rather than from the distributor. So on a Wolverine-managed
    ///     host an empty <c>TenantIds</c> is indistinguishable from a store that does not partition at
    ///     all: only the store-global agent starts, and no tenant's async projections ever advance.
    ///     polecat#700 wired the fan-out into Polecat's OWN coordinator, which such a host does not
    ///     run — hence a second consumer needing the same answer.
    ///     <para>
    ///         Asynchronous, and re-read on every call, because a tenant's partition exists only once
    ///         that tenant has appended. A descriptor snapshotted at startup would omit every tenant
    ///         onboarded afterwards, which is the normal case rather than an edge one.
    ///     </para>
    /// </remarks>
    public async ValueTask<DatabaseDescriptor> DescribeAsync(CancellationToken token = default)
    {
        var descriptor = Describe();

        foreach (var tenantId in await PartitionedTenantIdsAsync(token).ConfigureAwait(false))
        {
            if (!descriptor.TenantIds.Contains(tenantId))
            {
                descriptor.TenantIds.Add(tenantId);
            }
        }

        return descriptor;
    }

    public async Task StoreDeadLetterEventAsync(object storage, DeadLetterEvent deadLetterEvent,
        CancellationToken token)
    {
        // DeadLetterEvent is a Polecat document (pc_doc_deadletterevent). Store it
        // through a session; Polecat assigns the Guid id when the framework leaves it
        // default. Mirrors Marten's document-backed dead-letter storage. #871: bound to this
        // database, as every session below is. With no database, a session routes through the
        // tenancy, which refuses the default tenant under database-per-tenant, and which would
        // not reach this database if it didn't.
        await using var session = RequireStore().LightweightSession(SessionOptions.ForDatabase(this));
        session.Store(deadLetterEvent);
        await session.SaveChangesAsync(token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Count stored dead-letter events for a single shard (jasperfx#356) via a LINQ
    ///     query over the <see cref="DeadLetterEvent" /> document. The event records
    ///     <see cref="ShardName.Name" /> as <c>ProjectionName</c> and
    ///     <see cref="ShardName.ShardKey" /> as <c>ShardName</c>.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    public async Task<long> CountDeadLetterEventsAsync(ShardName shard, CancellationToken token = default)
    {
        try
        {
            var projectionName = shard.Name;
            var shardKey = shard.ShardKey;

            await using var session = RequireStore().QuerySession(SessionOptions.ForDatabase(this));
            return await session.Query<DeadLetterEvent>()
                .Where(x => x.ProjectionName == projectionName && x.ShardName == shardKey)
                .LongCountAsync(token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no dead-letter table, so no dead letters. Reached under AutoCreate.None, where the
            // document table is never created on first use (DocumentTableEnsurer is gated on it).
            return 0;
        }
    }

    /// <summary>
    ///     Count stored dead-letter events grouped by shard across all projections
    ///     (jasperfx#356). Dead letters are typically few, so the rows are materialized
    ///     and grouped in memory rather than relying on a SQL GROUP BY translation.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    public async Task<IReadOnlyList<DeadLetterShardCount>> FetchDeadLetterCountsAsync(
        CancellationToken token = default)
    {
        try
        {
            await using var session = RequireStore().QuerySession(SessionOptions.ForDatabase(this));
            var all = await session.Query<DeadLetterEvent>().ToListAsync(token).ConfigureAwait(false);

            return all
                .GroupBy(x => (x.ProjectionName, x.ShardName))
                .Select(g => new DeadLetterShardCount(g.Key.ProjectionName, g.Key.ShardName, g.LongCount()))
                .ToList();
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no dead-letter table, so no dead letters.
            return [];
        }
    }

    /// <summary>
    ///     Per-tenant dead-letter counts (CritterWatch#381 / jasperfx#450). The dead-letter table is
    ///     store-global, but each row records the failing event's <see cref="DeadLetterEvent.TenantId" />,
    ///     so counts that would otherwise collide on <c>{ProjectionName}:{ShardName}</c> are separated
    ///     per tenant. A null <paramref name="tenantId" /> falls back to the store-global shape.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    public async Task<IReadOnlyList<DeadLetterShardCount>> FetchDeadLetterCountsAsync(
        string? tenantId, CancellationToken token = default)
    {
        try
        {
            if (tenantId == null)
            {
                return await FetchDeadLetterCountsAsync(token).ConfigureAwait(false);
            }

            await using var session = RequireStore().QuerySession(SessionOptions.ForDatabase(this));
            var all = await session.Query<DeadLetterEvent>().ToListAsync(token).ConfigureAwait(false);

            return all
                .Where(x => x.TenantId == tenantId)
                .GroupBy(x => (x.ProjectionName, x.ShardName))
                .Select(g => new DeadLetterShardCount(g.Key.ProjectionName, g.Key.ShardName, g.LongCount(), tenantId))
                .ToList();
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no dead-letter table, so no dead letters.
            return [];
        }
    }

    /// <summary>
    ///     CritterWatch#369: fetch the stored dead-letter event rows for a single shard — the drill-in
    ///     companion to <see cref="CountDeadLetterEventsAsync" />. Most recent failures first (by event
    ///     sequence), paged. A null <paramref name="tenantId" /> spans every tenant; otherwise scopes to
    ///     one partition. Dead letters are few, so rows are materialized then ordered/paged in memory
    ///     (consistent with <see cref="FetchDeadLetterCountsAsync(CancellationToken)" />).
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Polecat's own use of its LINQ async wrappers, which carry [RequiresDynamicCode] since #733. This member cannot propagate the annotation -- it implements a JasperFx interface that does not carry one, and annotating an implementation alone is IL2046. A CONSUMER is still warned, at the public entry point they call. ⚠️ This is NOT the suppression #733 removed: that one asserted the path was SAFE. This one records that the path is unsafe and that the diagnostic has nowhere to go from here. Upstream: annotate the JasperFx interface.")]
    public async Task<IReadOnlyList<DeadLetterEvent>> QueryDeadLetterEventsAsync(ShardName shard,
        string? tenantId, int offset, int limit, CancellationToken token = default)
    {
        try
        {
            var projectionName = shard.Name;
            var shardKey = shard.ShardKey;

            await using var session = RequireStore().QuerySession(SessionOptions.ForDatabase(this));
            var all = await session.Query<DeadLetterEvent>().ToListAsync(token).ConfigureAwait(false);

            return all
                .Where(x => x.ProjectionName == projectionName && x.ShardName == shardKey
                    && (tenantId == null || x.TenantId == tenantId))
                .OrderByDescending(x => x.EventSequence)
                .Skip(offset)
                .Take(limit)
                .ToList();
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no dead-letter table, so nothing to drill into. Guarded in its own right rather than
            // left to the Count/FetchCounts siblings — marten#5512 found this exact asymmetry, where one
            // unguarded drill-in aborted a whole per-store fan-out that was otherwise answering.
            return [];
        }
    }

    // ── #813 / jasperfx#809: persisted projection start floors ──────────────────────────────────────
    //
    // Over pc_event_projection_floors (EventProjectionFloorsTable), which no teardown or data-cleaning
    // path touches. Keyed by ShardName.Name without its version, plus the tenant (null stored as '').

    /// <inheritdoc />
    public async Task<long?> FetchProjectionFloorAsync(string projectionName, string? tenantId,
        CancellationToken token = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(projectionName);

        // Opted out (the Polecat 5 default): there is no table and so no floor. Answered without a
        // round trip, because the daemon asks on every shard start.
        if (!_events.EnableProjectionFloors) return null;

        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, table, name, tenant, unicode) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT floor_seq_id FROM {table} WHERE name = @name AND tenant_id = @tenant;";
                cmd.Parameters.AddKey("@name", name, unicode);
                cmd.Parameters.AddKey("@tenant", tenant, unicode);

                var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return result is long floor ? floor : (long?)null;
            }, (Connections, _events.ProjectionFloorsTableName, projectionName, FloorTenant(tenantId), _events.UnicodeKeys), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // The daemon reads the stored floor on EVERY shard start, so a database that has not been
            // migrated to carry the floors table yet (AutoCreate.None, #267) must read as "no floor" —
            // which is the truth — rather than fail every projection. The writes below still throw:
            // silently dropping an operator's floor is worse than refusing it (#677's line).
            return null;
        }
    }

    /// <inheritdoc />
    /// <remarks>
    ///     Insert-if-absent by letting the primary key arbitrate: a racing second insert blocks on the
    ///     first's key lock, then fails with a duplicate-key error the batch swallows, and both read back
    ///     the one stored row. No MERGE … HOLDLOCK, whose key-range locks deadlock under exactly this
    ///     contention (concurrent first starts of one projection across nodes).
    /// </remarks>
    public async Task<long> TrySetProjectionFloorAsync(string projectionName, string? tenantId, long floor,
        CancellationToken token = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(projectionName);
        AssertProjectionFloorsEnabled(nameof(TrySetProjectionFloorAsync));

        return await executeAsync(static async (state, ct) =>
        {
            var (connections, table, name, tenant, value, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                BEGIN TRY
                    INSERT INTO {table} (name, tenant_id, floor_seq_id) VALUES (@name, @tenant, @floor);
                END TRY
                BEGIN CATCH
                    IF ERROR_NUMBER() NOT IN (2601, 2627) THROW;
                END CATCH;
                SELECT floor_seq_id FROM {table} WHERE name = @name AND tenant_id = @tenant;
                """;
            cmd.Parameters.AddKey("@name", name, unicode);
            cmd.Parameters.AddKey("@tenant", tenant, unicode);
            cmd.Parameters.Add("@floor", System.Data.SqlDbType.BigInt).Value = value;

            var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return Convert.ToInt64(result);
        }, (Connections, _events.ProjectionFloorsTableName, projectionName, FloorTenant(tenantId), floor, _events.UnicodeKeys), token).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task SetProjectionFloorAsync(string projectionName, string? tenantId, long? floor,
        CancellationToken token = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(projectionName);
        AssertProjectionFloorsEnabled(nameof(SetProjectionFloorAsync));

        await executeAsync(static async (state, ct) =>
        {
            var (connections, table, name, tenant, value, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = value is null
                ? $"DELETE FROM {table} WHERE name = @name AND tenant_id = @tenant;"
                : $"""
                   UPDATE {table} SET floor_seq_id = @floor, last_updated = SYSDATETIMEOFFSET()
                   WHERE name = @name AND tenant_id = @tenant;
                   IF @@ROWCOUNT = 0
                   BEGIN
                       BEGIN TRY
                           INSERT INTO {table} (name, tenant_id, floor_seq_id) VALUES (@name, @tenant, @floor);
                       END TRY
                       BEGIN CATCH
                           IF ERROR_NUMBER() NOT IN (2601, 2627) THROW;
                           UPDATE {table} SET floor_seq_id = @floor, last_updated = SYSDATETIMEOFFSET()
                           WHERE name = @name AND tenant_id = @tenant;
                       END CATCH
                   END;
                   """;
            cmd.Parameters.AddKey("@name", name, unicode);
            cmd.Parameters.AddKey("@tenant", tenant, unicode);
            if (value is not null)
            {
                cmd.Parameters.Add("@floor", System.Data.SqlDbType.BigInt).Value = value.Value;
            }

            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }, (Connections, _events.ProjectionFloorsTableName, projectionName, FloorTenant(tenantId), floor, _events.UnicodeKeys), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     The floor writes need pc_event_projection_floors, which only exists once a store opts in.
    ///     NotSupportedException rather than a SqlException over a missing table: it is the exception the
    ///     daemon already reads as "this store has no floor seam", and the message names the switch.
    /// </summary>
    private void AssertProjectionFloorsEnabled(string member)
    {
        if (_events.EnableProjectionFloors) return;

        throw new NotSupportedException(
            $"{member} needs persisted projection start floors, which are opt-in in Polecat 5. Set "
            + "StoreOptions.Events.EnableProjectionFloors = true (this adds the pc_event_projection_floors "
            + "table) to use AsyncOptions.SubscribeFromFirstRun() or to set a projection's floor.");
    }

    private static string FloorTenant(string? tenantId)
        => string.IsNullOrEmpty(tenantId) ? Polecat.Events.Schema.EventProjectionFloorsTable.StoreGlobalTenant : tenantId;

    // ── jasperfx#1215 / #1222: event-range marks ────────────────────────────────────────────────────
    //
    // Over pc_event_range_marks (EventRangeMarksTable), which, like the projection floors, no teardown or
    // data-cleaning path touches. Keyed by the mark's key plus the tenant (null stored as '').

    /// <inheritdoc />
    public async Task<long?> FetchEventRangeMarkAsync(string key, string? tenantId, CancellationToken token = default)
    {
        Polecat.Events.Schema.EventRangeMarksTable.AssertKey(key);
        await EnsureEventRangeMarksAsync(nameof(FetchEventRangeMarkAsync), token).ConfigureAwait(false);

        return await executeAsync(static async (state, ct) =>
        {
            var (connections, table, key, tenant, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"SELECT mark_seq_id FROM {table} WHERE mark_key = @key AND tenant_id = @tenant;";
            cmd.Parameters.AddKey("@key", key, unicode);
            cmd.Parameters.AddKey("@tenant", tenant, unicode);

            var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return result is long mark ? mark : (long?)null;
        }, (Connections, _events.EventRangeMarksTableName, key,
            Polecat.Events.Schema.EventRangeMarksTable.StoredTenant(tenantId), _events.UnicodeKeys), token).ConfigureAwait(false);
    }

    /// <inheritdoc />
    /// <remarks>
    ///     Insert-if-absent by letting the primary key arbitrate, as <see cref="TrySetProjectionFloorAsync" /> does:
    ///     a racing second insert blocks on the first's key lock, fails with a duplicate-key error the batch
    ///     swallows, and both read back the one stored row.
    /// </remarks>
    public async Task<long> TrySetEventRangeMarkAsync(string key, string? tenantId, long mark,
        CancellationToken token = default)
    {
        Polecat.Events.Schema.EventRangeMarksTable.AssertKey(key);
        await EnsureEventRangeMarksAsync(nameof(TrySetEventRangeMarkAsync), token).ConfigureAwait(false);

        return await executeAsync(static async (state, ct) =>
        {
            var (connections, table, key, tenant, value, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                BEGIN TRY
                    INSERT INTO {table} (mark_key, tenant_id, mark_seq_id) VALUES (@key, @tenant, @mark);
                END TRY
                BEGIN CATCH
                    IF ERROR_NUMBER() NOT IN (2601, 2627) THROW;
                END CATCH;
                SELECT mark_seq_id FROM {table} WHERE mark_key = @key AND tenant_id = @tenant;
                """;
            cmd.Parameters.AddKey("@key", key, unicode);
            cmd.Parameters.AddKey("@tenant", tenant, unicode);
            cmd.Parameters.Add("@mark", System.Data.SqlDbType.BigInt).Value = value;

            var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return Convert.ToInt64(result);
        }, (Connections, _events.EventRangeMarksTableName, key,
            Polecat.Events.Schema.EventRangeMarksTable.StoredTenant(tenantId), mark, _events.UnicodeKeys), token).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task SetEventRangeMarkAsync(string key, string? tenantId, long? mark, CancellationToken token = default)
    {
        Polecat.Events.Schema.EventRangeMarksTable.AssertKey(key);
        await EnsureEventRangeMarksAsync(nameof(SetEventRangeMarkAsync), token).ConfigureAwait(false);

        await executeAsync(static async (state, ct) =>
        {
            var (connections, table, key, tenant, value, unicode) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            if (value is null)
            {
                cmd.CommandText = $"DELETE FROM {table} WHERE mark_key = @key AND tenant_id = @tenant;";
                cmd.Parameters.AddKey("@key", key, unicode);
                cmd.Parameters.AddKey("@tenant", tenant, unicode);
            }
            else
            {
                ConfigureSetEventRangeMark(cmd, table, key, tenant, value.Value, unicode);
            }

            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }, (Connections, _events.EventRangeMarksTableName, key,
            Polecat.Events.Schema.EventRangeMarksTable.StoredTenant(tenantId), mark, _events.UnicodeKeys), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Set a mark on a command of the caller's, so a stored-event rewrite can write its cursor inside the
    ///     transaction of the page it covers.
    /// </summary>
    internal void ConfigureSetEventRangeMark(SqlCommand cmd, string key, string? tenantId, long mark)
    {
        Polecat.Events.Schema.EventRangeMarksTable.AssertKey(key);
        ConfigureSetEventRangeMark(cmd, _events.EventRangeMarksTableName, key,
            Polecat.Events.Schema.EventRangeMarksTable.StoredTenant(tenantId), mark, _events.UnicodeKeys);
    }

    private static void ConfigureSetEventRangeMark(SqlCommand cmd, string table, string key, string tenant, long mark,
        bool unicode)
    {
        cmd.CommandText = Polecat.Events.Schema.EventRangeMarksTable.SetSql(table);
        cmd.Parameters.AddKey("@key", key, unicode);
        cmd.Parameters.AddKey("@tenant", tenant, unicode);
        cmd.Parameters.Add("@mark", System.Data.SqlDbType.BigInt).Value = mark;
    }

    /// <summary>
    ///     The marks need pc_event_range_marks, which <c>RestoreV5Defaults()</c> leaves out. NotSupportedException,
    ///     the exception a store without the seam throws, naming the switch.
    /// </summary>
    internal async Task EnsureEventRangeMarksAsync(string member, CancellationToken token)
    {
        if (!_events.EnableEventRangeMarks)
        {
            throw new NotSupportedException(
                $"{member} needs the event-range marks, which are turned off for this store. Set "
                + "StoreOptions.Events.EnableEventRangeMarks = true (this adds the pc_event_range_marks table) to "
                + "run a stored-event rewrite or a projection backfill as a job.");
        }

        await EnsureStorageExistsAsync(typeof(Polecat.Events.Schema.EventStoreFeatureSchema), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Apply every configured change to this database, under the same migration lock a startup
    ///     migration, the daemon and a session's first use take (#868).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     #883: Weasel's overload with no lock argument runs under a do-nothing lock and is not virtual, so
    ///     everything that reached it ran straight past whoever else was migrating the schema. Hiding it
    ///     covers a call on this type, and the explicit interface member below covers one through
    ///     <see cref="IDatabase" />, which is what <c>ApplyAllConfiguredChangesWithRetriesAsync</c>,
    ///     <c>db-apply</c> and <c>resources setup</c> come through. A caller who wants some other lock still
    ///     has the overload that takes one.
    ///     </para>
    ///     <para>
    ///     So this can now lose. It waits up to <see cref="StoreOptions.StartupMigrationLockTimeout" />, and
    ///     then <see cref="DatabaseBase{TConnection}.ResourceMigrationFailureMode" /> rules on it.
    ///     </para>
    ///     <para>
    ///     ⚠️ Do not call this with a session's transaction open against this schema. Every internal path
    ///     avoids waiting on this lock in that state, because the wait is a cycle SQL Server cannot see (see
    ///     <see cref="SchemaMigrationLock.HoldForFirstUseAsync" />). This one cannot tell, and it was never
    ///     safe there: without the lock it ran the same DDL into the same schema locks.
    ///     </para>
    /// </remarks>
    public new Task<SchemaPatchDifference> ApplyAllConfiguredChangesToDatabaseAsync(
        AutoCreate? @override = null,
        ReconnectionOptions? reconnectionOptions = null,
        CancellationToken ct = default) =>
        ApplyAllConfiguredChangesToDatabaseAsync(_options.BuildMigrationLock(), @override, reconnectionOptions, ct);

    Task<SchemaPatchDifference> IDatabase.ApplyAllConfiguredChangesToDatabaseAsync(
        AutoCreate? @override,
        ReconnectionOptions? reconnectionOptions,
        CancellationToken ct) =>
        ApplyAllConfiguredChangesToDatabaseAsync(@override, reconnectionOptions, ct);

    /// <summary>
    ///     Apply every configured change to this database under <paramref name="globalLock" />, and once that has
    ///     looked at the whole schema, let the event store's first-use ensures trust it (#1095).
    /// </summary>
    /// <remarks>
    ///     Weasel marks its own feature checks after an apply, but Polecat's ensures don't read them: a session's
    ///     first append or event read goes through <c>DocumentTableEnsurer.EnsureEventStoreSchemaAsync</c>, and the
    ///     daemon through <see cref="EnsureStorageExistsAsync" />. Without this, the first save after a host started
    ///     with <c>ApplyAllDatabaseChangesOnStartup()</c> took the migration lock and read the catalog again, racing
    ///     whatever DDL other processes were running against the same database. Marten's first use trusts a
    ///     completed apply. Hides Weasel's overload, which is not virtual; every other overload here comes through
    ///     this one.
    /// </remarks>
    public new async Task<SchemaPatchDifference> ApplyAllConfiguredChangesToDatabaseAsync(
        IGlobalLock<SqlConnection> globalLock,
        AutoCreate? @override = null,
        ReconnectionOptions? reconnectionOptions = null,
        CancellationToken ct = default)
    {
        // #1136: a caller's own lock replaces the schema's, but it cannot know about the partition objects this
        // store shares with every other store in the database, so those are still serialized on
        if (globalLock is not SchemaMigrationLock)
        {
            globalLock = SchemaMigrationLock.AroundCallerLock(globalLock, _options);
        }

        var difference = await base.ApplyAllConfiguredChangesToDatabaseAsync(globalLock, @override, reconnectionOptions, ct)
            .ConfigureAwait(false);

        // Under ContinueOnFailures, a loser of the lock returns as if nothing needed doing, and it has not looked
        var lookedAtTheSchema = globalLock is SchemaMigrationLock { Attained: true }
                                || ResourceMigrationFailureMode != ResourceMigrationFailureMode.ContinueOnFailures;

        // #1215 (fisher#759): Weasel rethrows a failed statement only for a DefaultMigrationLogger. Any other logger
        // gets OnFailure, and if that returns, the apply carries on and returns as if it had worked. An explicit apply
        // keeps that contract, but its result is then no evidence that the schema exists, so when it changed anything
        // under such a logger, the first-use ensures check for themselves, where a failure always throws (#1214).
        // With StoreOptions.MigrationLogger every tenant database's apply runs under the application's logger.
        var trustTheApply = MigrationLogger is DefaultMigrationLogger || difference == SchemaPatchDifference.None;

        if (lookedAtTheSchema && trustTheApply)
        {
            _storageEnsured = true;
            _options.Store?.MarkEventStoreSchemaApplied(_connectionString);
        }

        return difference;
    }

    private volatile bool _storageEnsured;

    public new async Task EnsureStorageExistsAsync(Type storageType, CancellationToken token)
    {
        // #267: honor AutoCreate.None. When the user opts out of runtime schema management
        // (e.g. the schema is owned by EF migrations on a least-privilege Azure SQL connection
        // with no ALTER), no DDL may run on a storage-ensure. ApplyAllConfiguredChangesToDatabaseAsync
        // would otherwise force-apply the WHOLE schema — and Weasel's DatabaseBase promotes
        // None -> CreateOrUpdate, so any drift between the live schema and Polecat's model emits
        // ALTER/sp_rename and fails. This is the daemon's first storage access (see
        // DocumentStore.BuildProjectionDaemonAsync); on-the-fly session/query creation is already
        // gated in DocumentTableEnsurer (#219).
        if (AutoCreate == AutoCreate.None)
        {
            return;
        }

        // #868: this runs on every high water health probe and every projection rebuild as well as at
        // daemon startup, so without this each of those would queue for the migration lock, and hold it
        // through a full catalog comparison, to learn what this process already knows.
        if (_storageEnsured)
        {
            return;
        }

        // #868: the same lock a startup migration and a session's first use take. This used to pass no
        // lock at all, so the daemon and a session's first write met on a fresh schema and the loser
        // failed with "There is already an object named 'fk_pc_events_stream_id' in the database".
        // Nothing here can run inside a session's transaction: every caller is the daemon, a high water
        // operation or a health check, and the apply opens its own connection.
        var migrationLock = _options.BuildMigrationLock();
        await ApplyAllConfiguredChangesToDatabaseAsync(migrationLock, ct: token)
            .TranslatingCancellation("Ensuring the event store schema", token).ConfigureAwait(false);

        // Not unconditionally: under ContinueOnFailures a loser returns as if nothing needed doing, and it
        // has not looked.
        _storageEnsured = migrationLock.Attained;
    }

    public override void ResetSchemaExistenceChecks()
    {
        _storageEnsured = false;
        base.ResetSchemaExistenceChecks();
    }

    /// <summary>
    ///     Wait until every registered async projection shard and subscription has caught up to the
    ///     event sequence as of the moment this is called. Intended for test automation.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #602: the expected shard set comes from the configuration, never from whatever rows
    ///         happen to be in <c>pc_event_progression</c> at the moment of the poll. A shard only gets
    ///         a progression row once it commits its first batch, so a store with more than one async
    ///         projection spends a window — milliseconds on an idle box, far longer under load —
    ///         where one shard has reported at the high-water mark and the other has written nothing
    ///         at all. Gating on "some row exists and every row present is caught up" is satisfied by
    ///         that window, so the wait returned while a projection had not run, and the caller's very
    ///         next read saw a document that was never written. That is the shape of the flake in
    ///         <c>rebuilding_one_projection_leaves_another_alone</c>, whose store registers two async
    ///         snapshots over the same events.
    ///     </para>
    ///     <para>
    ///         A configured shard is matched to its row by <b>store-global identity</b> — the row's
    ///         key with any tenant suffix stripped. Under per-tenant partitioning one configured
    ///         shard writes a row per tenant (<c>Name:All:tenant</c>), so comparing the raw keys
    ///         would never match; and a bare <c>count >= expected</c> comparison (Marten's shape)
    ///         would let two rows for one tenanted shard stand in for a second shard that never ran,
    ///         which is the same defect this fixes.
    ///     </para>
    ///     <para>
    ///         #857: a row left by another version of a projection this store configures does not count.
    ///         See <see cref="IsRetiredVersion" />.
    ///     </para>
    /// </remarks>
    public async Task WaitForNonStaleProjectionDataAsync(TimeSpan timeout)
    {
        // Async projections AND subscriptions — AllShards() is exactly both, and both have to be
        // caught up before a caller may act on what the daemon has done. A subscription writes no
        // queryable document, but callers wait on this to know a subscription has seen a range
        // (subscription_under_coordinator_tests registers a subscription and nothing else), so
        // dropping them would make the wait return before that subscription ran at all.
        var expected = _options.Projections.AllShards()
            .Select(x => x.Name.ForTenant(null).Identity)
            .Distinct()
            .ToList();

        // Nothing runs asynchronously, so there is nothing that could be stale.
        if (expected.Count == 0) return;

        if (_events.UseTenantPartitionedEvents)
        {
            await WaitForEachTenantsProjectionDataAsync(expected, timeout).ConfigureAwait(false);
            return;
        }

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        var highWater = 0L;
        IReadOnlyList<ShardState> projectionProgress = [];

        while (stopwatch.Elapsed < timeout)
        {
            highWater = await FetchHighestEventSequenceNumber(CancellationToken.None).ConfigureAwait(false);
            if (highWater == 0) return;

            var progress = await AllProjectionProgress(CancellationToken.None).ConfigureAwait(false);

            // Filter out the HighWaterMark entry — only check actual projection shards
            projectionProgress = progress
                .Where(p => p.ShardName != ShardState.HighWaterMark)
                .Where(p => !IsRetiredVersion(p, expected))
                .ToList();

            if (AllShardsAreCaughtUp(expected, projectionProgress, highWater)
                && inProcessAgentsHaveCaughtUp(projectionProgress))
            {
                return;
            }

            await Task.Delay(100).ConfigureAwait(false);
        }

        throw new TimeoutException(
            $"Timed out after {timeout} waiting for projection data to become non-stale. "
            + $"High water mark is {highWater}. "
            + $"Shards not caught up: {DescribeLaggingShards(expected, projectionProgress, highWater)}.");
    }

    /// <summary>
    ///     #916: the same wait under <see cref="Events.EventGraph.UseTenantPartitionedEvents" />, where it
    ///     is one wait per tenant.
    /// </summary>
    /// <remarks>
    ///     Each tenant's <c>seq_id</c> counts from 1 by itself, so comparing a row with the highest sequence
    ///     in the store holds a short tenant to a tall tenant's number, and that wait could only time out.
    ///     So does the row <c>HighWaterMark:tenant</c>, which isn't a shard and never gets past its
    ///     own tenant. Going tenant by tenant is also what stops one tenant's row answering for another's,
    ///     as a row for any tenant would for <see cref="Matches" />. Only a tenant with events is asked
    ///     about: a shard writes nothing for a tenant that gave it nothing to do.
    /// </remarks>
    private async Task WaitForEachTenantsProjectionDataAsync(IReadOnlyList<string> expected, TimeSpan timeout)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        IReadOnlyList<string> lagging = [];

        while (stopwatch.Elapsed < timeout)
        {
            var heights = await FetchEventHeightsByTenantAsync(CancellationToken.None).ConfigureAwait(false);
            var progress = await AllProjectionProgress(CancellationToken.None).ConfigureAwait(false);

            var shards = progress
                .Select(state => (state, name: ShardName.TryParse(state.ShardName, out var parsed) ? parsed : null))
                .Where(x => x.name is { IsHighWaterMark: false })
                .ToLookup(x => x.name!.TenantId, x => x.state, StringComparer.Ordinal);

            lagging = heights
                .Select(height => (height, rows: shards[height.Key].Where(p => !IsRetiredVersion(p, expected)).ToList()))
                .Where(x => !AllShardsAreCaughtUp(expected, x.rows, x.height.Value))
                .Select(x => $"{x.height.Key} at {x.height.Value}: {DescribeLaggingShards(expected, x.rows, x.height.Value)}")
                .ToList();

            if (lagging.Count == 0 && inProcessAgentsHaveCaughtUp(progress)) return;

            await Task.Delay(100).ConfigureAwait(false);
        }

        throw new TimeoutException(
            $"Timed out after {timeout} waiting for projection data to become non-stale. "
            + $"Tenants not caught up: {string.Join("; ", lagging)}.");
    }

    private async Task<IReadOnlyDictionary<string, long>> FetchEventHeightsByTenantAsync(CancellationToken token)
    {
        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (connections, events) = state;
                var heights = new Dictionary<string, long>(StringComparer.Ordinal);

                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"""
                    SELECT t.tenant_id, h.height
                    FROM {events.TenantPartitionsTableName} t
                    CROSS APPLY (SELECT MAX(e.seq_id) AS height FROM {events.EventsTableName} e
                                 WHERE e.{events.TenantPartitionManager.Column} = t.ordinal
                                   AND e.tenant_id = t.tenant_id) h
                    WHERE h.height IS NOT NULL;
                    """;

                await using var reader = (await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false));
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    heights[reader.GetString(0)] = reader.GetInt64(1);
                }

                return (IReadOnlyDictionary<string, long>)heights;
            }, (Connections, _events), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no events table, so nothing has been appended, as with FetchHighestEventSequenceNumber
            return new Dictionary<string, long>();
        }
    }

    private static bool AllShardsAreCaughtUp(
        IReadOnlyList<string> expected,
        IReadOnlyList<ShardState> projectionProgress,
        long highWater)
    {
        // Every row that IS present has to be caught up, including the row of a projection that has been
        // dropped from the configuration. A retired version's row never gets this far; see IsRetiredVersion.
        if (projectionProgress.Any(p => p.Sequence < highWater)) return false;

        // ...and every CONFIGURED shard has to have a row at all.
        return expected.All(identity => projectionProgress.Any(p => Matches(p, identity)));
    }

    /// <summary>
    ///     Does this progression row belong to the configured shard with <paramref name="identity" />?
    /// </summary>
    /// <remarks>
    ///     The comparison is on the <em>store-global identity string</em> — the row's own key with any
    ///     tenant suffix stripped — and deliberately not on the parsed shard's fields. A
    ///     <c>CompositeProjection</c> carries <c>Version = 0</c> on its <see cref="ShardName" /> while
    ///     persisting the unversioned identity <c>Name:All</c>, which parses back as version 1: a
    ///     field-by-field comparison therefore never matches a composite's own shard, and the wait
    ///     hangs for its full timeout on a store whose projection is caught up. Identity is what keys
    ///     the row, so identity is what to compare.
    /// </remarks>
    private static bool Matches(ShardState state, string identity)
        => ShardName.TryParse(state.ShardName, out var parsed)
           && parsed?.ForTenant(null).Identity == identity;

    /// <summary>
    ///     Is this the row of another version of a projection this store still configures?
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #857: nothing advances such a row, so a wait that counted it could only ever time out, and
    ///         it cannot be deleted because blue/green keeps it on purpose: it is where the prior version's
    ///         mark comes from (<c>GateSideEffectsBehindPriorVersion</c>). "Another version" rather than
    ///         "an older version", because rolling back from V3 to V2 leaves V3's row in exactly the same
    ///         position.
    ///     </para>
    ///     <para>
    ///         Deliberately narrower than "any row that is not configured", which is what Marten does
    ///         (marten#5161). Checking every row was never a decision about retired shards: the first
    ///         version of this wait had no list of shards but the rows. But a row for a projection that has
    ///         left the configuration entirely is residue somebody has to clear, and this timeout is the
    ///         only thing that tells them it is there, so that row stays reported.
    ///     </para>
    ///     <para>
    ///         The configured side comes from its identity string, not from the <see cref="ShardName" />
    ///         it started as, for the reason given on <see cref="Matches" />: a composite's own shard carries
    ///         version 0 and its row reads as version 1.
    ///     </para>
    /// </remarks>
    private static bool IsRetiredVersion(ShardState state, IReadOnlyList<string> expected)
    {
        if (!ShardName.TryParse(state.ShardName, out var row) || row == null) return false;
        if (expected.Any(identity => Matches(state, identity))) return false;

        return expected.Any(identity => ShardName.TryParse(identity, out var configured)
                                        && configured!.Version != row.Version
                                        && configured.Name.Equals(row.Name, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    ///     The diagnostic the old timeout message could not give: which shards are behind, and which
    ///     have never reported at all. A wait that times out is nearly always one shard, and naming it
    ///     is the difference between a one-line CI failure and a bisect.
    /// </summary>
    private static string DescribeLaggingShards(
        IReadOnlyList<string> expected,
        IReadOnlyList<ShardState> projectionProgress,
        long highWater)
    {
        var behind = projectionProgress
            .Where(p => p.Sequence < highWater)
            .Select(p => $"{p.ShardName}@{p.Sequence}");

        var missing = expected
            .Where(identity => !projectionProgress.Any(p => Matches(p, identity)))
            .Select(identity => $"{identity} (no progress recorded)");

        var all = behind.Concat(missing).ToArray();

        return all.Length == 0 ? "none" : string.Join(", ", all);
    }

    internal PolecatProjectionDaemon StartProjectionDaemon(DocumentStore store, ILoggerFactory loggerFactory)
    {
        var logger = loggerFactory.CreateLogger<PolecatHighWaterDetector>();
        var detector = new PolecatHighWaterDetector(_events, Connections,
            _options.DaemonSettings, logger, _options.ResiliencePipeline,
            new LateEventRecovery(store, this, logger));
        return new PolecatProjectionDaemon(store, this, loggerFactory, detector);
    }

    // ---- Weasel.Storage.IStorageDatabase (#273) ----
    // The dialect-neutral database seam of the shared closed-shape storage runtime
    // (weasel#329/#331). Sessions expose this through IStorageSession.Database once they
    // retarget onto the shared contract.

    /// <summary>
    ///     The closed-shape provider graph (#273 phase E1) — lazily builds the shared-runtime
    ///     storage flavors per document type over the registry's mappings.
    /// </summary>
    Weasel.Storage.IProviderGraph Weasel.Storage.IStorageDatabase.Providers => _options.Providers.ClosedShapeGraph;

    /// <summary>
    ///     Creates an unopened connection to this database (shared-runtime counterpart of
    ///     <see cref="DatabaseBase{T}.CreateConnection" />). Callers own the connection and are
    ///     responsible for resilience around its use.
    /// </summary>
    public System.Data.Common.DbConnection CreateStorageConnection() => CreateConnection();

    public Task RunSqlAsync(string sql, CancellationToken ct = default)
    {
        // Like the rest of PolecatDatabase's direct access, this owns its own connection and
        // wraps the work in Options.ResiliencePipeline directly.
        return executeAsync(static async (state, token) =>
        {
            var (connections, sqlText) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(token).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = sqlText;
            await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
        }, (Connections, sql), ct).AsTask();
    }

    /// <summary>
    ///     Resolves the Hi-Lo sequence for a document type through the store's single
    ///     <see cref="SequenceFactory" /> (which caches Hi-Lo state per sequence).
    /// </summary>
    public ISequence SequenceFor(Type documentType) => RequireStore().Sequences.SequenceFor(documentType);
}
