using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Polecat.Storage;

namespace Polecat.Events.Daemon;

/// <summary>
///     Health check that detects a stalled or dead high-water agent — the failure mode in
///     marten#4961 where the async daemon's high-water agent dies, the mark freezes, projections
///     catch up to the frozen value, and any lag-based check reports Healthy. This check instead
///     detects that the high-water agent has stopped and, optionally, restarts it.
///     <para>
///         This is the Polecat parity implementation of Marten's <c>AddMartenHighWaterHealthCheck</c>
///         (marten#4982 / polecat#339, revised by marten#5181 / polecat#434).
///     </para>
///     <para>
///         <b>The signal is the sequence gap: the mark sitting unchanged while later events pile up
///         past it.</b> That is the only honest persisted signal Polecat has, and the check no longer
///         pretends otherwise.
///     </para>
///     <para>
///         It used to treat the ExtendedProgression <c>heartbeat</c> column on the
///         <c>HighWaterMark</c> row as its <em>primary</em> signal, falling back to the gap heuristic
///         only when no heartbeat was present. Nothing ever wrote that column for that row:
///         <c>JasperFx.Events.Daemon.ExtendedProgressionWriter.OnNext</c> returns early for
///         <c>ShardState.HighWaterMark</c> states outright, and Polecat's own high-water persist
///         (<c>PolecatHighWaterDetector.MarkHighWaterAsync</c>) writes only <c>last_seq_id</c> and
///         <c>last_updated</c>. So the primary branch was unreachable in every real deployment and the
///         check silently degraded to the gap heuristic — while its own tests passed against a state no
///         daemon ever produces, because they seeded <c>heartbeat</c> with raw SQL. A check that
///         silently degrades is worse than an honest heuristic, which is the whole point of
///         marten#4961.
///     </para>
///     <para>
///         Marten's replacement reads the <c>last_updated</c> age of the per-tenant
///         <c>HighWaterMark:{tenant}</c> rows, which its vectorized poll re-stamps on every cycle
///         whether or not the mark advances. <b>Polecat has no equivalent</b>: it never overrides
///         <c>IHighWaterDetector.MarkHighWaterForTenantAsync</c>, so no per-tenant high-water row is
///         ever written here, and on the store-global row <c>last_updated</c> moves only when the mark
///         actually advances (<c>Detect</c> calls <c>MarkHighWaterAsync</c> only under
///         <c>stats.HasChanged</c>) — so its age says nothing about liveness on a quiet store.
///         Rather than add a second unreachable branch, the gap heuristic stands alone. For a
///         liveness signal that does not depend on the mark advancing, use the in-process surface the
///         daemon already exposes: <c>IProjectionDaemon.HighWaterLastPolledAt</c> and
///         <c>IsHighWaterStale</c> (jasperfx#539).
///     </para>
///     <para>
///         jasperfx#1532: the decision, the memory between probes and the auto-restart are JasperFx's shared
///         <see cref="HighWaterMarkHealthCheck" />, the same one Marten and Fisher register. Polecat reads its one
///         <c>HighWaterMark</c> progression row and hands it over to be judged by the sequence gap.
///     </para>
/// </summary>
public static class HighWaterHealthCheckExtensions
{
    private static readonly string[] Tags = ["Polecat", "AsyncDaemon", "HighWater"];

    /// <summary>
    ///     Adds a health check that reports <see cref="HealthCheckResult.Unhealthy" /> when the
    ///     store-global high-water mark has sat unchanged, with later events piling up past it, for at
    ///     least <paramref name="staleThreshold" /> (marten#4961 / polecat#341, revised by
    ///     polecat#434).
    /// </summary>
    /// <param name="builder"><see cref="IHealthChecksBuilder" /></param>
    /// <param name="staleThreshold">
    ///     How long the mark may sit unchanged while behind the latest event sequence before the store
    ///     is considered unhealthy. Defaults to 30 seconds.
    /// </param>
    /// <param name="minimumGap">
    ///     The gap (highest event sequence minus high-water mark) that is treated as "caught up" and
    ///     never trips the check, absorbing the normal safe-harbor lag. Defaults to 1.
    /// </param>
    /// <param name="autoRestart">
    ///     When <c>true</c>, an Unhealthy result also asks the local projection coordinator to
    ///     restart the high-water agent's poll loop for the affected database
    ///     (<see cref="IProjectionDaemon.RestartHighWaterAgentAsync" />). The restart never advances
    ///     the mark and is capped to once per <paramref name="staleThreshold" /> window per database
    ///     to avoid churn; the cycle is still reported <b>Unhealthy</b> so an alert fires. Defaults
    ///     to <c>false</c> (detection only). Intended for single-writer (Solo) or leader nodes —
    ///     the process running the health check must be the one hosting the daemon.
    /// </param>
    public static IHealthChecksBuilder AddPolecatHighWaterHealthCheck(
        this IHealthChecksBuilder builder,
        TimeSpan? staleThreshold = null,
        long minimumGap = 1,
        bool autoRestart = false
    )
    {
        var settings = new HighWaterHealthCheckSettings(
            staleThreshold ?? HighWaterMarkHealthSettings.DefaultStaleThreshold, minimumGap, autoRestart);

        // Still registered for the applications that resolve them, though the check below carries its own
        builder.Services.AddSingleton(settings);
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddSingleton<HighWaterStateTracker>();

        return builder.Add(HighWaterMarkHealthCheck.CreateRegistration<IDocumentStore>(
            HighWaterMarkHealthCheck.DefaultName,
            settings.ToShared(),
            ScopeFor,
            (_, store, token) => DatabasesOf(store, token),
            ObserveAsync,
            services => services.GetService<IProjectionCoordinator>(),
            Tags));
    }

    /// <summary>
    ///     #847 / marten#5705: the same check for an ancillary store registered with
    ///     <c>AddPolecatStore&lt;TStore&gt;()</c>. The parameterless overload checks the default
    ///     <see cref="IDocumentStore" />, which is not registered at all when an application uses only
    ///     separate stores, and with a default store present leaves this one unchecked. This overload probes
    ///     <typeparamref name="TStore" /> and, with <paramref name="autoRestart" />, restarts through that
    ///     store's own <see cref="Polecat.Events.Daemon.Coordination.IProjectionCoordinator{T}" />.
    ///     <para>
    ///         Call it once per store. Each store gets its own check, named
    ///         <c>HighWaterHealthCheck:&lt;store type&gt;</c>, with its own settings and its own memory between
    ///         probes, so registering it never changes the default store's check. PolecatDatabase's identifier is
    ///         the constant "Polecat" on every single-database store, so two stores sharing that memory would read
    ///         and reset each other's stuck-mark clock.
    ///     </para>
    /// </summary>
    /// <typeparam name="TStore">The store's marker interface, as passed to <c>AddPolecatStore&lt;TStore&gt;()</c>.</typeparam>
    /// <param name="builder"><see cref="IHealthChecksBuilder" /></param>
    /// <param name="staleThreshold">See the non-generic overload. Defaults to 30 seconds.</param>
    /// <param name="minimumGap">See the non-generic overload. Defaults to 1.</param>
    /// <param name="autoRestart">See the non-generic overload. Defaults to <c>false</c>.</param>
    public static IHealthChecksBuilder AddPolecatHighWaterHealthCheck<TStore>(
        this IHealthChecksBuilder builder,
        TimeSpan? staleThreshold = null,
        long minimumGap = 1,
        bool autoRestart = false
    ) where TStore : class, IDocumentStore
    {
        var settings = new HighWaterMarkHealthSettings(
            staleThreshold ?? HighWaterMarkHealthSettings.DefaultStaleThreshold, minimumGap, autoRestart);

        builder.Services.TryAddSingleton(TimeProvider.System);
        return builder.Add(HighWaterMarkHealthCheck.CreateRegistration<TStore>(
            HighWaterHealthCheckNameFor<TStore>(),
            settings,
            store => ScopeFor(store),
            (_, store, token) => DatabasesOf(store, token),
            (store, database, token) => ObserveAsync(store, database, token),
            services => services.GetService<Polecat.Events.Daemon.Coordination.IProjectionCoordinator<TStore>>(),
            [..Tags, typeof(TStore).Name]));
    }

    /// <summary>
    ///     #847 / marten#5705: the name a store's high-water check is registered under, so a caller filtering
    ///     health check results can find it.
    /// </summary>
    public static string HighWaterHealthCheckNameFor<TStore>() where TStore : class, IDocumentStore =>
        HighWaterMarkHealthCheck.NameFor(typeof(TStore));

    /// <summary>
    ///     The high-water check's thresholds. JasperFx's <see cref="HighWaterMarkHealthSettings" /> is the shared form.
    /// </summary>
    public record HighWaterHealthCheckSettings(TimeSpan StaleThreshold, long MinimumGap, bool AutoRestart = false)
    {
        internal HighWaterMarkHealthSettings ToShared() => new(StaleThreshold, MinimumGap, AutoRestart);
    }

    /// <summary>
    ///     What a <see cref="HighWaterHealthCheck" /> built by hand remembers between probes: the "first observed a
    ///     stuck mark" reading per database and the last auto-restart, so a <em>sustained</em> non-advance can be told
    ///     from a transient safe-harbor gap and restarts are capped to once per staleness window.
    /// </summary>
    /// <remarks>
    ///     jasperfx#1532: the memory itself is now JasperFx's <see cref="HighWaterMarkTracker" />, which this wraps.
    ///     <see cref="Readings" /> and <see cref="Restarts" /> are no longer written.
    /// </remarks>
    public class HighWaterStateTracker
    {
        public ConcurrentDictionary<string, (DateTimeOffset FirstObservedAt, long HighWaterMark)> Readings { get; } =
            new();

        public ConcurrentDictionary<string, DateTimeOffset> Restarts { get; } = new();

        internal HighWaterMarkTracker Shared { get; } = new();
    }

    /// <summary>
    ///     #847 / marten#5705: the health check for an ancillary store registered with
    ///     <c>AddPolecatStore&lt;TStore&gt;()</c>. Probes <typeparamref name="TStore" /> and restarts through its
    ///     <see cref="Polecat.Events.Daemon.Coordination.IProjectionCoordinator{T}" />.
    /// </summary>
    public class HighWaterHealthCheck<TStore>: HighWaterHealthCheck where TStore : class, IDocumentStore
    {
        public HighWaterHealthCheck(TStore store, HighWaterHealthCheckSettings settings, TimeProvider timeProvider,
            HighWaterStateTracker tracker, IServiceProvider services)
            : base(store, settings, timeProvider, tracker, services)
        {
        }

        /// <inheritdoc />
        protected override IProjectionCoordinator? resolveCoordinator(IServiceProvider services) =>
            services.GetService<Polecat.Events.Daemon.Coordination.IProjectionCoordinator<TStore>>();
    }

    /// <summary>
    ///     The high-water check over one store, for an application that builds it by hand. The registration methods add
    ///     JasperFx's shared <see cref="HighWaterMarkHealthCheck" /> directly; this forwards to one (jasperfx#1532).
    /// </summary>
    public class HighWaterHealthCheck: IHealthCheck
    {
        private readonly HighWaterMarkHealthCheck _inner;

        public HighWaterHealthCheck(IDocumentStore store, HighWaterHealthCheckSettings settings,
            TimeProvider timeProvider, HighWaterStateTracker tracker, IServiceProvider services)
        {
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(settings);
            ArgumentNullException.ThrowIfNull(tracker);

            _inner = new HighWaterMarkHealthCheck(() => ScopeFor(store), token => DatabasesOf(store, token),
                (database, token) => ObserveAsync(store, database, token), settings.ToShared(), timeProvider,
                tracker.Shared, () => resolveCoordinator(services));
        }

        public Task<HealthCheckResult> CheckHealthAsync(
            HealthCheckContext context,
            CancellationToken cancellationToken = default
        ) => _inner.CheckHealthAsync(context, cancellationToken);

        /// <summary>
        ///     The coordinator <c>autoRestart</c> asks for this store's daemon. The default store's check uses
        ///     the unmarked <see cref="IProjectionCoordinator" />; an ancillary store's check uses its own
        ///     (#847 / marten#5705).
        /// </summary>
        protected virtual IProjectionCoordinator? resolveCoordinator(IServiceProvider services) =>
            services.GetService<IProjectionCoordinator>();
    }

    /// <summary>
    ///     The high-water mark is only expected to advance when this store runs the async daemon: with no async
    ///     projections or subscriptions no agent runs anywhere, and under Disabled or ExternallyManaged this store
    ///     hosts none, so a frozen mark is legitimate.
    /// </summary>
    internal static HighWaterMarkScope ScopeFor(IDocumentStore store) =>
        HighWaterMarkHealth.ScopeFor(store.Options.Projections.HasAnyAsyncProjections(),
            store.Options.DaemonSettings.AsyncMode, includeExternallyManaged: false);

    internal static ValueTask<IReadOnlyList<IEventDatabase>> DatabasesOf(IDocumentStore store, CancellationToken _) =>
        store is IEventStore eventStore
            ? eventStore.AllDatabases()
            : new ValueTask<IReadOnlyList<IEventDatabase>>(Array.Empty<IEventDatabase>());

    /// <summary>
    ///     polecat#434: read just the store-global <c>HighWaterMark</c> progression row, judged by the sequence gap.
    ///     This used to go through <see cref="IEventDatabase.AllProjectionProgress(CancellationToken)" /> and filter
    ///     in memory, which pulled every projection x tenant row on every probe to keep one of them —
    ///     on a thousand-tenant fleet that is thousands of rows per health probe. Mirrors marten#5181.
    /// </summary>
    internal static async Task<IReadOnlyList<HighWaterMarkObservation>> ObserveAsync(IDocumentStore store,
        IEventDatabase database, CancellationToken token)
    {
        await database.EnsureStorageExistsAsync(typeof(IEvent), token).ConfigureAwait(false);

        var connectionString = database is PolecatDatabase polecat
            ? polecat.ConnectionString
            : store.Options.ConnectionString;

        await using var conn = store.Options.CreateConnection(connectionString);
        await conn.OpenAsync(token).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        // The shard name is a compile-time constant, so no pattern grammar reaches this from user input; it is
        // still bound rather than interpolated.
        cmd.CommandText =
            $"SELECT last_seq_id FROM {store.Options.EventGraph.ProgressionTableName} WHERE name = @name;";
        var parameter = cmd.Parameters.Add("@name", System.Data.SqlDbType.VarChar, 200);
        parameter.Value = ShardState.HighWaterMark;

        await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
        if (!await reader.ReadAsync(token).ConfigureAwait(false))
        {
            return [];
        }

        var sequence = await reader.GetFieldValueAsync<long>(0, token).ConfigureAwait(false);
        return [new HighWaterMarkObservation(database.Identifier, ShardState.HighWaterMark, sequence)];
    }
}
