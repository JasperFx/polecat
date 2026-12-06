using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Subscriptions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Polecat.Events.Daemon;

/// <summary>
///     #1190: the projection-lag health check, Polecat's parity with Marten's <c>AddMartenAsyncDaemonHealthCheck</c>.
///     Since #1196 it is JasperFx's shared <see cref="ProjectionLagHealthCheck" /> (jasperfx#1359). It reports <see cref="HealthCheckResult.Unhealthy" /> when a shard of an async projection is
///     <c>maxEventLag</c> events or more behind its high-water mark, and with <c>maxSameLagTime</c>, only once it has
///     sat at the same sequence for that long.
/// </summary>
/// <remarks>
///     <para>
///         It measures each shard <em>against</em> the high-water mark, so it cannot see a dead high-water agent: when
///         the mark freezes, the shards catch up to it and this check goes Healthy. That is what
///         <see cref="HighWaterHealthCheckExtensions.AddPolecatHighWaterHealthCheck(IHealthChecksBuilder, TimeSpan?, long, bool)" />
///         is for, and the two are meant to run side by side.
///     </para>
///     <para>
///         It reads <c>pc_event_progression</c> in every database of the store, so any node can run it and every node
///         gets the same answer, whichever one runs the shards.
///     </para>
/// </remarks>
public static class AsyncDaemonHealthCheckExtensions
{
    private static readonly string[] Tags = ["Polecat", "AsyncDaemon"];

    /// <summary>
    ///     Adds the projection-lag health check for the store registered with <c>AddPolecat()</c>. It reports
    ///     <see cref="HealthCheckResult.Unhealthy" /> when any shard of an async projection is
    ///     <paramref name="maxEventLag" /> events or more behind the high-water mark, or when the check itself throws.
    ///     <para>
    ///         Remember to map it, for example with <c>app.MapHealthChecks("/health")</c>.
    ///     </para>
    /// </summary>
    /// <param name="builder"><see cref="IHealthChecksBuilder" /></param>
    /// <param name="maxEventLag">
    ///     How far behind the high-water mark a shard may be before it counts as lagging. A shard lags when its
    ///     sequence is at or below <c>HighWaterMark - maxEventLag</c>. Defaults to 100.
    /// </param>
    /// <param name="maxSameLagTime">
    ///     When set, a lagging shard is only unhealthy once it has sat at the same sequence for this long, counted from
    ///     the first check that found it lagging there. Defaults to null, so any lagging shard is unhealthy.
    /// </param>
    public static IHealthChecksBuilder AddPolecatAsyncDaemonHealthCheck(
        this IHealthChecksBuilder builder,
        int maxEventLag = 100,
        TimeSpan? maxSameLagTime = null
    )
    {
        ArgumentNullException.ThrowIfNull(builder);

        // #1196: the check itself is JasperFx's shared ProjectionLagHealthCheck. These three registrations are kept so
        // that code resolving them keeps working. The registration carries its own settings and tracker, so a
        // ProjectionStateTracker resolved from the container is not the one the check times its shards with.
        var settings = new AsyncDaemonHealthCheckSettings(maxEventLag, maxSameLagTime);
        builder.Services.AddSingleton(settings);
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddSingleton<ProjectionStateTracker>();
        return builder.Add(CreateRegistration<IDocumentStore>(nameof(AsyncDaemonHealthCheck), settings, Tags));
    }

    /// <summary>
    ///     The projection-lag health check for a store registered with <c>AddPolecatStore&lt;TStore&gt;()</c>. See
    ///     the non-generic overload for what it checks.
    ///     <para>
    ///         Call it once per store. Each store's check is named <c>AsyncDaemonHealthCheck:&lt;store type&gt;</c> and
    ///         carries its own settings and lag tracking, so it never changes the default store's check.
    ///     </para>
    /// </summary>
    /// <typeparam name="TStore">The store's marker interface, as passed to <c>AddPolecatStore&lt;TStore&gt;()</c>.</typeparam>
    /// <param name="builder"><see cref="IHealthChecksBuilder" /></param>
    /// <param name="maxEventLag">See the non-generic overload. Defaults to 100.</param>
    /// <param name="maxSameLagTime">See the non-generic overload. Defaults to null.</param>
    public static IHealthChecksBuilder AddPolecatAsyncDaemonHealthCheck<TStore>(
        this IHealthChecksBuilder builder,
        int maxEventLag = 100,
        TimeSpan? maxSameLagTime = null
    ) where TStore : class, IDocumentStore
    {
        ArgumentNullException.ThrowIfNull(builder);

        // The settings and the tracker travel with this store's registration rather than through the singletons
        // the default store's check uses. The tracker has to: PolecatDatabase's identifier is "Polecat" on every
        // single-database store, so two stores sharing one would read each other's lagging shards as their own.
        // ProjectionLagHealthCheck.CreateRegistration keeps one per registration.
        builder.Services.TryAddSingleton(TimeProvider.System);
        return builder.Add(CreateRegistration<TStore>(AsyncDaemonHealthCheckNameFor<TStore>(),
            new AsyncDaemonHealthCheckSettings(maxEventLag, maxSameLagTime), [..Tags, typeof(TStore).Name]));
    }

    /// <summary>
    ///     The name a store's projection-lag check is registered under by
    ///     <see cref="AddPolecatAsyncDaemonHealthCheck{TStore}" />, so a caller filtering health check results can
    ///     find it.
    /// </summary>
    public static string AsyncDaemonHealthCheckNameFor<TStore>() where TStore : class, IDocumentStore =>
        ProjectionLagHealthCheck.NameFor(typeof(TStore));

    // #1196: both overloads register JasperFx's shared check, with one tracker per registration
    private static HealthCheckRegistration CreateRegistration<TStore>(string name,
        AsyncDaemonHealthCheckSettings settings, IEnumerable<string> tags) where TStore : class, IDocumentStore
    {
        return ProjectionLagHealthCheck.CreateRegistration<TStore>(name, settings, AsyncDaemonHealthCheck.ProjectionsOf,
            (store, _) => AsyncDaemonHealthCheck.EventDatabasesOf(store), tags);
    }

    /// <summary>
    ///     The settings of <see cref="AsyncDaemonHealthCheck" />. Polecat's name for JasperFx's
    ///     <see cref="ProjectionLagHealthCheckSettings" />.
    /// </summary>
    /// <param name="MaxEventLag">How far behind the high-water mark a shard may be before it counts as lagging.</param>
    /// <param name="MaxSameLagTime">How long a lagging shard may sit at one sequence before it is unhealthy.</param>
    public record AsyncDaemonHealthCheckSettings(int MaxEventLag, TimeSpan? MaxSameLagTime = null)
        : ProjectionLagHealthCheckSettings(MaxEventLag, MaxSameLagTime);

    /// <summary>
    ///     Tracks lagging shards across health check invocations, for <c>maxSameLagTime</c>. Polecat's name for
    ///     JasperFx's <see cref="ProjectionLagTracker" />.
    /// </summary>
    public class ProjectionStateTracker: ProjectionLagTracker
    {
        /// <summary>
        ///     Every shard found lagging on the last check, keyed by database identifier and shard identity, with when
        ///     it was first seen lagging at its current sequence and that sequence. The same dictionary as
        ///     <see cref="ProjectionLagTracker.LaggingShards" />.
        /// </summary>
        public ConcurrentDictionary<string, (DateTime CheckedAt, long Sequence)> LastProjectionsChecks => LaggingShards;
    }

    /// <summary>
    ///     Unhealthy while a shard of an async projection lags its high-water mark by <c>maxEventLag</c> events or more,
    ///     in any of the store's databases: JasperFx's shared <see cref="ProjectionLagHealthCheck" /> over one store.
    /// </summary>
    public class AsyncDaemonHealthCheck: ProjectionLagHealthCheck
    {
        /// <summary>
        ///     Construct the check over a store.
        /// </summary>
        public AsyncDaemonHealthCheck(IDocumentStore store, AsyncDaemonHealthCheckSettings settings,
            TimeProvider timeProvider, ProjectionStateTracker stateTracker)
            : base(ProjectionsOf(store), () => EventDatabasesOf(store), settings, timeProvider, stateTracker)
        {
        }

        // Read on every probe, as the store's registered projections can still change after the check is built.
        // Subscriptions are not checked, as in Marten: Projections.All holds none.
        internal static IEnumerable<ISubscriptionSource> ProjectionsOf(IDocumentStore store)
        {
            ArgumentNullException.ThrowIfNull(store);
            return new StoreProjections(store);
        }

        internal static ValueTask<IReadOnlyList<IEventDatabase>> EventDatabasesOf(IDocumentStore store)
        {
            return store is IEventStore eventStore
                ? eventStore.AllDatabases()
                : ValueTask.FromResult<IReadOnlyList<IEventDatabase>>(Array.Empty<IEventDatabase>());
        }

        private sealed class StoreProjections(IDocumentStore store): IEnumerable<ISubscriptionSource>
        {
            public IEnumerator<ISubscriptionSource> GetEnumerator() =>
                ((IEnumerable<ISubscriptionSource>)store.Options.Projections.All).GetEnumerator();

            IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
        }
    }
}
