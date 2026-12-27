using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Polecat.Events.Daemon;

/// <summary>
///     #1105 (marten#6122, fisher#653): an ASP.NET Core health check over the parked identities of a store's async
///     projections (#1053). It reports <see cref="HealthStatus.Degraded" /> while any identity is parked, and
///     <see cref="HealthStatus.Unhealthy" /> while a shard is paused because it reached the parking cap
///     (<see cref="ShardFailureCategory.ParkedLimitReached" />).
/// </summary>
/// <remarks>
///     <para>
///         A parked identity's document is stuck at its last good state until someone replays or discards it, but the
///         rest of the projection keeps going, so that is Degraded. A shard that stopped parking and paused instead is
///         not projecting anything, so that is Unhealthy.
///     </para>
///     <para>
///         The parked counts come from <c>pc_parked_identities</c> in every database of the store, so any node can
///         run the check. The paused shards come from two places: the daemons this process runs, through its
///         projection coordinator, and, with <c>Events.EnableExtendedProgressionTracking</c> on, the
///         <c>failure_category</c> column of <c>pc_event_progression</c>, which a node that doesn't run the shard can
///         read too.
///     </para>
///     <para>
///         jasperfx#1532: the check itself is JasperFx's shared <see cref="ParkedIdentityHealthCheck" />, the same one
///         Marten and Fisher register. Polecat supplies the store's databases and the daemons this process runs.
///     </para>
/// </remarks>
public static class ParkedIdentitiesHealthCheckExtensions
{
    private static readonly string[] Tags = ["Polecat", "AsyncDaemon", "Parked"];

    /// <summary>
    ///     Adds the parked identities health check for the store registered with <c>AddPolecat()</c>.
    /// </summary>
    public static IHealthChecksBuilder AddPolecatParkedIdentitiesHealthCheck(this IHealthChecksBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        return builder.Add(ParkedIdentityHealthCheck.CreateRegistration<IDocumentStore>(
            ParkedIdentityHealthCheck.DefaultName,
            databasesOf,
            (services, _, token) => ParkedIdentityHealthCheck
                .DaemonsOf(services.GetService<JasperFx.Events.Daemon.IProjectionCoordinator>())(token),
            Tags));
    }

    /// <summary>
    ///     Adds the parked identities health check for a store registered with <c>AddPolecatStore&lt;TStore&gt;()</c>.
    ///     Call it once per store. Each store's check is registered as <c>ParkedIdentitiesHealthCheck:&lt;store type&gt;</c>.
    /// </summary>
    /// <typeparam name="TStore">The store's marker interface, as passed to <c>AddPolecatStore&lt;TStore&gt;()</c>.</typeparam>
    public static IHealthChecksBuilder AddPolecatParkedIdentitiesHealthCheck<TStore>(this IHealthChecksBuilder builder)
        where TStore : class, IDocumentStore
    {
        ArgumentNullException.ThrowIfNull(builder);

        return builder.Add(ParkedIdentityHealthCheck.CreateRegistration<TStore>(
            ParkedIdentitiesHealthCheckNameFor<TStore>(),
            databasesOf,
            (services, _, token) => ParkedIdentityHealthCheck
                .DaemonsOf(services.GetService<Polecat.Events.Daemon.Coordination.IProjectionCoordinator<TStore>>())(token),
            [..Tags, typeof(TStore).Name]));
    }

    /// <summary>
    ///     The name a store's parked identities check is registered under, so a caller filtering health check results
    ///     can find it.
    /// </summary>
    public static string ParkedIdentitiesHealthCheckNameFor<TStore>() where TStore : class, IDocumentStore =>
        ParkedIdentityHealthCheck.NameFor(typeof(TStore));

    private static ValueTask<IReadOnlyList<IEventDatabase>> databasesOf(IDocumentStore store, CancellationToken _)
        => store is IEventStore eventStore
            ? eventStore.AllDatabases()
            : new ValueTask<IReadOnlyList<IEventDatabase>>(Array.Empty<IEventDatabase>());

    /// <summary>
    ///     Degraded while any identity is parked, in any of the store's databases. Unhealthy while a shard is paused at
    ///     the parking cap.
    /// </summary>
    /// <remarks>
    ///     Kept for the applications that construct it. It forwards to JasperFx's shared
    ///     <see cref="ParkedIdentityHealthCheck" /> (jasperfx#1532), which the registration methods add directly.
    /// </remarks>
    public sealed class ParkedIdentitiesHealthCheck: IHealthCheck
    {
        private readonly ParkedIdentityHealthCheck _inner;

        /// <summary>
        ///     Construct the check over a store, and the projection coordinator of this process when it runs the
        ///     store's daemon. Without one, only the persisted progression can say a shard is paused at the cap.
        /// </summary>
        public ParkedIdentitiesHealthCheck(IDocumentStore store,
            JasperFx.Events.Daemon.IProjectionCoordinator? coordinator = null)
        {
            ArgumentNullException.ThrowIfNull(store);
            _inner = new ParkedIdentityHealthCheck(token => databasesOf(store, token),
                ParkedIdentityHealthCheck.DaemonsOf(coordinator));
        }

        /// <inheritdoc />
        public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context,
            CancellationToken cancellationToken = default)
            => _inner.CheckHealthAsync(context, cancellationToken);

        /// <summary>How many parked identities of one projection the check lists in its description.</summary>
        internal const int IdentitiesPerProjection = ParkedIdentityHealthCheck.IdentitiesListedPerProjection;
    }
}
