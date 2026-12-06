using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Polecat.Events.Daemon;

/// <summary>
///     #1190: the projection-lag health check, Polecat's parity with Marten's <c>AddMartenAsyncDaemonHealthCheck</c>.
///     It reports <see cref="HealthCheckResult.Unhealthy" /> when a shard of an async projection is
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

        builder.Services.AddSingleton(new AsyncDaemonHealthCheckSettings(maxEventLag, maxSameLagTime));
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddSingleton<ProjectionStateTracker>();
        return builder.AddCheck<AsyncDaemonHealthCheck>(nameof(AsyncDaemonHealthCheck), tags: Tags);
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
        var settings = new AsyncDaemonHealthCheckSettings(maxEventLag, maxSameLagTime);
        var tracker = new ProjectionStateTracker();

        builder.Services.TryAddSingleton(TimeProvider.System);
        return builder.Add(new HealthCheckRegistration(
            AsyncDaemonHealthCheckNameFor<TStore>(),
            services => new AsyncDaemonHealthCheck(services.GetRequiredService<TStore>(), settings,
                services.GetRequiredService<TimeProvider>(), tracker),
            failureStatus: null,
            tags: [..Tags, typeof(TStore).Name]
        ));
    }

    /// <summary>
    ///     The name a store's projection-lag check is registered under by
    ///     <see cref="AddPolecatAsyncDaemonHealthCheck{TStore}" />, so a caller filtering health check results can
    ///     find it.
    /// </summary>
    public static string AsyncDaemonHealthCheckNameFor<TStore>() where TStore : class, IDocumentStore =>
        $"{nameof(AsyncDaemonHealthCheck)}:{typeof(TStore).Name}";

    /// <summary>
    ///     The settings of <see cref="AsyncDaemonHealthCheck" />.
    /// </summary>
    /// <param name="MaxEventLag">How far behind the high-water mark a shard may be before it counts as lagging.</param>
    /// <param name="MaxSameLagTime">How long a lagging shard may sit at one sequence before it is unhealthy.</param>
    public record AsyncDaemonHealthCheckSettings(int MaxEventLag, TimeSpan? MaxSameLagTime = null);

    /// <summary>
    ///     Tracks lagging shards across health check invocations, for <c>maxSameLagTime</c>.
    /// </summary>
    public class ProjectionStateTracker
    {
        /// <summary>
        ///     Every shard found lagging on the last check, keyed by database identifier and shard identity, with when
        ///     it was first seen lagging at its current sequence and that sequence.
        /// </summary>
        public ConcurrentDictionary<string, (DateTime CheckedAt, long Sequence)> LastProjectionsChecks { get; } = new();
    }

    /// <summary>
    ///     Unhealthy while a shard of an async projection lags its high-water mark by <c>maxEventLag</c> events or more,
    ///     in any of the store's databases.
    /// </summary>
    public class AsyncDaemonHealthCheck: IHealthCheck
    {
        private readonly IDocumentStore _store;
        private readonly int _maxEventLag;
        private readonly TimeSpan? _maxSameLagTime;
        private readonly TimeProvider _timeProvider;
        private readonly ProjectionStateTracker _stateTracker;

        /// <summary>
        ///     Construct the check over a store.
        /// </summary>
        public AsyncDaemonHealthCheck(IDocumentStore store, AsyncDaemonHealthCheckSettings settings,
            TimeProvider timeProvider, ProjectionStateTracker stateTracker)
        {
            _store = store;
            _timeProvider = timeProvider;
            _maxEventLag = settings.MaxEventLag;
            _maxSameLagTime = settings.MaxSameLagTime;
            _stateTracker = stateTracker;
        }

        /// <inheritdoc />
        public async Task<HealthCheckResult> CheckHealthAsync(
            HealthCheckContext context,
            CancellationToken cancellationToken = default
        )
        {
            try
            {
                // Every shard of every async projection, at its registered version. A per-tenant shard is matched
                // by these same parts, whatever its tenant. Subscriptions are not checked, as in Marten.
                var projectionsToCheck = _store.Options.Projections.All
                    .Where(x => x.Lifecycle == ProjectionLifecycle.Async)
                    .SelectMany(x => x.ShardNames())
                    .Select(x => ShardName.Compose(x.Name, x.ShardKey, version: x.Version).Identity)
                    .ToHashSet();

                var databases = _store is IEventStore eventStore
                    ? await eventStore.AllDatabases().ConfigureAwait(false)
                    : Array.Empty<IEventDatabase>();

                foreach (var database in databases)
                {
                    var result = await CheckProjectionHealthAsync(database, projectionsToCheck, cancellationToken)
                        .ConfigureAwait(false);
                    if (result.Status != HealthStatus.Healthy)
                    {
                        return result;
                    }
                }

                return HealthCheckResult.Healthy("Healthy");
            }
            catch (Exception ex)
            {
                return HealthCheckResult.Unhealthy($"Unhealthy: {ex.Message}", ex);
            }
        }

        /// <summary>
        ///     Check one database's shards against its high-water marks.
        /// </summary>
        public async Task<HealthCheckResult> CheckProjectionHealthAsync(IEventDatabase database,
            HashSet<string> projectionsToCheck, CancellationToken cancellationToken)
        {
            var allProgress = await database.AllProjectionProgress(cancellationToken).ConfigureAwait(false);

            // The store-global mark, and under per-tenant partitioned events one HighWaterMark:{tenant} per tenant
            var highWaterMarks = new Dictionary<string, long>();
            foreach (var progress in allProgress)
            {
                if (ShardName.TryParse(progress.ShardName, out var name) && name!.IsHighWaterMark)
                {
                    highWaterMarks[name.TenantId ?? string.Empty] = progress.Sequence;
                }
            }

            if (highWaterMarks.Count == 0)
            {
                return HealthCheckResult.Healthy("Healthy");
            }

            var projectionsSequences = allProgress.Where(x => isChecked(x.ShardName, projectionsToCheck))
                .Select(x => new
                {
                    x.ShardName, x.Sequence, HighWaterMark = highWaterMarkFor(x.ShardName, highWaterMarks)
                })
                .Where(x => x.HighWaterMark.HasValue)
                .ToArray();

            var laggingProjections = projectionsSequences
                .Where(x => x.Sequence <= x.HighWaterMark!.Value - _maxEventLag)
                .ToArray();

            if (_maxSameLagTime is null)
            {
                return laggingProjections.Length != 0
                    ? HealthCheckResult.Unhealthy(
                        $"Unhealthy: Async projection sequence is more than {_maxEventLag} events behind for projection(s): {string.Join(", ", laggingProjections.Select(x => x.ShardName))}"
                    )
                    : HealthCheckResult.Healthy("Healthy");
            }

            var now = _timeProvider.GetUtcNow().UtcDateTime;
            var keyPrefix = $"{database.Identifier}:";

            // The timestamp is when the shard was first seen lagging at its current sequence. It is kept while the
            // sequence stays put and reset only when the shard moves, so the check fires once the shard has sat still
            // for maxSameLagTime however often it is probed (marten#6189).
            var projectionsLaggingWithSamePositionForGivenTime = new List<string>();
            foreach (var laggingProjection in laggingProjections)
            {
                var (laggingSince, _) = _stateTracker.LastProjectionsChecks.AddOrUpdate(
                    keyPrefix + laggingProjection.ShardName,
                    _ => (now, laggingProjection.Sequence),
                    (_, existing) => existing.Sequence == laggingProjection.Sequence
                        ? existing
                        : (now, laggingProjection.Sequence)
                );

                if (now.Subtract(laggingSince) >= _maxSameLagTime)
                {
                    projectionsLaggingWithSamePositionForGivenTime.Add(laggingProjection.ShardName);
                }
            }

            // A shard that caught up starts its clock again the next time it lags
            var stillLagging = laggingProjections.Select(x => keyPrefix + x.ShardName).ToHashSet();
            foreach (var key in _stateTracker.LastProjectionsChecks.Keys)
            {
                if (key.StartsWith(keyPrefix, StringComparison.Ordinal) && !stillLagging.Contains(key))
                {
                    _stateTracker.LastProjectionsChecks.TryRemove(key, out _);
                }
            }

            return projectionsLaggingWithSamePositionForGivenTime.Count != 0
                ? HealthCheckResult.Unhealthy(
                    $"Unhealthy: Async projection sequence is more than {_maxEventLag} events behind with same sequence for more than {_maxSameLagTime} for projection(s): {string.Join(", ", projectionsLaggingWithSamePositionForGivenTime)}"
                )
                : HealthCheckResult.Healthy("Healthy");
        }

        private static long? highWaterMarkFor(string progressionName, Dictionary<string, long> highWaterMarks)
        {
            // A per-tenant shard measures against its own tenant's mark when the store keeps one
            if (ShardName.TryParse(progressionName, out var shardName) && shardName!.TenantId != null &&
                highWaterMarks.TryGetValue(shardName.TenantId, out var tenantMark))
            {
                return tenantMark;
            }

            return highWaterMarks.TryGetValue(string.Empty, out var globalMark) ? globalMark : null;
        }

        private static bool isChecked(string progressionName, HashSet<string> projectionsToCheck)
        {
            if (projectionsToCheck.Contains(progressionName)) return true;

            // A per-tenant shard carries its tenant as a trailing segment
            return ShardName.TryParse(progressionName, out var shardName) &&
                   shardName is { IsHighWaterMark: false, TenantId: not null } &&
                   projectionsToCheck.Contains(ShardName
                       .Compose(shardName.Name, shardName.ShardKey, version: shardName.Version).Identity);
        }
    }
}
