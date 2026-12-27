using JasperFx;
using JasperFx.Events;
using JasperFx.Events.ComplianceTests;
using JasperFx.Events.Daemon;
using JasperFx.Events.Documents;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Polecat.Events.Daemon;
using Polecat.Linq;

namespace Polecat.Tests.Compliance;

/*
 * #1283: the capability flags and seams JasperFx 3.39 added to the event store compliance fixture (jasperfx#1493,
 * #1524-#1534). A flag left false says why, in the comment beside it.
 */
public partial class PolecatComplianceFixture
{
    // ------------------------------------------------------------------ jasperfx#1525: reading again after a fetch

    /// <summary><c>IDocumentStore.IdentitySession()</c>.</summary>
    public override bool SupportsIdentitySessions => true;

    public override IDocumentSession OpenIdentitySession() => _store.IdentitySession();

    /// <summary>
    ///     <c>Projections.UseIdentityMapForAggregates</c>, replayed in <c>applyAxisOptions</c>. The suites run over it
    ///     through <see cref="PolecatIdentityMapForAggregatesComplianceFixture" />.
    /// </summary>
    public override bool SupportsIdentityMapForAggregates => true;

    // ------------------------------------------------------------------ jasperfx#1524: ProjectLatestForCommit

    /// <summary>#1145: <c>session.Events.ProjectLatestForCommit&lt;T&gt;()</c>, by Guid or by string.</summary>
    public override bool SupportsProjectLatestForCommit => true;

    public override ValueTask<T?> ProjectLatestForCommitAsync<T>(IDocumentSession session, object streamId,
        CancellationToken token) where T : class
        => streamId switch
        {
            Guid id => session.Events.ProjectLatestForCommit<T>(id, token),
            string key => session.Events.ProjectLatestForCommit<T>(key, token),
            _ => throw new ArgumentOutOfRangeException(nameof(streamId),
                $"Polecat streams are identified by Guid or string, not {streamId.GetType().FullName}")
        };

    public override void EjectAllPendingChanges(IDocumentSession session) => session.EjectAllPendingChanges();

    // ------------------------------------------------------------------ jasperfx#1530: the write cache on every path

    /// <summary>A live <c>FetchForWriting</c> consults the cache of an enrolled type too (#1080).</summary>
    public override bool SupportsCachingLiveAggregatesForWriting => true;

    /// <summary>A live fetch for writing leaves an archived stream's events out, so its entry is never served.</summary>
    public override bool ExcludesArchivedEventsFromLiveFetchesForWriting => true;

    public override bool SupportsCachingExpectedVersionFetchesForWriting => true;

    public override bool SupportsCachingExclusiveFetchesForWriting => true;

    /// <summary>
    ///     False: Polecat's batched <c>FetchForWriting</c> does not consult the aggregate write cache.
    /// </summary>
    public override bool SupportsCachingBatchedFetchesForWriting => false;

    public override bool SupportsCachingFetchManyForWriting => true;

    /// <summary>The entry is written back after the commit the session owns, never at the fetch.</summary>
    public override bool SupportsWriteCacheWriteBackOnCommit => true;

    /// <summary>
    ///     A fetch for writing holds no lock and no open transaction when it takes the cache, so a commit from another
    ///     session can run between its version read and its fold.
    /// </summary>
    public override bool SupportsWriteCacheInterleaving => true;

    // ------------------------------------------------------------------ jasperfx#1531: tombstone races

    /// <summary>
    ///     A transaction participant runs after the save's SQL and before its commit, and waits there for the hold.
    /// </summary>
    public override bool SupportsHoldingASaveAtCommit => true;

    public override void HoldSaveAtCommit(IDocumentSession session, ComplianceCommitHold hold)
        => session.AddTransactionParticipant(new CommitHoldParticipant(hold));

    private sealed class CommitHoldParticipant(ComplianceCommitHold hold) : ITransactionParticipant
    {
        public Task BeforeCommitAsync(SqlConnection connection, SqlTransaction transaction, CancellationToken token)
            => hold.WaitAtCommitAsync(token);
    }

    // ------------------------------------------------------------------ jasperfx#1532: health checks

    /// <summary><c>AddPolecatParkedIdentitiesHealthCheck()</c> registers the shared <see cref="ParkedIdentityHealthCheck" />.</summary>
    public override bool SupportsParkedIdentityHealthCheck => true;

    public override HealthCheckRegistration ParkedIdentityHealthCheckRegistration()
    {
        var services = new ServiceCollection();
        services.AddHealthChecks().AddPolecatParkedIdentitiesHealthCheck();
        return singleRegistration(services);
    }

    /// <summary><c>AddPolecatHighWaterHealthCheck()</c> registers the shared <see cref="HighWaterMarkHealthCheck" />.</summary>
    public override bool SupportsHighWaterMarkHealthCheck => true;

    public override HealthCheckRegistration HighWaterMarkHealthCheckRegistration(HighWaterMarkHealthSettings settings)
    {
        // The check only judges a store whose daemon runs in this process (Solo or HotCold), and rightly reports a
        // Disabled one as Healthy. The facts run the daemon here, through StartDaemonAsync, which is what Solo says; the
        // fixture's store is otherwise left at Disabled because nothing hosts it.
        _store.Options.DaemonSettings.AsyncMode = DaemonMode.Solo;

        var services = new ServiceCollection();
        services.AddHealthChecks()
            .AddPolecatHighWaterHealthCheck(settings.StaleThreshold, settings.MinimumGap, settings.AutoRestart);
        return singleRegistration(services);
    }

    private static HealthCheckRegistration singleRegistration(ServiceCollection services)
    {
        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value.Registrations.Single();
    }

    // ------------------------------------------------------------------ jasperfx#1527: single-tag projections

    /// <summary>A <c>SingleTagProjection</c> is a composite member like any other (see the composite builder).</summary>
    public override bool SupportsSingleTagProjectionsInComposites => true;

    /// <summary>
    ///     <c>Advanced.RebuildSingleTagAsync</c> folds an async projection up to its shards' committed position, or goes
    ///     through the daemon this process runs.
    /// </summary>
    public override bool SupportsSingleTagRebuildOfAsyncProjections => true;

    /// <summary>
    ///     Polecat counts a shard as live for a while after its last progression write (<c>IdentityRebuildGuard</c>), so
    ///     a stopped daemon's rows are aged past that window.
    /// </summary>
    public override async Task AgeStoppedShardsAsync(CancellationToken token)
    {
        await using var conn = new SqlConnection(_store.Options.ConnectionString);
        await conn.OpenAsync(token).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _store.Options.Events.EnableExtendedProgressionTracking
            ? $"UPDATE {_store.Events.ProgressionTableName} SET last_updated = DATEADD(minute, -10, SYSDATETIMEOFFSET()), heartbeat = NULL;"
            : $"UPDATE {_store.Events.ProgressionTableName} SET last_updated = DATEADD(minute, -10, SYSDATETIMEOFFSET());";
        await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
    }

    // ------------------------------------------------------------------ jasperfx#1528: compaction guard

    /// <summary>
    ///     marten#6050's twin: <c>CompactStreamAsync</c> refuses while an async projection or subscription has not
    ///     processed the events, except the compacted aggregate's own projection.
    /// </summary>
    public override bool SupportsCompactionGuardForAsyncShards => true;

    // ------------------------------------------------------------------ jasperfx#1526: tag value types

    /// <summary>The check is <c>EventRegistry</c>'s, run here on a fresh <c>EventGraph</c>.</summary>
    public override bool SupportsTagValueTypeValidation => true;

    public override EventRegistry CreateUnconfiguredEventRegistry() => new StoreOptions().EventGraph;

    // ------------------------------------------------------------------ jasperfx#1493: daemon logging

    /// <summary>
    ///     The hosted daemon and one built with <c>BuildProjectionDaemonAsync(DatabaseId)</c> log through the host's
    ///     <c>ILoggerFactory</c>; the coordinator host adds the suite's provider.
    /// </summary>
    public override bool SupportsCoordinatorHostLogging => true;

    // ------------------------------------------------------------------ jasperfx#1534: one query over every tenant

    /// <summary>
    ///     <c>Advanced.QueryAcrossAllDatabasesAsync</c> reads every tenant in each database unless the query names
    ///     tenants, and <c>AnyTenant()</c> / <c>TenantIsOneOf()</c> still apply inside it.
    /// </summary>
    public override bool SupportsQueryAcrossConjoinedTenants => true;

    public override async Task<IReadOnlyList<T>> QueryAllTenantsAcrossDatabasesAsync<T>(
        IDocumentReadOperations session, CancellationToken token)
        => await PolecatQueryableExtensions.ToListAsync(session.Query<T>().AnyTenant(), token).ConfigureAwait(false);

    public override async Task<IReadOnlyList<T>> QueryTenantsAcrossDatabasesAsync<T>(
        IDocumentReadOperations session, string[] tenantIds, CancellationToken token)
        => await PolecatQueryableExtensions.ToListAsync(session.Query<T>().TenantIsOneOf(tenantIds), token)
            .ConfigureAwait(false);

    // ------------------------------------------------------------------ jasperfx#1529: C# unions

    /// <summary>
    ///     #808: a union event is stored as its active case. The facts compile on .NET 11 only.
    /// </summary>
    public override bool SupportsUnionTypes => true;
}

/// <summary>#1283 / jasperfx#1525: the fetch suites over <c>Projections.UseIdentityMapForAggregates</c>.</summary>
public class PolecatIdentityMapForAggregatesComplianceFixture : PolecatComplianceFixture
{
    public override bool UseIdentityMapForAggregatesAxis => true;
}
