using JasperFx;
using JasperFx.Events;
using JasperFx.Events.ComplianceTests;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Polecat.Internal;

namespace Polecat.Tests.Compliance;

/*
 * #1250: the capability flags and seams JasperFx 3.35.0 and 3.36.0 added to the event store compliance fixture
 * (jasperfx#1466-#1478, #1482, #1488, #1493). A flag left false says why, in the comment beside it.
 */
public partial class PolecatComplianceFixture
{
    // ------------------------------------------------------------------ jasperfx#1467 / #1468: the fixture axes

    /// <summary>
    ///     False, a divergence rather than a gap: Polecat appends with direct INSERTs only (QuickAppend), so there is no
    ///     rich append mode to run the suites under.
    /// </summary>
    public override bool SupportsRichAppendMode => false;

    /// <summary>
    ///     Quick is the only append mode Polecat has, so every enrolment already runs under it, and no
    ///     QuickAppend-axis copy of a suite is enrolled.
    /// </summary>
    public override bool SupportsQuickAppendMode => true;

    /// <summary>
    ///     False, a divergence: HStore tag storage is a PostgreSQL column type. Polecat's DCB tags always live in
    ///     their own tag tables.
    /// </summary>
    public override bool SupportsHStoreTagStorage => false;

    /// <summary>
    ///     <c>Events.UseTenantPartitionedEvents</c> under conjoined tenancy, with every tenant's own event sequence.
    /// </summary>
    public override bool SupportsTenantPartitionedEvents => true;

    /// <summary>
    ///     <c>Advanced.AddPolecatManagedTenantsAsync</c>, which registers each tenant in <c>pc_tenant_partitions</c>,
    ///     splits every managed table for it and provisions its event sequence. Idempotent.
    /// </summary>
    public override async Task RegisterTenantsAsync(IReadOnlyList<string> tenantIds)
        => await Store.Advanced.AddPolecatManagedTenantsAsync(CancellationToken.None, tenantIds.Distinct().ToArray())
            .ConfigureAwait(false);

    private static void applyAxisOptions(StoreOptions options, ComplianceStoreConfig config)
    {
        if (config.AppendMode is { } mode && mode != EventAppendMode.Quick)
        {
            throw new NotSupportedException($"Polecat only has the quick append mode, not {mode}");
        }

        if (config.TagStorage == ComplianceTagStorage.HStore)
        {
            throw new NotSupportedException("Polecat keeps DCB tags in tag tables only");
        }

        // marten#6412 item 4 (JasperFx 3.42): the store-neutral conflict scope onto Polecat's own setting. Only set when
        // the axis or a suite asks, so every other suite keeps Polecat's default, TagValueAndEventType
        if (config.DcbConflictScope is { } scope)
        {
            options.Events.DcbConflictScope = scope == ComplianceDcbConflictScope.TagValue
                ? Polecat.Events.DcbConflictScope.TagValue
                : Polecat.Events.DcbConflictScope.TagValueAndEventType;
        }

        // marten#6412 item 5 (JasperFx 3.42): only switched on, never off, so the other suites keep Polecat's default
        if (config.UseArchivedStreamPartitioning)
        {
            options.EventGraph.UseArchivedStreamPartitioning = true;
        }

        if (config.TenantPartitionedEvents)
        {
            options.Events.TenancyStyle = TenancyStyle.Conjoined;
            options.EventGraph.UseTenantPartitionedEvents = true;
        }

        // #1283 / jasperfx#1525: the identity map for aggregates axis
        if (config.UseIdentityMapForAggregates)
        {
            options.Projections.UseIdentityMapForAggregates = true;
        }

        // #1283 / jasperfx#1534: every document conjoined, for the query-across-every-tenant facts
        if (config.AllDocumentsConjoined)
        {
            options.Policies.AllDocumentsAreMultiTenanted();
        }
    }

    // ------------------------------------------------------------------ jasperfx#1472: the DCB half

    /// <summary>
    ///     #1248 (jasperfx#1454, marten#6362). <c>EventGraph.ResolveAggregateIdType</c> asks
    ///     <c>BoundaryAggregates.IsBoundaryAggregate</c> whether a DCB fetch's aggregate is a boundary aggregate, so one
    ///     the source generator inferred from its use (no <c>[BoundaryAggregate]</c>) is fetched by its
    ///     <c>string</c>-keyed evolver.
    /// </summary>
    public override bool SupportsInferredBoundaryAggregates => true;

    /// <summary>
    ///     <c>IBatchedQuery.Events.QueryByTags</c> and <c>AggregateByTags&lt;T&gt;</c>, which
    ///     <see cref="PolecatComplianceBatch" /> forwards to.
    /// </summary>
    public override bool SupportsBatchedTagQueries => true;

    /// <summary>
    ///     <c>Events.RegisterTagType&lt;TTag, TInner&gt;(unwrapper, tableSuffix)</c>, the trim and AOT safe registration.
    /// </summary>
    public override bool SupportsExplicitTagTypeRegistration => true;

    // ------------------------------------------------------------------ jasperfx#1472: the new event suites

    /// <summary>
    ///     False, a gap: Polecat has no public way to give an event type a stored name of your choosing (Marten's
    ///     <c>Events.MapEventType</c>). Every event type is stored under the name <c>EventGraph</c> derives from it.
    /// </summary>
    public override bool SupportsEventTypeAliases => false;

    /// <summary>
    ///     False, a gap: Polecat has no event skipping (Marten's <c>MarkEventsAsSkipped</c> and
    ///     <c>EnableEventSkippingInProjectionsOrSubscriptions</c>), so pc_events has no skipped flag to set.
    /// </summary>
    public override bool SupportsEventSkipping => false;

    // ------------------------------------------------------------------ jasperfx#1472: the extended event suites

    /// <summary>
    ///     <c>IQuerySession.SetHeader</c>, which every event the session appends afterwards carries when
    ///     <c>Events.EnableHeaders</c> is on.
    /// </summary>
    public override bool SupportsSessionHeaders => true;

    public override void SetSessionHeader(IDocumentSession session, string key, object value)
        => session.SetHeader(key, value);

    /// <summary>
    ///     False, a divergence: Polecat appends with QuickAppend only, which takes every event's timestamp from the
    ///     database (<c>SYSDATETIMEOFFSET()</c>), so a supplied <c>IEvent.Timestamp</c> is not kept.
    /// </summary>
    public override bool SupportsEventTimestampOverrides => false;

    /// <summary>
    ///     <c>QueryRawEventsAsync</c> runs the predicate through <c>QueryAllRawEvents().Where()</c>.
    /// </summary>
    public override bool SupportsRawEventPredicates => true;

    // ------------------------------------------------------------------ jasperfx#1488: database per tenant

    /// <summary>
    ///     <c>Advanced.QueryAcrossAllDatabasesAsync</c>, the overload that hands each query its database.
    /// </summary>
    public override bool SupportsQueryAcrossAllDatabases => true;

    public override Task<IReadOnlyList<T>> QueryAcrossAllDatabasesAsync<T>(
        Func<JasperFx.Events.Documents.IDocumentReadOperations, string, CancellationToken, Task<IReadOnlyList<T>>> query,
        int maxParallelism, string[]? tenantIds, CancellationToken token)
    {
        Func<IQuerySession, Polecat.Storage.PolecatDatabase, CancellationToken, Task<IReadOnlyList<T>>> adapted =
            (session, database, ct) => query(session, database.Identifier, ct);

        return tenantIds == null
            ? _store.Advanced.QueryAcrossAllDatabasesAsync(adapted, maxParallelism, token)
            : _store.Advanced.QueryAcrossAllDatabasesAsync(adapted, maxParallelism, token, tenantIds);
    }

    // ------------------------------------------------------------------ jasperfx#1469: failure categories

    /// <summary>
    ///     Both the event type name and the .NET type name go, so neither lookup can resolve the row.
    /// </summary>
    public override bool SupportsUnknownEventTypes => true;

    public override async Task MakeEventTypeUnknownAsync(long sequence)
    {
        await using var conn = new SqlConnection(_store.Options.ConnectionString);
        await conn.OpenAsync().ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            $"UPDATE {_store.Events.EventsTableName} SET type = 'compliance_unknown', dotnet_type = 'Compliance.Unknown, Compliance.Nowhere' WHERE seq_id = @seq;";
        cmd.Parameters.AddWithValue("@seq", sequence);
        var rows = await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
        if (rows != 1) throw new InvalidOperationException($"No event with sequence {sequence} to make unknown");
    }

    /// <summary>
    ///     <c>FetchForExclusiveWriting</c> and <c>AppendExclusive</c> lock the stream row, and a second session waiting
    ///     on it reports <c>StreamLockedException</c> when its one-second command timeout runs out.
    /// </summary>
    public override bool SupportsStreamLocking => true;

    public override IDocumentSession OpenSessionThatGivesUpOnLocksQuickly()
        => _store.LightweightSession(new SessionOptions { Timeout = 1 });

    // ------------------------------------------------------------------ jasperfx#1470 / #1482 / #1493: the daemon

    /// <summary>
    ///     Extended progression is on by default in Polecat 6, and the progression reads hydrate its telemetry and
    ///     failure columns.
    /// </summary>
    public override bool SupportsExtendedProgression => true;

    /// <summary>
    ///     The operation a projection batch queues for its progression: a MERGE for a first commit, from 0, and an
    ///     UPDATE guarded by the floor otherwise (<c>EventGraph.ProjectionBatchProgressOperation</c>).
    /// </summary>
    public override async Task CommitProjectionProgressAsync(ShardName shard, long floor, long ceiling,
        CancellationToken token)
    {
        await using var session = _store.LightweightSession();
        ((DocumentSessionBase)session).WorkTracker.Add(
            _store.Options.EventGraph.ProjectionBatchProgressOperation(shard.Identity, floor, ceiling));
        await session.SaveChangesAsync(token).ConfigureAwait(false);
    }

    public override bool SupportsHighWaterAdvance => true;

    public override async Task DeleteStreamEventRowsAsync(Guid streamId, CancellationToken token)
    {
        await using var conn = new SqlConnection(_store.Options.ConnectionString);
        await conn.OpenAsync(token).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"DELETE FROM {_store.Events.EventsTableName} WHERE stream_id = @id;";
        cmd.Parameters.AddWithValue("@id", streamId);
        await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
    }

    public override async Task WriteHighWaterMarkAsync(long mark, CancellationToken token)
    {
        await using var conn = new SqlConnection(_store.Options.ConnectionString);
        await conn.OpenAsync(token).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            MERGE {_store.Options.EventGraph.ProgressionTableName} AS target
            USING (SELECT @name AS name) AS source ON target.name = source.name
            WHEN MATCHED THEN UPDATE SET last_seq_id = @mark, last_updated = SYSDATETIMEOFFSET()
            WHEN NOT MATCHED THEN INSERT (name, last_seq_id, last_updated) VALUES (@name, @mark, SYSDATETIMEOFFSET());
            """;
        cmd.Parameters.AddWithValue("@name", ShardState.HighWaterMark);
        cmd.Parameters.AddWithValue("@mark", mark);
        await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
    }

    public override bool SupportsReadYourWrites => true;

    /// <summary>
    ///     Polecat builds a projection batch again through its daemon pipeline (<c>AddPolecatDaemonDefaults</c>) after a
    ///     failure on SQL Server's transient list, which includes a <see cref="TimeoutException" />.
    /// </summary>
    public override bool SupportsTransientBatchRetry => true;

    public override Exception CreateTransientBatchBuildException()
        => new TimeoutException("The compliance suite's transient failure");

    public override int DaemonBatchRetryAttempts => PolecatResiliencePipelineBuilderExtensions.DaemonRetryAttempts;

    /// <summary>
    ///     A real <see cref="SqlException" /> for a column that does not exist (error 207), which SQL Server raises and
    ///     the daemon must not retry. Raised by running the statement, because SqlClient constructs SqlException only
    ///     internally.
    /// </summary>
    public override bool SupportsPermanentDatabaseErrors => true;

    public override Exception CreatePermanentDatabaseException()
    {
        using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT no_such_column FROM sys.objects";
        try
        {
            cmd.ExecuteNonQuery();
        }
        catch (SqlException e)
        {
            return e;
        }

        throw new InvalidOperationException("Expected SQL Server to refuse a column that does not exist");
    }

    /// <summary>
    ///     <c>AddAsyncDaemon(Disabled)</c> and <c>AddAsyncDaemon(ExternallyManaged)</c> register no coordinator.
    /// </summary>
    public override bool SupportsCoordinatorHostDaemonModes => true;

    /// <summary>
    ///     Two HotCold hosts on one database elect one leader through <c>sp_getapplock</c>.
    /// </summary>
    public override bool SupportsHotColdCoordinatorHosts => true;

    /// <summary>
    ///     marten#5056's twin: a repeated <c>AddAsyncDaemon</c> registers one coordinator per store.
    /// </summary>
    public override bool SupportsRepeatedDaemonRegistration => true;

    /// <summary>
    ///     The ancillary store gets the suite's configuration, and the host opens sessions on it.
    /// </summary>
    public override bool SupportsAncillaryCoordinatorSessions => true;

    /// <summary>
    ///     The coordinator's health check restarts a paused shard.
    /// </summary>
    public override bool SupportsCoordinatorPausedShardRestart => true;

    /// <summary>
    ///     The registrar replays <c>ComplianceSubscription.StartsFromPresent</c> onto
    ///     <c>Options.SubscribeFromPresent()</c>.
    /// </summary>
    public override bool SupportsSubscriptionStartFromPresent => true;
}

/// <summary>#1250 / jasperfx#1468: the existing suites over <c>Events.UseTenantPartitionedEvents</c>.</summary>
public class PolecatTenantPartitionedComplianceFixture : PolecatComplianceFixture
{
    public override bool TenantPartitionedAxis => true;
}
