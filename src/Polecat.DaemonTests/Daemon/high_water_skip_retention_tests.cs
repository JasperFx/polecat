using System.Globalization;
using JasperFx;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Polecat.Events.Daemon;
using Polecat.Events.Schema;
using Polecat.Projections;

namespace Polecat.Tests.Daemon;

public sealed class HighWaterSkipRetentionDatabases : HighWaterDatabases;

/// <summary>
///     #1226 (marten#6312): the rows of pc_high_water_skips and pc_high_water_late_events are kept for
///     <c>Projections.HighWaterSkipRetention</c>, and then the owner of the database deletes them.
/// </summary>
public class high_water_skip_retention_tests(HighWaterSkipRetentionDatabases databases)
    : HighWaterLockingContext(databases), IClassFixture<HighWaterSkipRetentionDatabases>
{
    private Task<DocumentStore> storeAsync(bool lateEventDetection, Action<StoreOptions>? configure = null)
        => CreateStoreAsync(DatabaseLocking.ReadCommittedSnapshot, opts =>
        {
            opts.Projections.EnableLateEventDetection = lateEventDetection;
            opts.Projections.Snapshot<TickTotal>(SnapshotLifecycle.Async);
            configure?.Invoke(opts);
        });

    private static string ago(double days) =>
        $"DATEADD(minute, -{(days * 24 * 60).ToString("0", CultureInfo.InvariantCulture)}, SYSDATETIMEOFFSET())";

    // A skip of the store-global mark over (ending - 10, ending], recorded `recordedDaysAgo` days ago and closed
    // `closedDaysAgo` days ago, or still open
    private Task skip(long ending, double recordedDaysAgo, double? closedDaysAgo) => ExecuteAsync(ConnectionString, $"""
        INSERT INTO dbo.{HighWaterSkipsTable.TableName} (ending_sequence, tenant_id, starting_sequence, reason, gaps, [timestamp], closed_at)
        VALUES ({ending}, '', {ending - 10}, 'LiveTransaction', '[[{ending - 5},{ending - 5}]]', {ago(recordedDaysAgo)},
                {(closedDaysAgo == null ? "NULL" : ago(closedDaysAgo.Value))});
        """);

    private Task lateEvent(long sequence, double detectedDaysAgo, string repaired) => ExecuteAsync(ConnectionString, $"""
        INSERT INTO dbo.{HighWaterLateEventsTable.TableName} (seq_id, tenant_id, stream_id, event_type, skip_starting_sequence, skip_ending_sequence, skip_reason, detected_at, repaired_projections)
        VALUES ({sequence}, '{StorageConstants.DefaultTenantId}', '{Guid.NewGuid()}', 'tick', {sequence - 5}, {sequence + 5}, 'LiveTransaction', {ago(detectedDaysAgo)}, N'{repaired}');
        """);

    private Task<long> skipExists(long ending) =>
        scalarAsync($"SELECT COUNT(*) FROM dbo.{HighWaterSkipsTable.TableName} WHERE ending_sequence = {ending}");

    private Task<long> lateEventExists(long sequence) =>
        scalarAsync($"SELECT COUNT(*) FROM dbo.{HighWaterLateEventsTable.TableName} WHERE seq_id = {sequence}");

    // The store's only async single-stream projection, as recorded when it has taken a late event in
    private static string repairedByTheProjection => $"[\"{typeof(TickTotal).DeclaringType!.Name}.{nameof(TickTotal)}\"]";

    private static LateEventRecovery recoveryWithoutDaemon(DocumentStore store) =>
        new(store, store.Database, NullLogger.Instance);

    [Fact]
    public void the_default_retention_is_seven_days_and_must_be_positive()
    {
        var options = new StoreOptions();
        options.Projections.HighWaterSkipRetention.ShouldBe(TimeSpan.FromDays(7));

        Should.Throw<ArgumentOutOfRangeException>(() => options.Projections.HighWaterSkipRetention = TimeSpan.Zero);
        Should.Throw<ArgumentOutOfRangeException>(() => options.Projections.HighWaterSkipRetention = TimeSpan.FromDays(-1));

        options.Projections.HighWaterSkipRetention = null;
        options.Projections.HighWaterSkipRetention.ShouldBeNull();
    }

    [Fact]
    public async Task with_detection_on_only_skips_closed_past_the_retention_are_deleted()
    {
        var store = await storeAsync(lateEventDetection: true);

        await skip(100, recordedDaysAgo: 10, closedDaysAgo: 9);
        await skip(200, recordedDaysAgo: 3, closedDaysAgo: 2);

        // Never deleted while open with detection on: the probe and the compaction guard still need it
        await skip(300, recordedDaysAgo: 30, closedDaysAgo: null);

        var purged = await recoveryWithoutDaemon(store).PurgeAsync(Ct);
        purged.Skips.ShouldBe(1);

        (await skipExists(100)).ShouldBe(0);
        (await skipExists(200)).ShouldBe(1);
        (await skipExists(300)).ShouldBe(1);
    }

    [Fact]
    public async Task with_detection_off_skips_recorded_past_the_retention_are_deleted_open_or_closed()
    {
        // Nothing closes a skip or reads an open one with detection off, which is the default
        var store = await storeAsync(lateEventDetection: false);

        await skip(100, recordedDaysAgo: 10, closedDaysAgo: null);
        await skip(200, recordedDaysAgo: 2, closedDaysAgo: null);
        await skip(300, recordedDaysAgo: 10, closedDaysAgo: 9);

        var purged = await recoveryWithoutDaemon(store).PurgeAsync(Ct);
        purged.Skips.ShouldBe(2);

        (await skipExists(100)).ShouldBe(0);
        (await skipExists(200)).ShouldBe(1);
        (await skipExists(300)).ShouldBe(0);
    }

    [Fact]
    public async Task late_events_are_deleted_past_the_retention_once_repaired_and_no_open_skip_covers_them()
    {
        var store = await storeAsync(lateEventDetection: true);

        // Old and repaired by the store's only async single-stream projection
        await lateEvent(1005, detectedDaysAgo: 10, repaired: repairedByTheProjection);

        // Old, but TickTotal has not taken it in yet
        await lateEvent(2005, detectedDaysAgo: 10, repaired: "[]");

        // Repaired, but not old enough
        await lateEvent(3005, detectedDaysAgo: 2, repaired: repairedByTheProjection);

        // Old and repaired, but an open skip still covers it, so the probe would find and report it again
        await skip(4010, recordedDaysAgo: 0.01, closedDaysAgo: null);
        await lateEvent(4005, detectedDaysAgo: 10, repaired: repairedByTheProjection);

        var purged = await recoveryWithoutDaemon(store).PurgeAsync(Ct);
        purged.LateEvents.ShouldBe(1);

        (await lateEventExists(1005)).ShouldBe(0);
        (await lateEventExists(2005)).ShouldBe(1);
        (await lateEventExists(3005)).ShouldBe(1);
        (await lateEventExists(4005)).ShouldBe(1);
    }

    [Fact]
    public async Task the_retention_is_configurable_but_never_shorter_than_the_detection_window()
    {
        var store = await storeAsync(lateEventDetection: true, opts =>
        {
            opts.Projections.LateEventDetectionWindow = TimeSpan.FromDays(3);
            opts.Projections.HighWaterSkipRetention = TimeSpan.FromHours(1);
        });

        LateEventRecovery.EffectiveRetention(store.Options.EventGraph).ShouldBe(TimeSpan.FromDays(3));

        await skip(100, recordedDaysAgo: 10, closedDaysAgo: 4);
        await skip(200, recordedDaysAgo: 3, closedDaysAgo: 2);

        await recoveryWithoutDaemon(store).PurgeAsync(Ct);

        (await skipExists(100)).ShouldBe(0);
        (await skipExists(200)).ShouldBe(1);
    }

    [Fact]
    public async Task a_null_retention_keeps_every_row()
    {
        var store = await storeAsync(lateEventDetection: false,
            opts => opts.Projections.HighWaterSkipRetention = null);

        await skip(100, recordedDaysAgo: 400, closedDaysAgo: 399);
        await lateEvent(1005, detectedDaysAgo: 400, repaired: repairedByTheProjection);

        (await recoveryWithoutDaemon(store).PurgeAsync(Ct)).ShouldBe((0, 0));

        (await skipExists(100)).ShouldBe(1);
        (await lateEventExists(1005)).ShouldBe(1);
    }

    [Fact]
    public async Task a_detector_without_a_daemon_never_purges_from_the_poll()
    {
        var store = await storeAsync(lateEventDetection: false);
        await skip(100, recordedDaysAgo: 10, closedDaysAgo: null);

        var recovery = recoveryWithoutDaemon(store);
        recovery.PurgeInterval = TimeSpan.FromMilliseconds(10);

        for (var i = 0; i < 5; i++)
        {
            await recovery.PurgeIfDueAsync(Ct);
            await Task.Delay(20, Ct);
        }

        recovery.Purges.ShouldBe(0);
        (await skipExists(100)).ShouldBe(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task the_node_running_the_lead_shard_purges_on_its_high_water_poll(bool lateEventDetection)
    {
        var store = await storeAsync(lateEventDetection);

        await skip(100, recordedDaysAgo: 10, closedDaysAgo: 9);
        await lateEvent(1005, detectedDaysAgo: 10, repaired: repairedByTheProjection);

        var daemon = (PolecatProjectionDaemon)await store.BuildProjectionDaemonAsync(logger: NullLogger.Instance);
        using var _ = daemon;
        daemon.LateEvents.ShouldNotBeNull().PurgeInterval = TimeSpan.FromMilliseconds(100);
        await daemon.StartAllAsync();
        try
        {
            var deadline = DateTimeOffset.UtcNow.AddSeconds(30);
            while (await skipExists(100) > 0 || await lateEventExists(1005) > 0)
            {
                if (DateTimeOffset.UtcNow > deadline)
                {
                    throw new TimeoutException("The owner never purged the rows past the retention");
                }

                await Task.Delay(100, Ct);
            }

            daemon.LateEvents.IsOwner().ShouldBeTrue();
            daemon.LateEvents.Purges.ShouldBeGreaterThan(0);
        }
        finally
        {
            await daemon.StopAllAsync();
        }
    }

    [Fact]
    public async Task the_first_owner_poll_purges_after_startup_polls_ran_before_any_shard_was_running()
    {
        // #1264 (marten#6409): StartAllAsync polls high water before any shard is Running, so IsOwner() is false then.
        // The purge interval stays at its default hour, so a first purge that was skipped cannot hide behind a short one.
        var store = await storeAsync(lateEventDetection: false);
        await skip(100, recordedDaysAgo: 10, closedDaysAgo: null);

        var daemon = (PolecatProjectionDaemon)await store.BuildProjectionDaemonAsync(logger: NullLogger.Instance);
        using var _ = daemon;
        daemon.LateEvents.ShouldNotBeNull().PurgeInterval.ShouldBe(TimeSpan.FromHours(1));

        daemon.LateEvents.IsOwner().ShouldBeFalse();
        await daemon.LateEvents.PurgeIfDueAsync(Ct);
        daemon.LateEvents.Purges.ShouldBe(0);
        (await skipExists(100)).ShouldBe(1);

        await daemon.StartAllAsync();
        try
        {
            var deadline = DateTimeOffset.UtcNow.AddSeconds(30);
            while (!daemon.LateEvents.IsOwner() || await skipExists(100) > 0)
            {
                if (DateTimeOffset.UtcNow > deadline)
                {
                    throw new TimeoutException(
                        "The owner never purged the skip past the retention after taking the lead shard");
                }

                await Task.Delay(100, Ct);
            }

            daemon.LateEvents.Purges.ShouldBeGreaterThan(0);
        }
        finally
        {
            await daemon.StopAllAsync();
        }
    }

    [Fact]
    public async Task a_poll_before_ownership_does_not_use_up_the_first_owner_purge()
    {
        // #1264 (marten#6409): a poll while this node is not yet the owner must not claim the first owner purge
        var store = await storeAsync(lateEventDetection: false);
        await skip(100, recordedDaysAgo: 10, closedDaysAgo: null);

        var daemon = (PolecatProjectionDaemon)await store.BuildProjectionDaemonAsync(logger: NullLogger.Instance);
        using var _ = daemon;
        daemon.LateEvents.ShouldNotBeNull().PurgeInterval = TimeSpan.FromHours(1);

        await daemon.LateEvents.PurgeIfDueAsync(Ct);
        daemon.LateEvents.IsOwner().ShouldBeFalse();
        daemon.LateEvents.Purges.ShouldBe(0);

        var lead = LateEventRecovery.LeadShard(store.Options.EventGraph).ShouldNotBeNull();
        await daemon.StartAgentAsync(lead.Identity, Ct);
        try
        {
            daemon.LateEvents.IsOwner().ShouldBeTrue();

            await daemon.LateEvents.PurgeIfDueAsync(Ct);

            daemon.LateEvents.Purges.ShouldBe(1);
            (await skipExists(100)).ShouldBe(0);
        }
        finally
        {
            await daemon.StopAllAsync();
        }
    }

    private async Task<long> scalarAsync(string sql)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(Ct) ?? 0L);
    }
}
