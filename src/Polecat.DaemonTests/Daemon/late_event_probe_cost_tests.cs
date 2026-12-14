using System.Xml.Linq;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Polecat.Events.Daemon;
using Polecat.Events.Schema;
using Polecat.Projections;

namespace Polecat.Tests.Daemon;

public sealed class LateEventProbeCostDatabases : HighWaterDatabases;

/// <summary>
///     #1226 (marten#6306 / #6307 / #6309): late event detection is off by default, and when it is on, a probe only
///     reads pc_events when an open skip still has gaps, seeks it once per gap, runs only on the node that owns the
///     database, and is spread over the probe interval across databases.
/// </summary>
public class late_event_probe_cost_tests(LateEventProbeCostDatabases databases)
    : HighWaterLockingContext(databases), IClassFixture<LateEventProbeCostDatabases>
{
    private const DatabaseLocking Locking = DatabaseLocking.ReadCommittedSnapshot;

    private readonly LateEventLogs _logs = new();

    public class TickTally
    {
        public Guid Id { get; set; }
        public int Count { get; set; }
        public void Apply(Tick _) => Count++;
    }

    private Task<DocumentStore> storeAsync(Action<StoreOptions>? configure = null) => CreateStoreAsync(Locking, opts =>
    {
        opts.DaemonSettings.StaleSequenceThreshold = TimeSpan.FromMilliseconds(100);
        configure?.Invoke(opts);
    });

    private static string TickAlias(DocumentStore store) => store.Options.EventGraph.EventMappingFor(typeof(Tick)).EventTypeName;

    [Fact]
    public async Task late_event_detection_is_off_by_default_and_skips_are_still_recorded()
    {
        // No opt-in: the default
        var store = await storeAsync(opts =>
        {
            opts.DaemonSettings.StaleSequenceThreshold = TimeSpan.FromMilliseconds(250);
            opts.Projections.SkipStaleGapsDespiteLiveTransactionsAfter = TimeSpan.FromSeconds(1);
            opts.Projections.LateEventProbeInterval = TimeSpan.FromMilliseconds(100);
            opts.Projections.Snapshot<TickTotal>(SnapshotLifecycle.Async);
        });
        var streams = await StartStreamsAsync(store, 2); // seq 1, 2

        var daemon = (PolecatProjectionDaemon)await store.BuildProjectionDaemonAsync(logger: _logs);
        using var _ = daemon;
        await daemon.StartAllAsync();
        await store.Database.WaitForNonStaleProjectionDataAsync(TimeSpan.FromSeconds(30));

        await using (var slow = await InFlightAppend.StartAsync(store, streams[0])) // seq 3, held open
        {
            await AppendAsync(store, streams[1]); // seq 4

            await waitForAsync(async () => await scalarAsync(
                    $"SELECT COUNT(*) FROM dbo.{HighWaterSkipsTable.TableName} WHERE tenant_id = '' AND ending_sequence = 4") == 1,
                "the skip was never recorded");

            await slow.CommitAsync();
        }

        // The skip is recorded with its gap, as before
        (await scalarStringAsync($"SELECT gaps FROM dbo.{HighWaterSkipsTable.TableName} WHERE ending_sequence = 4"))
            .ShouldBe("[[3,3]]");

        // Many polls later, nothing probed: no late event, and the skip stays open
        await Task.Delay(TimeSpan.FromSeconds(1.5), Ct);

        (await scalarAsync($"SELECT COUNT(*) FROM dbo.{HighWaterLateEventsTable.TableName}")).ShouldBe(0);
        (await scalarAsync($"SELECT COUNT(*) FROM dbo.{HighWaterSkipsTable.TableName} WHERE closed_at IS NULL")).ShouldBe(1);
        daemon.LateEvents.ShouldNotBeNull().OwnerProbes.ShouldBe(0);
        daemon.LateEvents.NextProbeAt.ShouldBeNull();

        await daemon.StopAllAsync();
    }

    [Fact]
    public async Task with_no_open_skip_holding_gaps_recording_reads_neither_the_skips_gaps_nor_pc_events()
    {
        var store = await storeAsync(opts => opts.Projections.EnableLateEventDetection = true);
        await StartStreamsAsync(store, 3);

        // A closed skip with gaps, and an open one without
        await ExecuteAsync(ConnectionString, $"""
            INSERT INTO dbo.{HighWaterSkipsTable.TableName} (ending_sequence, tenant_id, starting_sequence, reason, gaps, closed_at)
            VALUES (2, '', 0, 'LiveTransaction', '[[1,1]]', SYSDATETIMEOFFSET()),
                   (3, '', 2, 'LiveTransaction', '[]', NULL);
            """);

        var tables = await tablesReadByAsync(LateEventRecovery.RecordLateEventsSql(store.Options.EventGraph));

        tables.ShouldContain(HighWaterSkipsTable.TableName); // the pre-check
        tables.ShouldNotContain("pc_events");
        tables.ShouldNotContain(HighWaterLateEventsTable.TableName);

        // With an open skip that has a gap, the same statement does read pc_events
        await ExecuteAsync(ConnectionString,
            $"UPDATE dbo.{HighWaterSkipsTable.TableName} SET gaps = '[[3,3]]' WHERE ending_sequence = 3;");
        (await tablesReadByAsync(LateEventRecovery.RecordLateEventsSql(store.Options.EventGraph)))
            .ShouldContain("pc_events");
    }

    [Fact]
    public async Task with_no_open_skip_holding_gaps_the_probe_still_closes_skips_and_hands_out_repairs()
    {
        var store = await storeAsync(opts =>
        {
            opts.Projections.EnableLateEventDetection = true;
            opts.Projections.Snapshot<TickTotal>(SnapshotLifecycle.Async);
        });
        var streams = await StartStreamsAsync(store, 1);

        // An open skip with nothing left to check, and a late event TickTotal has not taken in yet
        await ExecuteAsync(ConnectionString, $"""
            INSERT INTO dbo.{HighWaterSkipsTable.TableName} (ending_sequence, tenant_id, starting_sequence, reason, gaps)
            VALUES (5, '', 3, 'LiveTransaction', '[]');
            INSERT INTO dbo.{HighWaterLateEventsTable.TableName} (seq_id, tenant_id, stream_id, event_type, skip_starting_sequence, skip_ending_sequence, skip_reason)
            VALUES (1, '{StorageConstants.DefaultTenantId}', '{streams[0]}', '{TickAlias(store)}', 0, 2, 'LiveTransaction');
            """);

        var recovery = new LateEventRecovery(store, store.Database, _logs);
        await recovery.ProbeAsync(Ct);
        await recovery.Repairs;

        (await scalarAsync($"SELECT COUNT(*) FROM dbo.{HighWaterSkipsTable.TableName} WHERE closed_at IS NULL")).ShouldBe(0);

        // Handed out: no daemon runs the shard in this process, so it is left for the node that does
        var projection = store.Options.Projections.All.Single().Name;
        _logs.Messages.ShouldContain(x => x.Level == LogLevel.Debug
                                          && x.Message.StartsWith($"No daemon in this process runs projection {projection} "));
    }

    [Fact]
    public async Task only_the_node_running_the_lead_shard_records_late_events()
    {
        using var metrics = new LateEventMetrics();

        var store = await storeAsync(opts =>
        {
            opts.Projections.EnableLateEventDetection = true;

            // Never due on the poll during this test, so only the calls below probe
            opts.Projections.LateEventProbeInterval = TimeSpan.FromDays(1);
            opts.Projections.Snapshot<TickTotal>(SnapshotLifecycle.Async);
            opts.Projections.Snapshot<TickTally>(SnapshotLifecycle.Async);
        });

        // The lead shard is the first by identity
        var shards = store.Options.Projections.AllShards().Select(x => x.Name.Identity).Order(StringComparer.Ordinal).ToArray();
        shards.Length.ShouldBe(2);
        LateEventRecovery.LeadShard(store.Options.EventGraph).ShouldNotBeNull().Identity.ShouldBe(shards[0]);

        var streams = await StartStreamsAsync(store, 2); // seq 1, 2
        await insertCommittedEventAsync(store, 3, streams[0]);
        await ExecuteAsync(ConnectionString, $"""
            INSERT INTO dbo.{HighWaterSkipsTable.TableName} (ending_sequence, tenant_id, starting_sequence, reason, gaps)
            VALUES (4, '', 2, 'LiveTransaction', '[[3,3]]');
            """);

        var owner = (PolecatProjectionDaemon)await store.BuildProjectionDaemonAsync(logger: _logs);
        var other = (PolecatProjectionDaemon)await store.BuildProjectionDaemonAsync(logger: _logs);
        using var _ = owner;
        using var __ = other;

        await owner.StartAgentAsync(shards[0], Ct);
        await other.StartAgentAsync(shards[1], Ct);

        owner.LateEvents.ShouldNotBeNull().IsOwner().ShouldBeTrue();
        other.LateEvents.ShouldNotBeNull().IsOwner().ShouldBeFalse();

        // The other node runs an async single-stream projection, so it reads the repairs it owes, and records nothing
        (await other.LateEvents.ProbeAsNodeAsync(Ct)).ShouldBe(LateEventProbeRole.RepairsOnly);
        (await scalarAsync($"SELECT COUNT(*) FROM dbo.{HighWaterLateEventsTable.TableName}")).ShouldBe(0);

        (await owner.LateEvents.ProbeAsNodeAsync(Ct)).ShouldBe(LateEventProbeRole.Owner);
        (await scalarAsync($"SELECT COUNT(*) FROM dbo.{HighWaterLateEventsTable.TableName} WHERE seq_id = 3")).ShouldBe(1);

        owner.LateEvents.OwnerProbes.ShouldBe(1);
        other.LateEvents.OwnerProbes.ShouldBe(0);
        other.LateEvents.RepairOnlyProbes.ShouldBe(1);
        metrics.Recorded.Count(x => x.EventType == TickAlias(store)).ShouldBe(1);

        await owner.StopAllAsync();
        await other.StopAllAsync();
    }

    [Fact]
    public void each_database_probes_at_its_own_place_in_the_interval()
    {
        var interval = TimeSpan.FromSeconds(10);
        var now = new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero);

        var slots = Enumerable.Range(0, 200)
            .Select(i => LateEventRecovery.NextProbeAfter(now, interval, $"tenant{i}:dbo"))
            .ToList();

        // Every slot is within the next interval
        slots.ShouldAllBe(x => x > now && x <= now + interval);

        // Spread over every tenth of the interval, rather than all on one slot
        slots.Select(x => (int)((x - now).Ticks * 10 / interval.Ticks)).Distinct().Count().ShouldBe(10);

        // A database keeps its slot: the next one is exactly an interval later
        foreach (var i in new[] { 0, 7, 199 })
        {
            var first = LateEventRecovery.NextProbeAfter(now, interval, $"tenant{i}:dbo");
            LateEventRecovery.NextProbeAfter(first, interval, $"tenant{i}:dbo").ShouldBe(first + interval);
        }
    }

    [Fact]
    public async Task open_skips_are_found_through_a_filtered_index()
    {
        var store = await storeAsync();

        (await scalarStringAsync($"""
                SELECT i.filter_definition FROM sys.indexes i
                WHERE i.object_id = OBJECT_ID('dbo.{HighWaterSkipsTable.TableName}')
                  AND i.name = '{HighWaterSkipsTable.OpenSkipsIndexName}' AND i.has_filter = 1
                """))
            .ShouldBe("([closed_at] IS NULL)");

        // Declared the way SQL Server stores it, so the schema compares clean
        await store.Database.AssertDatabaseMatchesConfigurationAsync(Ct);
    }

    // The tables a statement read, from SET STATISTICS IO
    private async Task<IReadOnlyList<string>> tablesReadByAsync(string sql)
    {
        var tables = new List<string>();

        await using var conn = new SqlConnection(ConnectionString);
        conn.InfoMessage += (_, e) =>
        {
            foreach (SqlError error in e.Errors)
            {
                var message = error.Message;
                if (!message.StartsWith("Table '")) continue;
                tables.Add(message.Substring(7, message.IndexOf('\'', 7) - 7));
            }
        };
        await conn.OpenAsync(Ct);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SET STATISTICS IO ON;\n" + sql;
        await using (var reader = await cmd.ExecuteReaderAsync(Ct))
        {
            do
            {
                while (await reader.ReadAsync(Ct)) { }
            } while (await reader.NextResultAsync(Ct));
        }

        return tables;
    }

    private Task insertCommittedEventAsync(DocumentStore store, long sequence, Guid stream) => ExecuteAsync(
        ConnectionString, $"""
            SET IDENTITY_INSERT dbo.pc_events ON;
            INSERT INTO dbo.pc_events (seq_id, id, stream_id, version, data, type, tenant_id)
            VALUES ({sequence}, NEWID(), '{stream}', 99, '{"{}"}', '{TickAlias(store)}', '{StorageConstants.DefaultTenantId}');
            SET IDENTITY_INSERT dbo.pc_events OFF;
            """);

    private async Task<long> scalarAsync(string sql)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(Ct) ?? 0L);
    }

    private async Task<string?> scalarStringAsync(string sql)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return await cmd.ExecuteScalarAsync(Ct) as string;
    }

    private static async Task waitForAsync(Func<Task<bool>> condition, string failure)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await condition()) return;
            await Task.Delay(100, Ct);
        }

        throw new ShouldAssertException(failure);
    }
}

public sealed class LateEventProbePartitionedDatabases : HighWaterDatabases;

/// <summary>
///     #1226 (marten#6306): under per-tenant partitioned events the tenant match is an equality SQL Server can hash
///     on, so without FORCESEEK the probe read each affected tenant's whole partition. It seeks per gap.
/// </summary>
public class late_event_probe_under_per_tenant_partitioning(LateEventProbePartitionedDatabases databases)
    : HighWaterLockingContext(databases), IClassFixture<LateEventProbePartitionedDatabases>
{
    [Fact]
    public async Task the_probe_seeks_pc_events_per_gap_under_per_tenant_partitioning()
    {
        var store = await CreateStoreAsync(DatabaseLocking.ReadCommittedSnapshot, opts =>
        {
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.EventGraph.UseTenantPartitionedEvents = true;
            opts.Projections.EnableLateEventDetection = true;
        });

        string[] tenants = ["blue", "green", "red"];
        foreach (var tenant in tenants)
        {
            await using var session = store.LightweightSession(new SessionOptions { TenantId = tenant });
            for (var i = 0; i < 200; i++) session.Events.StartStream(Guid.NewGuid(), new Tick());
            await session.SaveChangesAsync(Ct);
        }

        // An open skip of green's mark with green's seq 5 in its gap. Every tenant has a seq 5.
        await ExecuteAsync(ConnectionString, $"""
            INSERT INTO dbo.{HighWaterSkipsTable.TableName} (ending_sequence, tenant_id, starting_sequence, reason, gaps)
            VALUES (6, 'green', 4, 'LiveTransaction', '[[5,5]]');
            """);

        var accesses = await pcEventsAccessesAsync(LateEventRecovery.RecordLateEventsSql(store.Options.EventGraph));

        accesses.ShouldNotBeEmpty();
        accesses.ShouldAllBe(op => op.Contains("Seek"), $"pc_events was read by {string.Join(", ", accesses)}");

        (await scalarStringAsync(
                $"SELECT STRING_AGG(CONCAT(tenant_id, ':', seq_id), ',') FROM dbo.{HighWaterLateEventsTable.TableName}"))
            .ShouldBe("green:5");
    }

    // The physical operators that read pc_events in the actual plans of a statement
    private async Task<IReadOnlyList<string>> pcEventsAccessesAsync(string sql)
    {
        var plans = new List<string>();

        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(Ct);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SET STATISTICS XML ON;\n" + sql;
        await using (var reader = await cmd.ExecuteReaderAsync(Ct))
        {
            do
            {
                var isPlan = reader.FieldCount == 1 && reader.GetName(0).Contains("Showplan");
                while (await reader.ReadAsync(Ct))
                {
                    if (isPlan) plans.Add(reader.GetString(0));
                }
            } while (await reader.NextResultAsync(Ct));
        }

        XNamespace ns = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";
        return plans
            .SelectMany(xml => XDocument.Parse(xml).Descendants(ns + "RelOp"))
            .Where(op => op.Elements()
                .Where(x => x.Name != ns + "OutputList" && x.Name != ns + "RunTimeInformation"
                                                        && x.Name != ns + "MemoryFractions")
                .SelectMany(x => x.Elements(ns + "Object"))
                .Any(o => (string?)o.Attribute("Table") == "[pc_events]"))
            .Select(op => (string)op.Attribute("PhysicalOp")!)
            .ToList();
    }

    private async Task<string?> scalarStringAsync(string sql)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return await cmd.ExecuteScalarAsync(Ct) as string;
    }
}
