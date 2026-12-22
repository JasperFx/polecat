using System.Buffers;
using System.Data;
using System.Text;
using System.Text.Json;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Polecat.Events.Schema;
using Polecat.Internal;
using Polecat.Storage;

namespace Polecat.Events.Daemon;

/// <summary>
///     #1054 (marten#6007): a skip of the high water mark is provisional for
///     <see cref="Projections.PolecatProjectionOptions.LateEventDetectionWindow" />. Every skip records the sequence
///     numbers inside its range that had no committed event at the time (<c>pc_high_water_skips.gaps</c>). This
///     checks those numbers on the high water poll, at most once per
///     <see cref="Projections.PolecatProjectionOptions.LateEventProbeInterval" />, and for each event that has since
///     committed in one of them:
///     <list type="bullet">
///         <item>records it in <c>pc_high_water_late_events</c> (exactly once, whichever node finds it first),</item>
///         <item>counts it in the <c>polecat.daemon.late_events</c> metric and logs a warning, or an error when the
///         range was skipped by proof that nothing could fill it, because that is a bug in high water detection,</item>
///         <item>and rebuilds the event's stream in every async single-stream projection that handles it, through the
///         per-identity rebuild of the shard running in this process (#1060).</item>
///     </list>
///     Other projections and subscriptions are not repaired: they cannot safely take an event out of order.
/// </summary>
/// <remarks>
///     #1226 (marten#6309): late event detection is off by default
///     (<see cref="Projections.PolecatProjectionOptions.EnableLateEventDetection" />), and when it is on, what a probe
///     costs is bounded three ways.
///     <list type="bullet">
///         <item>Only the owner records and closes. The owner is the node whose daemon runs the database's lead shard,
///         the first of the store's async shards by identity, for any tenant. Every other node only reads the repairs
///         it owes, when it runs one of the async single-stream projections that can owe one, because only the node
///         running a shard can rebuild inside it.</item>
///         <item>Recording only reads <c>pc_events</c> when an open skip still has gaps to check, and then seeks it once
///         per gap (<c>FORCESEEK</c>), so an idle database costs the two small statements that close skips and read
///         repairs, and a tenant-partitioned one never scans a tenant's partition.</item>
///         <item>Each database probes at its own offset within the interval, hashed from its identifier, so a node that
///         owns many databases does not probe them all at once.</item>
///     </list>
///     #1226 (marten#6312): the owner also purges the rows past
///     <see cref="Projections.PolecatProjectionOptions.HighWaterSkipRetention" />, whether detection is on or off.
/// </remarks>
internal sealed class LateEventRecovery
{
    private const int PendingRepairBatchSize = 500;

    // Locked reads of committed rows only, never waiting for a writer, as the detector reads them (#833). An
    // append still in flight inside a gap is not late yet. #1226: FORCESEEK makes the read one seek per gap. Without
    // it, under per-tenant partitioned events the tenant match is an equality SQL Server hash-joins on, with the
    // seq_id range only a residual, which reads each affected tenant's whole partition. seq_id leads pc_events'
    // clustered key in every layout, so a seek plan always exists.
    private const string CommittedRowsBySeek = "WITH (FORCESEEK, READCOMMITTEDLOCK, READPAST, ROWLOCK)";

    private readonly DocumentStore _store;
    private readonly PolecatDatabase _database;
    private readonly EventGraph _events;
    private readonly ILogger _logger;
    private readonly object _repairLock = new();

    private long _nextProbeTicks;
    private Task _repairs = Task.CompletedTask;
    private PolecatProjectionDaemon? _daemon;

    private int _ownerProbes;
    private int _repairOnlyProbes;

    private long _nextPurgeTicks;
    private int _purges;

    public LateEventRecovery(DocumentStore store, PolecatDatabase database, ILogger logger)
    {
        _store = store;
        _database = database;
        _events = store.Events;
        _logger = logger;
    }

    /// <summary>The repair pass started by the last probe, for tests.</summary>
    internal Task Repairs
    {
        get
        {
            lock (_repairLock) return _repairs;
        }
    }

    /// <summary>
    ///     #1226: the daemon this recovery's high water detector polls for. Without one (a detector built for a
    ///     one-off operation) the poll never probes or purges.
    /// </summary>
    internal void AttachDaemon(PolecatProjectionDaemon daemon) => _daemon = daemon;

    /// <summary>#1226: how many due probes ran as the owner, recording late events and closing skips.</summary>
    internal int OwnerProbes => Volatile.Read(ref _ownerProbes);

    /// <summary>#1226: how many due probes only read the repairs this node owes, because another node owns the database.</summary>
    internal int RepairOnlyProbes => Volatile.Read(ref _repairOnlyProbes);

    /// <summary>#1226: when the next probe is due, or null before the first poll.</summary>
    internal DateTimeOffset? NextProbeAt
    {
        get
        {
            var ticks = Interlocked.Read(ref _nextProbeTicks);
            return ticks == 0 ? null : new DateTimeOffset(ticks, TimeSpan.Zero);
        }
    }

    /// <summary>#1226 (marten#6312): how many retention purges this node ran as the owner.</summary>
    internal int Purges => Volatile.Read(ref _purges);

    /// <summary>
    ///     #1226 (marten#6312): how often the owner purges the skips and late events past
    ///     <see cref="Projections.PolecatProjectionOptions.HighWaterSkipRetention" />. Settable for tests.
    /// </summary>
    internal TimeSpan PurgeInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    ///     Called on every high water poll. Costs a flag check while late event detection is off, and a clock read
    ///     unless a probe is due.
    /// </summary>
    public async Task ProbeIfDueAsync(CancellationToken token)
    {
        if (!_events.EnableLateEventDetection) return;

        var interval = _events.LateEventProbeInterval;
        var now = DateTimeOffset.UtcNow;
        var due = Interlocked.Read(ref _nextProbeTicks);

        // The first poll only finds this database's place in the interval
        if (due == 0)
        {
            Interlocked.CompareExchange(ref _nextProbeTicks, NextProbeAfter(now, interval, probeKey).UtcTicks, 0);
            return;
        }

        if (now.UtcTicks < due) return;

        var next = NextProbeAfter(now, interval, probeKey).UtcTicks;
        if (Interlocked.CompareExchange(ref _nextProbeTicks, next, due) != due) return;

        try
        {
            await ProbeAsNodeAsync(token).ConfigureAwait(false);
        }
        catch (SqlException e) when (e.Number is 1205 or 2601 or 2627 && !token.IsCancellationRequested)
        {
            // Another node's probe got to the same late event first. The next probe sees its row.
            _logger.LogDebug(e, "Checking the skipped high water ranges of database {Database} lost a race with another node",
                _database.Identifier);
        }
        catch (Exception e) when (!token.IsCancellationRequested)
        {
            // Never fail a high water poll over this
            _logger.LogError(e, "Unable to check the skipped high water ranges of database {Database} for late events",
                _database.Identifier);
        }
    }

    /// <summary>
    ///     #1226: what this node's part in a due probe is: the whole probe on the owner, the repairs it owes on a node
    ///     that runs one of the async single-stream projections, nothing otherwise.
    /// </summary>
    internal async Task<LateEventProbeRole> ProbeAsNodeAsync(CancellationToken token)
    {
        if (IsOwner())
        {
            Interlocked.Increment(ref _ownerProbes);
            await probeAsync(true, token).ConfigureAwait(false);
            return LateEventProbeRole.Owner;
        }

        if (runsRepairableShard())
        {
            Interlocked.Increment(ref _repairOnlyProbes);
            await probeAsync(false, token).ConfigureAwait(false);
            return LateEventProbeRole.RepairsOnly;
        }

        return LateEventProbeRole.None;
    }

    /// <summary>
    ///     #1226: true when the daemon this recovery belongs to runs the database's lead shard, for any tenant.
    /// </summary>
    internal bool IsOwner()
    {
        var daemon = _daemon;
        if (daemon == null) return false;

        var lead = LeadShard(_events);
        if (lead == null) return false;

        return daemon.CurrentAgents().Any(agent => agent.Status == AgentStatus.Running
                                                   && agent.Name.Name == lead.Name
                                                   && agent.Name.ShardKey == lead.ShardKey
                                                   && agent.Name.Version == lead.Version);
    }

    /// <summary>
    ///     #1226: the shard whose runner owns late event detection for a database: the first of the store's async
    ///     shards by identity. Every node of one application computes the same one.
    /// </summary>
    internal static ShardName? LeadShard(EventGraph events)
    {
        return events.AllAsyncShards()
            .Select(x => x.Name)
            .OrderBy(x => x.Identity, StringComparer.Ordinal)
            .FirstOrDefault();
    }

    private bool runsRepairableShard()
    {
        var daemon = _daemon;
        if (daemon == null) return false;

        var repairable = repairableProjectionNames();
        return repairable.Length > 0 && daemon.CurrentAgents()
            .Any(agent => agent.Status == AgentStatus.Running && repairable.Contains(agent.Name.Name));
    }

    private string probeKey => $"{_database.Identifier}:{_events.DatabaseSchemaName}";

    /// <summary>
    ///     #1226: the first probe slot after <paramref name="now" />. A database's slots are <paramref name="interval" />
    ///     apart and offset from the clock by a hash of <paramref name="key" />, so the databases a node owns are
    ///     spread over the interval and keep their place when the owner changes.
    /// </summary>
    internal static DateTimeOffset NextProbeAfter(DateTimeOffset now, TimeSpan interval, string key)
    {
        var intervalTicks = Math.Max(interval.Ticks, 1);
        var offset = (long)(OffsetFraction(key) * intervalTicks);

        var sinceSlot = (now.UtcTicks - offset) % intervalTicks;
        if (sinceSlot < 0) sinceSlot += intervalTicks;

        return new DateTimeOffset(now.UtcTicks - sinceSlot + intervalTicks, TimeSpan.Zero);
    }

    /// <summary>
    ///     #1226: a stable fraction in [0, 1) from <paramref name="key" />: FNV-1a, then the MurmurHash3 finalizer, so
    ///     names that differ in one character land far apart.
    /// </summary>
    internal static double OffsetFraction(string key)
    {
        var hash = 14695981039346656037UL;
        foreach (var c in key)
        {
            hash ^= c;
            hash *= 1099511628211UL;
        }

        hash ^= hash >> 33;
        hash *= 0xff51afd7ed558ccdUL;
        hash ^= hash >> 33;
        hash *= 0xc4ceb9fe1a85ec53UL;
        hash ^= hash >> 33;

        return (hash >> 11) * (1.0 / (1UL << 53));
    }

    /// <summary>
    ///     #1226 (marten#6312): called on every high water poll, whether late event detection is on or off. The owner
    ///     of the database purges the skips and late events past the retention, the first time it polls and then once
    ///     per <see cref="PurgeInterval" />. Costs a clock read between purges.
    /// </summary>
    public async Task PurgeIfDueAsync(CancellationToken token)
    {
        if (!_events.EnableHighWaterSkipTracking || _events.HighWaterSkipRetention == null) return;

        var now = DateTimeOffset.UtcNow.UtcTicks;
        var due = Interlocked.Read(ref _nextPurgeTicks);
        if (due != 0 && now < due) return;

        // #1264 (marten#6409): claim the slot only as the owner. High water detection starts before any shard is
        // Running, so IsOwner() is false on the daemon's first poll, and claiming the slot then would push the first
        // owner purge back a whole PurgeInterval (forever, on a node restarted more often than that). A later poll
        // that finds this node running the lead shard still sees the slot unclaimed. CompareExchange keeps two
        // concurrent owner polls from both purging.
        if (!IsOwner()) return;
        if (Interlocked.CompareExchange(ref _nextPurgeTicks, now + PurgeInterval.Ticks, due) != due) return;

        try
        {
            Interlocked.Increment(ref _purges);
            await PurgeAsync(token).ConfigureAwait(false);
        }
        catch (Exception e) when (!token.IsCancellationRequested)
        {
            // Never fail a high water poll over this. The rows are only kept a little longer.
            _logger.LogError(e,
                "Unable to purge the high water skips and late events past their retention on database {Database}",
                _database.Identifier);
        }
    }

    /// <summary>
    ///     #1226 (marten#6312): the retention a purge applies, never shorter than the detection window, or null when
    ///     rows are kept.
    /// </summary>
    internal static TimeSpan? EffectiveRetention(EventGraph events)
    {
        var retention = events.HighWaterSkipRetention;
        if (retention == null) return null;

        var window = events.LateEventDetectionWindow;
        return retention.Value < window ? window : retention.Value;
    }

    /// <summary>
    ///     #1226 (marten#6312): deletes the skips and late events past the retention, with the rules of
    ///     <see cref="PurgeSql" />. Returns how many of each it deleted.
    /// </summary>
    internal async Task<(int Skips, int LateEvents)> PurgeAsync(CancellationToken token)
    {
        var retention = EffectiveRetention(_events);
        if (retention == null || !_events.EnableHighWaterSkipTracking) return (0, 0);

        var sql = PurgeSql(_events);
        var repairs = writeJsonArray(repairableProjectionNames());

        var (skips, lateEvents) = await _store.Options.ResiliencePipeline.ExecuteAsync(async ct =>
        {
            await using var conn = _database.Connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.Add("@repairs", SqlDbType.NVarChar, -1).Value = repairs;
            addSpan(cmd, "@retention", retention.Value);

            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

            var late = 0;
            if (await reader.ReadAsync(ct).ConfigureAwait(false)) late = reader.GetInt32(0);

            await reader.NextResultAsync(ct).ConfigureAwait(false);

            var skipped = 0;
            if (await reader.ReadAsync(ct).ConfigureAwait(false)) skipped = reader.GetInt32(0);

            return (skipped, late);
        }, token).ConfigureAwait(false);

        if (skips > 0 || lateEvents > 0)
        {
            _logger.LogInformation(
                "Purged {Skips} high water skip(s) and {LateEvents} late event(s) older than {Retention} from database {Database}",
                skips, lateEvents, retention.Value, _database.Identifier);
        }

        return (skips, lateEvents);
    }

    /// <summary>
    ///     #1226 (marten#6312): the two deletes of a retention purge, each followed by its count. Parameters:
    ///     <c>@retention_seconds</c>/<c>@retention_ms</c> and <c>@repairs</c>, this store's async single-stream
    ///     projections.
    ///     <list type="bullet">
    ///         <item>A late event goes once it was detected longer ago than the retention, every projection of
    ///         <c>@repairs</c> has taken it in, and no open skip still covers it. That last rule keeps an event the
    ///         probe could find again from being recorded, and reported, a second time.</item>
    ///         <item>A skip goes once it was closed longer ago than the retention. With late event detection off,
    ///         nothing closes a skip and nothing reads an open one, so a skip recorded longer ago than the retention goes
    ///         too. With it on, an open skip is never deleted: the probe and the compaction guard still need it.</item>
    ///     </list>
    ///     The late events go first, so the open skips they are checked against are the ones before this purge.
    /// </summary>
    internal static string PurgeSql(EventGraph events)
    {
        var skips = events.HighWaterSkipsTableName;
        var ledger = events.HighWaterLateEventsTableName;

        // The probe's tenant match, with the ledger row's tenant in place of the event's
        var tenantMatch = events.UseTenantPartitionedEvents
            ? $"s.tenant_id <> '{HighWaterSkipsTable.GlobalTenant}' AND (SELECT p.ordinal FROM {events.TenantPartitionsTableName} p WHERE p.tenant_id = s.tenant_id) = (SELECT p.ordinal FROM {events.TenantPartitionsTableName} p WHERE p.tenant_id = l.tenant_id)"
            : $"(s.tenant_id = '{HighWaterSkipsTable.GlobalTenant}' OR s.tenant_id = l.tenant_id)";

        var expired = events.EnableLateEventDetection
            ? "closed_at IS NOT NULL AND closed_at < @cutoff"
            : "ISNULL(closed_at, [timestamp]) < @cutoff";

        return $"""
            DECLARE @cutoff datetimeoffset = DATEADD(millisecond, -@retention_ms, DATEADD(second, -@retention_seconds, SYSDATETIMEOFFSET()));

            DELETE l FROM {ledger} l
            WHERE l.detected_at < @cutoff
              AND NOT EXISTS (
                  SELECT 1 FROM OPENJSON(@repairs) WITH (name nvarchar(200) '$') r
                  WHERE r.name NOT IN (
                      SELECT x.name FROM OPENJSON(ISNULL(l.repaired_projections, N'[]')) WITH (name nvarchar(200) '$') x))
              AND NOT EXISTS (
                  SELECT 1 FROM {skips} s
                  WHERE s.closed_at IS NULL AND l.seq_id > s.starting_sequence AND l.seq_id <= s.ending_sequence
                    AND {tenantMatch});
            SELECT @@ROWCOUNT;

            DELETE FROM {skips} WHERE {expired};
            SELECT @@ROWCOUNT;
            """;
    }

    /// <summary>
    ///     The owner's probe: record late events, close finished skips, and start the repairs this node owes.
    /// </summary>
    internal Task ProbeAsync(CancellationToken token) => probeAsync(true, token);

    /// <summary>
    ///     #1226 (marten#6309): true when an open skip has gaps left to check. Recording reads <c>pc_events</c> only then.
    /// </summary>
    internal static string OpenGapsExistSql(EventGraph events)
        => $"SELECT TOP (1) 1 FROM {events.HighWaterSkipsTableName} WHERE closed_at IS NULL AND gaps IS NOT NULL AND gaps <> '[]'";

    /// <summary>
    ///     The statement that records every event committed inside a recorded gap of an open skip in
    ///     <c>pc_high_water_late_events</c>, and returns the ones this call recorded. The MERGE's key is what makes each
    ///     late event reported once, by whichever node finds it first.
    /// </summary>
    /// <remarks>
    ///     #1226: behind an <c>IF EXISTS</c> on the open skips with gaps, so an idle database reads neither the skips'
    ///     gaps nor <c>pc_events</c>. The <c>ELSE</c> returns the same, empty, result set.
    /// </remarks>
    internal static string RecordLateEventsSql(EventGraph events)
    {
        var skips = events.HighWaterSkipsTableName;
        var ledger = events.HighWaterLateEventsTableName;

        // Under per-tenant partitioned events every tenant's partition draws its own sequence and only per-tenant
        // marks move projections, so a store-global skip says nothing about any one tenant's events. A tenant's
        // skip covers its partition, which tenants sharing an ordinal share.
        var tenantMatch = events.UseTenantPartitionedEvents
            ? $"s.tenant_id <> '{HighWaterSkipsTable.GlobalTenant}' AND e.{events.TenantPartitionManager.Column} = (SELECT p.ordinal FROM {events.TenantPartitionsTableName} p WHERE p.tenant_id = s.tenant_id)"
            : $"(s.tenant_id = '{HighWaterSkipsTable.GlobalTenant}' OR e.tenant_id = s.tenant_id)";

        var streamId = events.StreamIdentity == StreamIdentity.AsGuid
            ? "LOWER(CONVERT(varchar(36), e.stream_id))"
            : "e.stream_id";

        return $"""
            IF EXISTS ({OpenGapsExistSql(events)})
            BEGIN
                MERGE {ledger} WITH (UPDLOCK, HOLDLOCK) AS target
                USING (
                    SELECT f.seq_id, f.tenant_id, f.stream_id, f.event_type, f.starting_sequence, f.ending_sequence, f.reason
                    FROM (
                        SELECT e.seq_id, e.tenant_id, {streamId} AS stream_id, e.type AS event_type,
                               s.starting_sequence, s.ending_sequence, s.reason,
                               ROW_NUMBER() OVER (PARTITION BY e.seq_id, e.tenant_id ORDER BY s.ending_sequence) AS n
                        FROM {skips} s
                        CROSS APPLY OPENJSON(s.gaps) WITH (lo bigint '$[0]', hi bigint '$[1]') g
                        JOIN {events.EventsTableName} e {CommittedRowsBySeek}
                          ON e.seq_id >= g.lo AND e.seq_id <= g.hi AND {tenantMatch}
                        WHERE s.closed_at IS NULL AND s.gaps IS NOT NULL
                    ) f
                    WHERE f.n = 1
                ) AS source
                ON target.seq_id = source.seq_id AND target.tenant_id = source.tenant_id
                WHEN NOT MATCHED THEN
                    INSERT (seq_id, tenant_id, stream_id, event_type, skip_starting_sequence, skip_ending_sequence, skip_reason)
                    VALUES (source.seq_id, source.tenant_id, source.stream_id, source.event_type, source.starting_sequence,
                            source.ending_sequence, source.reason)
                OUTPUT inserted.seq_id, inserted.tenant_id, inserted.stream_id, inserted.event_type,
                       inserted.skip_starting_sequence, inserted.skip_ending_sequence, inserted.skip_reason;
            END
            ELSE
                SELECT CAST(NULL AS bigint) AS seq_id, CAST(NULL AS nvarchar(250)) AS tenant_id,
                       CAST(NULL AS nvarchar(250)) AS stream_id, CAST(NULL AS varchar(500)) AS event_type,
                       CAST(NULL AS bigint) AS skip_starting_sequence, CAST(NULL AS bigint) AS skip_ending_sequence,
                       CAST(NULL AS varchar(50)) AS skip_reason
                WHERE 1 = 0
            """;
    }

    /// <summary>Closes the open skips that are past the window or have no gaps to check.</summary>
    internal static string CloseSkipsSql(EventGraph events) => $"""
        UPDATE {events.HighWaterSkipsTableName} SET closed_at = SYSDATETIMEOFFSET()
        WHERE closed_at IS NULL
          AND (gaps IS NULL OR gaps = '[]'
               OR [timestamp] < DATEADD(millisecond, -@window_ms, DATEADD(second, -@window_seconds, SYSDATETIMEOFFSET())))
        """;

    private async Task probeAsync(bool asOwner, CancellationToken token)
    {
        var ledger = _events.HighWaterLateEventsTableName;

        // 1. Record every event that has committed inside a recorded gap of an open skip. It only reads pc_events
        //    when an open skip has gaps left to check (#1226).
        // 2. Close the skips that are past the window, after the last look in (1). A skip without gaps had nothing
        //    missing, so there is nothing to look at.
        // 3. The late events that one of this store's async single-stream projections has not taken in yet. Each
        //    store tracks its own projections, so two applications sharing the schema do not settle each other's.
        //    A node that does not own the database runs only this, for the shards it runs (#1226).
        var owned = asOwner
            ? $"""
              {RecordLateEventsSql(_events)};

              {CloseSkipsSql(_events)};

              """
            : "";

        var sql = $"""
            {owned}SELECT TOP ({PendingRepairBatchSize}) l.seq_id, l.tenant_id, l.stream_id, l.event_type, l.repaired_projections
            FROM {ledger} l
            WHERE EXISTS (
                SELECT 1 FROM OPENJSON(@repairs) WITH (name nvarchar(200) '$') r
                WHERE r.name NOT IN (
                    SELECT x.name FROM OPENJSON(ISNULL(l.repaired_projections, N'[]')) WITH (name nvarchar(200) '$') x))
            ORDER BY l.seq_id;
            """;

        var repairable = repairableProjectionNames();
        var repairs = writeJsonArray(repairable);
        var window = _events.LateEventDetectionWindow;

        // #1226: the probe owns its connection, so it runs inside the store's resilience pipeline. A retry repeats
        // the MERGE, whose key makes that harmless.
        var (late, pending) = await _store.Options.ResiliencePipeline.ExecuteAsync(async ct =>
        {
            var found = new List<LateEvent>();
            var owed = new List<PendingRepair>();

            await using var conn = _database.Connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.Add("@repairs", SqlDbType.NVarChar, -1).Value = repairs;
            if (asOwner) addSpan(cmd, "@window", window);

            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

            if (asOwner)
            {
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    found.Add(new LateEvent(
                        reader.GetInt64(0),
                        reader.GetString(1),
                        reader.GetString(2),
                        reader.GetString(3),
                        reader.GetInt64(4),
                        reader.GetInt64(5),
                        await reader.IsDBNullAsync(6, ct).ConfigureAwait(false) ? null : reader.GetString(6)));
                }

                // The update has no result set
                await reader.NextResultAsync(ct).ConfigureAwait(false);
            }

            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                owed.Add(new PendingRepair(
                    reader.GetInt64(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetString(3),
                    await reader.IsDBNullAsync(4, ct).ConfigureAwait(false)
                        ? []
                        : readJsonArray(reader.GetString(4))));
            }

            return (found, owed);
        }, token).ConfigureAwait(false);

        // What this store still owes each event
        foreach (var repair in pending)
        {
            repair.Owed = repairable.Except(repair.Repaired, StringComparer.Ordinal).ToArray();
        }

        foreach (var @event in late)
        {
            report(@event);
        }

        if (pending.Count > 0)
        {
            startRepairs(pending, token);
        }
    }

    private void report(LateEvent late)
    {
        var reason = late.Reason ?? "Unknown";
        _events.OpenTelemetry.RecordLateEvent(late.EventType, late.TenantId, reason);

        if (reason == nameof(HighWaterSkipReason.Proven))
        {
            _logger.LogError(
                "Event {Sequence} ({EventType}) of stream {StreamId} for tenant {TenantId} on database {Database} committed inside the sequence range ({Starting}, {Ending}] after the high water mark skipped it, but that range was skipped because no append that could fill it was in flight. This is a bug in Polecat's high water detection, please report it. Async projections and subscriptions that were already past the event did not see it",
                late.Sequence, late.EventType, late.StreamId, late.TenantId, _database.Identifier, late.Starting,
                late.Ending);
        }
        else
        {
            _logger.LogWarning(
                "Event {Sequence} ({EventType}) of stream {StreamId} for tenant {TenantId} on database {Database} committed inside the sequence range ({Starting}, {Ending}] after the high water mark skipped it ({Reason}). Async projections and subscriptions that were already past the event did not see it. Async single stream projections rebuild the stream; other projections and subscriptions are not repaired",
                late.Sequence, late.EventType, late.StreamId, late.TenantId, _database.Identifier, late.Starting,
                late.Ending, reason);
        }
    }

    // Every async single-stream projection of this store owes each late event a repair, until it rebuilds the
    // event's stream or finds that it does not handle the event's type
    private string[] repairableProjectionNames()
    {
        return _store.Options.Projections.All
            .Where(x => x is IAggregateProjection
            {
                Scope: AggregationScope.SingleStream, Lifecycle: ProjectionLifecycle.Async
            })
            .Select(x => x.Name)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
    }

    private void startRepairs(IReadOnlyList<PendingRepair> pending, CancellationToken token)
    {
        lock (_repairLock)
        {
            // One pass at a time. A pass waits on shard batches, so it can outlive a probe interval.
            if (!_repairs.IsCompleted) return;

            _repairs = Task.Run(() => repairAsync(pending, token), CancellationToken.None);
        }
    }

    private async Task repairAsync(IReadOnlyList<PendingRepair> pending, CancellationToken token)
    {
        var done = new List<(long Sequence, string TenantId, string Projection)>();

        var groups = pending
            .SelectMany(p => p.Owed.Select(name => (Projection: name, Event: p)))
            .GroupBy(x => (x.Projection, x.Event.TenantId, x.Event.StreamId));

        foreach (var group in groups)
        {
            if (token.IsCancellationRequested) break;

            var (name, tenantId, streamId) = group.Key;
            var events = group.Select(x => x.Event).ToList();

            if (!_store.Options.Projections.TryFindProjection(name, out var source)
                || source is not IAggregateProjection
                {
                    Scope: AggregationScope.SingleStream, Lifecycle: ProjectionLifecycle.Async
                } aggregate)
            {
                continue;
            }

            var relevant = events.Where(x => handles(aggregate, x.EventType)).ToList();
            done.AddRange(events.Except(relevant).Select(x => (x.Sequence, x.TenantId, name)));
            if (relevant.Count == 0) continue;

            // Only the node running the shard can rebuild inside it. Leave it for that node's probe otherwise.
            var daemon = daemonRunning(source, tenantId);
            if (daemon == null)
            {
                _logger.LogDebug(
                    "No daemon in this process runs projection {Projection} on database {Database}, so the late event(s) {Sequences} of stream {StreamId} are left for the node that does",
                    name, _database.Identifier, relevant.Select(x => x.Sequence).ToArray(), streamId);
                continue;
            }

            _logger.LogDebug("Rebuilding stream {StreamId} for tenant {TenantId} in projection {Projection} for the late event(s) {Sequences}",
                streamId, tenantId, name, relevant.Select(x => x.Sequence).ToArray());

            var identity = DocumentStore.DocumentIdentityFor(aggregate.IdentityType, streamIdFor(streamId));

            // marten#6003 (decision 12): a parked identity's replay or discard folds the late events in. Until then
            // they are owed, and a rebuild here would only fail on the event the identity was parked for.
            if (daemon.IsIdentityParked(name, tenantId, identity))
            {
                _logger.LogDebug(
                    "Stream {StreamId} for tenant {TenantId} is parked in projection {Projection}, so its late event(s) {Sequences} wait for its replay",
                    streamId, tenantId, name, relevant.Select(x => x.Sequence).ToArray());
                continue;
            }

            try
            {
                var result = await daemon.RebuildIdentityAsync(name, tenantId, identity, token).ConfigureAwait(false);

                // The re-fold covers the stream up to the batch it was bound to. An event above that is not in
                // the document yet, and the shard may not reach it either, so it stays owed.
                var repaired = relevant.Where(x => x.Sequence <= result.BoundCeiling).ToList();
                done.AddRange(repaired.Select(x => (x.Sequence, x.TenantId, name)));

                if (repaired.Count > 0)
                {
                    _logger.LogInformation(
                        "Rebuilt stream {StreamId} for tenant {TenantId} in projection {Projection} to take in the late event(s) {Sequences}",
                        streamId, tenantId, name, repaired.Select(x => x.Sequence).ToArray());
                }
            }
            catch (IdentityRebuildRefusedException e) when (e.Reason is IdentityRebuildRefusal.NotASingleStreamProjection
                                                                or IdentityRebuildRefusal.NotSupportedByStore)
            {
                _logger.LogWarning(e,
                    "Projection {Projection} cannot rebuild stream {StreamId} for tenant {TenantId} to take in the late event(s) {Sequences}. Rebuild the projection to include them",
                    name, streamId, tenantId, relevant.Select(x => x.Sequence).ToArray());
                done.AddRange(relevant.Select(x => (x.Sequence, x.TenantId, name)));
            }
            catch (IdentityRebuildRefusedException e)
            {
                // Stopped, paused, being rebuilt or never committed: try again on a later probe
                _logger.LogDebug(e, "Rebuilding stream {StreamId} of projection {Projection} for a late event was refused",
                    streamId, name);
            }
            catch (Exception e) when (!token.IsCancellationRequested)
            {
                _logger.LogError(e,
                    "Unable to rebuild stream {StreamId} for tenant {TenantId} in projection {Projection} to take in the late event(s) {Sequences}. Will try again",
                    streamId, tenantId, name, relevant.Select(x => x.Sequence).ToArray());
            }
        }

        if (done.Count == 0) return;

        try
        {
            await markRepairedAsync(done, token).ConfigureAwait(false);
        }
        catch (Exception e) when (!token.IsCancellationRequested)
        {
            // The rebuilds are idempotent, so losing this only repeats them on the next probe
            _logger.LogError(e, "Unable to record the late event repairs on database {Database}", _database.Identifier);
        }
    }

    private async Task markRepairedAsync(IReadOnlyList<(long Sequence, string TenantId, string Projection)> done,
        CancellationToken token)
    {
        // #1226: through the store's resilience pipeline. Each update is idempotent, so a retry repeats none twice.
        await _store.Options.ResiliencePipeline.ExecuteAsync(async ct =>
        {
            await using var conn = _database.Connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);
            await markRepairedAsync(conn, done, ct).ConfigureAwait(false);
        }, token).ConfigureAwait(false);
    }

    private async Task markRepairedAsync(SqlConnection conn,
        IReadOnlyList<(long Sequence, string TenantId, string Projection)> done, CancellationToken token)
    {
        // repaired_projections is nvarchar(max), never the native json type, so JSON_MODIFY is safe here (#907)
        foreach (var (sequence, tenantId, projection) in done)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                UPDATE {_events.HighWaterLateEventsTableName}
                SET repaired_projections = JSON_MODIFY(ISNULL(repaired_projections, N'[]'), 'append $', @projection)
                WHERE seq_id = @seq AND tenant_id = @tenant
                  AND NOT EXISTS (
                      SELECT 1 FROM OPENJSON(ISNULL(repaired_projections, N'[]')) WITH (name nvarchar(200) '$') x
                      WHERE x.name = @projection);
                """;
            cmd.Parameters.Add("@projection", SqlDbType.NVarChar, 200).Value = projection;
            cmd.Parameters.Add("@seq", SqlDbType.BigInt).Value = sequence;
            cmd.Parameters.AddKey("@tenant", tenantId, _events.UnicodeKeys);
            await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
        }
    }

    private PolecatProjectionDaemon? daemonRunning(IProjectionSource<IDocumentSession, IQuerySession> source,
        string tenantId)
    {
        var shards = source.Shards().Select(x => x.Name).ToList();
        if (_events.UseTenantPartitionedEvents)
        {
            shards.AddRange(shards.Select(x => x.ForTenant(tenantId)).ToArray());
        }

        return _store.DaemonsInThisProcess().FirstOrDefault(daemon =>
            string.Equals(daemon.Database.Identifier, _database.Identifier, StringComparison.OrdinalIgnoreCase)
            && shards.Any(x => daemon.StatusFor(x.Identity) == AgentStatus.Running));
    }

    // An event type this store cannot resolve is treated as handled: rebuilding a stream is never wrong, only wasted
    private bool handles(IAggregateProjection aggregate, string eventTypeName)
    {
        var mapping = _events.AllKnownEventTypes().FirstOrDefault(x => x.EventTypeName == eventTypeName);
        if (mapping == null || aggregate.AllEventTypes.Length == 0) return true;

        return aggregate.AllEventTypes.Any(x => x.IsAssignableFrom(mapping.EventType));
    }

    private object streamIdFor(string streamId)
    {
        return _events.StreamIdentity == StreamIdentity.AsGuid ? Guid.Parse(streamId) : streamId;
    }

    // A span as whole seconds plus the leftover milliseconds, the two int parameters DATEADD takes
    private static void addSpan(SqlCommand cmd, string name, TimeSpan span)
    {
        cmd.Parameters.Add(name + "_seconds", SqlDbType.Int).Value =
            (int)Math.Min(int.MaxValue, Math.Floor(span.TotalSeconds));
        cmd.Parameters.Add(name + "_ms", SqlDbType.Int).Value = span.Milliseconds;
    }

    // By hand rather than through JsonSerializer, so this stays trim- and AOT-clean
    private static string writeJsonArray(IEnumerable<string> values)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartArray();
            foreach (var value in values) writer.WriteStringValue(value);
            writer.WriteEndArray();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static string[] readJsonArray(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.EnumerateArray().Select(x => x.GetString()!).ToArray();
    }

    private sealed record LateEvent(long Sequence, string TenantId, string StreamId, string EventType, long Starting,
        long Ending, string? Reason);

    private sealed record PendingRepair(long Sequence, string TenantId, string StreamId, string EventType,
        string[] Repaired)
    {
        public string[] Owed { get; set; } = [];
    }
}

/// <summary>
///     #1226 (marten#6309): what one node did in a due late event probe.
/// </summary>
internal enum LateEventProbeRole
{
    /// <summary>Not the owner, and runs none of the projections a late event could be repaired in.</summary>
    None,

    /// <summary>Read the repairs this node owes, because another node owns the database.</summary>
    RepairsOnly,

    /// <summary>Recorded late events, closed finished skips, and read the repairs this node owes.</summary>
    Owner
}
