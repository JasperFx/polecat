using JasperFx.Events;
using JasperFx.Events.Daemon;
using Microsoft.Data.SqlClient;
using Polecat.Events;
using Polecat.Internal;

namespace Polecat.Storage;

// jasperfx#1312 (#1158, marten#6206): the events present in sequence ranges, for monitoring
public partial class PolecatDatabase
{
    /// <summary>
    ///     jasperfx#1312 (#1158): for each sequence range, how many live (unarchived) events this database holds
    ///     with <c>After &lt; seq_id &lt;= UpTo</c>. Monitoring counts a shard's pending work and the events it
    ///     processed with it, so backlog, rate and ETA describe events rather than sequence distance.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>One command, one round trip, whatever the number of ranges.</b> The ranges travel as one JSON
    ///         array that <c>OPENJSON</c> unpacks, exactly as <see cref="FetchFirstEventTimestampsAfterAsync" />
    ///         sends its positions, and each range is an <c>APPLY</c> of <c>COUNT_BIG(*)</c>. One parameter keeps a
    ///         large fleet clear of the 2100-parameter limit, and the text is fixed per store configuration, so
    ///         the plan is reused across polls.
    ///     </para>
    ///     <para>
    ///         <b>Every count is a range seek on the clustered key</b>, which leads with <c>seq_id</c> in every
    ///         table shape, so its cost is the number of rows in the range and never the size of the table. The
    ///         seek is forced (<c>FORCESEEK</c> on the clustered index) because, unforced, SQL Server scanned in
    ///         every table shape measured for #1158: the bounds arrive inside the JSON, so it cannot see how wide
    ///         a range is, and it chose a clustered index scan, or under archived-stream partitioning a scan of the
    ///         stream/version index, which covers the predicate there. <c>event_range_count_plan_tests</c> pins
    ///         the seek. <c>is_archived = 0</c> leaves archived events out as
    ///         <see cref="PolecatEventLoader" /> does, and under archived-stream partitioning confines the seek to
    ///         the active partition.
    ///     </para>
    ///     <para>
    ///         <b>Which tenant a range names</b>, by the same rule as
    ///         <see cref="FetchFirstEventTimestampsAfterAsync" />. A null tenant counts every tenant's events. A
    ///         named one narrows only where events carry a tenant (conjoined tenancy); under single tenancy every
    ///         event is the default tenant's and the tenant is ignored. Conjoined without per-tenant sequencing
    ///         keeps one global <c>seq_id</c>, so the tenant is a residual predicate on the same seek.
    ///     </para>
    ///     <para>
    ///         Under <see cref="Events.EventGraph.UseTenantPartitionedEvents" /> each tenant numbers its own
    ///         events. A named tenant is counted in its CURRENT <c>tenant_ordinal</c> partition from the registry,
    ///         one partition-eliminated seek; a tenant the registry does not have has appended nothing and counts
    ///         0. A null tenant counts every partition's events in the range, one seek per partition.
    ///     </para>
    ///     <para>
    ///         Duplicate ranges are counted once and answered once each, in the order asked. An inverted or
    ///         zero-width range holds nothing, so it counts 0 without being sent, and a list of nothing else
    ///         makes no round trip at all. A database whose event storage has not been created yet holds no
    ///         events, so every range counts 0 (#677).
    ///     </para>
    /// </remarks>
    public async Task<IReadOnlyList<EventRangeCount>> CountEventsInRangesAsync(
        IReadOnlyList<(string? TenantId, long After, long UpTo)> ranges, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(ranges);
        if (ranges.Count == 0) return [];

        // Single tenancy: every event is the default tenant's, so a named tenant narrows nothing.
        var filtersByTenant = _events.TenancyStyle == TenancyStyle.Conjoined;

        var lookups = new Dictionary<(string? TenantId, long After, long UpTo), int>();
        var lookupIndexes = new int[ranges.Count];
        for (var i = 0; i < ranges.Count; i++)
        {
            if (ranges[i].UpTo <= ranges[i].After)
            {
                lookupIndexes[i] = -1;
                continue;
            }

            var key = (filtersByTenant ? ranges[i].TenantId : null, ranges[i].After, ranges[i].UpTo);
            if (!lookups.TryGetValue(key, out var index))
            {
                index = lookups.Count;
                lookups.Add(key, index);
            }

            lookupIndexes[i] = index;
        }

        var counts = new long[lookups.Count];

        if (lookups.Count > 0)
        {
            await countAsync(lookups, counts, token).ConfigureAwait(false);
        }

        var answers = new EventRangeCount[ranges.Count];
        for (var i = 0; i < ranges.Count; i++)
        {
            var (tenantId, after, upTo) = ranges[i];
            answers[i] = new EventRangeCount(tenantId, after, upTo,
                lookupIndexes[i] < 0 ? 0 : counts[lookupIndexes[i]]);
        }

        return answers;
    }

    private async Task countAsync(Dictionary<(string? TenantId, long After, long UpTo), int> lookups, long[] counts,
        CancellationToken token)
    {
        try
        {
            await executeAsync(static async (state, ct) =>
            {
                var (connectionString, events, lookups, counts) = state;

                // A retried attempt starts over
                Array.Clear(counts);

                await using var conn = new SqlConnection(connectionString);
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                cmd.CommandText = EventRangeCountsSql(events);
                cmd.Parameters.Add(new SqlParameter("@ranges", WriteRangesAsJsonArray(lookups))
                {
                    SqlDbType = System.Data.SqlDbType.NVarChar
                });

                await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    counts[reader.GetInt32(0)] = reader.GetInt64(1);
                }
            }, (_connectionString, _events, lookups, counts), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            // #677: no events table, so nothing has been appended and every range counts 0.
            Array.Clear(counts);
        }
    }

    /// <summary>
    ///     The statement behind <see cref="CountEventsInRangesAsync" />: one row per lookup, its index and the
    ///     number of live events in its range.
    /// </summary>
    /// <remarks>
    ///     The <c>WITH</c> clause types the tenant as the column's own type, so the comparison carries no
    ///     <c>CONVERT_IMPLICIT</c> (#363). <c>COUNT_BIG(*)</c> with no <c>GROUP BY</c> always yields one row, so
    ///     an empty range answers 0 rather than going missing. Under per-tenant partitioning a null tenant and a
    ///     named one take different applies, as they do in <see cref="FirstEventTimestampsAfterSql" />: an
    ///     <c>OR</c> between them in one predicate would cost the named tenant its partition elimination.
    /// </remarks>
    internal static string EventRangeCountsSql(EventGraph events)
    {
        var ranges = $"""
            OPENJSON(@ranges) WITH (i int '$.i', a bigint '$.a', u bigint '$.u', t {events.KeyText()} '$.t') p
            """;

        // INDEX(1) is the clustered primary key, whose leading column is seq_id in every table shape
        const string seek = "WITH (FORCESEEK, INDEX(1))";

        if (events.UseTenantPartitionedEvents)
        {
            return $"""
                SELECT p.i, CASE WHEN p.t IS NULL THEN any_tenant.n ELSE own_tenant.n END
                FROM {ranges}
                LEFT JOIN {events.TenantPartitionsTableName} r WITH (NOLOCK) ON r.tenant_id = p.t
                CROSS APPLY (SELECT COUNT_BIG(*) AS n FROM {events.EventsTableName} e {seek}
                             WHERE p.t IS NULL
                               AND e.seq_id > p.a AND e.seq_id <= p.u AND e.is_archived = 0) any_tenant
                CROSS APPLY (SELECT COUNT_BIG(*) AS n FROM {events.EventsTableName} e {seek}
                             WHERE e.{events.TenantPartitionManager.Column} = r.ordinal AND e.tenant_id = p.t
                               AND e.seq_id > p.a AND e.seq_id <= p.u AND e.is_archived = 0) own_tenant;
                """;
        }

        var tenantPredicate = events.TenancyStyle == TenancyStyle.Conjoined
            ? " AND (p.t IS NULL OR e.tenant_id = p.t)"
            : "";

        return $"""
            SELECT p.i, c.n
            FROM {ranges}
            CROSS APPLY (SELECT COUNT_BIG(*) AS n FROM {events.EventsTableName} e {seek}
                         WHERE e.seq_id > p.a AND e.seq_id <= p.u AND e.is_archived = 0{tenantPredicate}) c;
            """;
    }

    /// <summary>
    ///     The lookups as one JSON array of <c>{"i":index,"a":after,"u":upTo,"t":tenant}</c> for <c>OPENJSON</c>,
    ///     written by hand like the other id lists so this stays trim/AOT-clean.
    /// </summary>
    internal static string WriteRangesAsJsonArray(
        Dictionary<(string? TenantId, long After, long UpTo), int> lookups)
    {
        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
        using (var writer = new System.Text.Json.Utf8JsonWriter(buffer))
        {
            writer.WriteStartArray();
            foreach (var ((tenantId, after, upTo), index) in lookups)
            {
                writer.WriteStartObject();
                writer.WriteNumber("i", index);
                writer.WriteNumber("a", after);
                writer.WriteNumber("u", upTo);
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
}
