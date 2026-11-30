using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using Microsoft.Data.SqlClient;
using Polecat.Storage;
using Polecat.Tests.Harness;
using Polecat.Tests.Linq;
using Polecat.TestUtils;

namespace Polecat.Tests.Daemon;

/// <summary>
///     jasperfx#1312 (#1158): <c>CountEventsInRangesAsync</c> counts each range with a range seek on
///     <c>pc_events</c>' clustered key, whatever the table shape, and answers the whole list in one round trip.
///     The bounds arrive inside JSON, so the optimizer cannot see a range's width; without the forced seek a
///     narrow nonclustered index that covers the predicate (the stream/version index does under archived-stream
///     partitioning) is scanned end to end instead.
/// </summary>
[Collection("integration")]
public class event_range_count_plan_tests
{
    public static TheoryData<string> Shapes => ["single", "conjoined", "archived", "conjoined_archived"];

    private static DocumentStore CreateStore(string shape)
    {
        return DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = SchemaFor(shape);
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            if (shape.StartsWith("conjoined", StringComparison.Ordinal))
            {
                opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            }

            if (shape.EndsWith("archived", StringComparison.Ordinal))
            {
                opts.EventGraph.UseArchivedStreamPartitioning = true;
            }
        });
    }

    private static string SchemaFor(string shape) => $"range_count_{shape}";

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task every_range_is_a_clustered_index_seek_in_one_round_trip(string shape)
    {
        var token = TestContext.Current.CancellationToken;
        var schema = SchemaFor(shape);
        await TestSchema.DropSchemaTablesAsync(schema);
        await TestSchema.DropSequencesAsync(schema);

        using var store = CreateStore(shape);
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: token);

        var conjoined = shape.StartsWith("conjoined", StringComparison.Ordinal);

        // 40 streams of 50 events, two tenants interleaved where events carry one, five streams archived
        var archived = new List<(Guid Id, string Tenant)>();
        for (var stream = 0; stream < 40; stream++)
        {
            var tenant = !conjoined ? StorageConstants.DefaultTenantId : stream % 2 == 0 ? "red" : "blue";
            await using var session = store.LightweightSession(new SessionOptions { TenantId = tenant });
            var id = Guid.NewGuid();
            session.Events.StartStream(id,
                Enumerable.Range(1, 50).Select(i => (object)new MembersJoined(i, tenant, [$"{tenant}{i}"])).ToArray());
            await session.SaveChangesAsync(token);

            if (stream % 8 == 3) archived.Add((id, tenant));
        }

        foreach (var (id, tenant) in archived)
        {
            await using var session = store.LightweightSession(new SessionOptions { TenantId = tenant });
            session.Events.ArchiveStream(id);
            await session.SaveChangesAsync(token);
        }

        var head = await HeadAsync(schema, token);

        (string? TenantId, long After, long UpTo)[] ranges =
        [
            (null, 0, head),
            ("red", 0, head),
            ("blue", head / 2, head),
            (null, head - 10, head),
            (null, head, head + 1000)
        ];

        IReadOnlyList<EventRangeCount> counts;
        using (var capture = ExecutedStatements.Start($"%{schema}%pc_events%"))
        {
            counts = await ((IEventDatabase)store.Database).CountEventsInRangesAsync(ranges, token);
            capture.Sent.ShouldBe(1);
        }

        // Zero-width and inverted ranges hold nothing, so a list of only those is answered without a round trip
        using (var capture = ExecutedStatements.Start($"%{schema}%pc_events%"))
        {
            var empty = await ((IEventDatabase)store.Database).CountEventsInRangesAsync(
                [(null, head, head), ("red", head, 0)], token);
            capture.Sent.ShouldBe(0);
            empty.Select(x => (x.TenantId, x.After, x.UpTo, x.Count)).ShouldBe([(null, head, head, 0L), ("red", head, 0L, 0L)]);
        }

        // 35 live streams of 50; under single tenancy the tenant narrows nothing
        counts[0].Count.ShouldBe(35 * 50);
        counts[1].Count.ShouldBe(conjoined ? await LiveCountAsync(schema, "red", 0, head, token) : 35 * 50);
        counts[2].Count.ShouldBe(conjoined
            ? await LiveCountAsync(schema, "blue", head / 2, head, token)
            : await LiveCountAsync(schema, null, head / 2, head, token));
        counts[3].Count.ShouldBe(await LiveCountAsync(schema, null, head - 10, head, token));
        counts[4].Count.ShouldBe(0);

        var accesses = await PlanAccessesAsync(store, ranges, token);
        var events = accesses.Where(x => x.Table == "pc_events").ToArray();

        events.ShouldNotBeEmpty();
        events.ShouldAllBe(x => x.Operator == "Clustered Index Seek",
            string.Join(", ", accesses.Select(x => $"{x.Operator} {x.Table}.{x.Index}")));
    }

    internal static async Task<IReadOnlyList<PlanAccess>> PlanAccessesAsync(DocumentStore store,
        IReadOnlyList<(string? TenantId, long After, long UpTo)> ranges, CancellationToken token)
    {
        var lookups = new Dictionary<(string? TenantId, long After, long UpTo), int>();
        foreach (var range in ranges) lookups.TryAdd(range, lookups.Count);

        var parameter = new SqlParameter("@ranges", PolecatDatabase.WriteRangesAsJsonArray(lookups))
        {
            SqlDbType = System.Data.SqlDbType.NVarChar
        };

        return await QueryPlanProbe.AccessesAsync(PolecatDatabase.EventRangeCountsSql(store.Options.EventGraph),
            [parameter], token);
    }

    private static async Task<long> HeadAsync(string schema, CancellationToken token)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(token);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"SELECT MAX(seq_id) FROM [{schema}].pc_events;";
        return (long)(await cmd.ExecuteScalarAsync(token))!;
    }

    private static async Task<long> LiveCountAsync(string schema, string? tenant, long after, long upTo,
        CancellationToken token)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(token);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            SELECT COUNT_BIG(*) FROM [{schema}].pc_events
            WHERE seq_id > @after AND seq_id <= @upTo AND is_archived = 0
              AND (@tenant IS NULL OR tenant_id = @tenant);
            """;
        cmd.Parameters.AddWithValue("@after", after);
        cmd.Parameters.AddWithValue("@upTo", upTo);
        cmd.Parameters.AddWithValue("@tenant", (object?)tenant ?? DBNull.Value);
        return (long)(await cmd.ExecuteScalarAsync(token))!;
    }
}
