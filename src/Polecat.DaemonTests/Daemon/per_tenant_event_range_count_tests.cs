using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using Microsoft.Data.SqlClient;
using Polecat.Tests.Harness;
using Polecat.TestUtils;

namespace Polecat.Tests.Daemon;

/// <summary>
///     jasperfx#1312 (#1158) under per-tenant event partitioning, which <c>EventRangeCountCompliance</c> cannot
///     switch on. Each tenant draws its own sequence there, so a tenant's range is counted in that tenant's own
///     numbering: another tenant's events at the same sequences must not count for it.
/// </summary>
[Collection("tenant-partitioning")]
public class per_tenant_event_range_count_tests : IAsyncLifetime
{
    private const string Schema = "pt_range_count";

    public async ValueTask InitializeAsync()
    {
        await TestSchema.DropSchemaTablesAsync(Schema);
        await TestSchema.DropSequencesAsync(Schema);
        await PartitionTestCleanup.DropEventsPartitionObjectsAsync();
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static DocumentStore CreateStore()
    {
        return DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = Schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.EventGraph.UseTenantPartitionedEvents = true;
        });
    }

    [Fact]
    public async Task each_tenant_is_counted_in_its_own_sequence()
    {
        var token = TestContext.Current.CancellationToken;
        using var store = CreateStore();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: token);

        // Red 1..3, then Blue 1..2, then Red 4..5
        await AppendAsync(store, "Red", 3, token);
        await AppendAsync(store, "Blue", 2, token);
        var redSecond = await AppendAsync(store, "Red", 2, token);

        (string? TenantId, long After, long UpTo)[] ranges =
        [
            ("Red", 0, 5),
            ("Red", 3, 5),
            ("Blue", 0, 5),
            ("Blue", 2, 100),
            ("Green", 0, 100),
            (null, 0, 5),
            (null, 2, 4),
            ("Red", 0, 5)
        ];

        using (var capture = ExecutedStatements.Start($"%{Schema}%pc_events%"))
        {
            var counts = await ((IEventDatabase)store.Database).CountEventsInRangesAsync(ranges, token);
            capture.Sent.ShouldBe(1);

            counts.Select(x => (x.TenantId, x.After, x.UpTo)).ShouldBe(ranges);
            counts.Select(x => x.Count).ShouldBe([
                5L, // all of Red's own
                2L, // Red 4 and 5
                2L, // Blue's own two; Red's 3..5 are Red's numbers, not Blue's
                0L, // Blue is caught up, though Red has sequences past Blue's
                0L, // a tenant with no partition has appended nothing
                7L, // no tenant: every tenant's events in the range
                2L, // no tenant: Red 3 and Red 4, as Blue stops at 2
                5L  // a duplicate, answered again
            ]);
        }

        // Archived events are never work
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            session.Events.ArchiveStream(redSecond);
            await session.SaveChangesAsync(token);
        }

        var afterArchive = await ((IEventDatabase)store.Database).CountEventsInRangesAsync(
            [("Red", 0, 5), ("Red", 3, 5), (null, 0, 5)], token);
        afterArchive.Select(x => x.Count).ShouldBe([3L, 0L, 5L]);
    }

    [Fact]
    public async Task every_count_is_a_clustered_index_seek()
    {
        var token = TestContext.Current.CancellationToken;
        using var store = CreateStore();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: token);

        await AppendAsync(store, "Red", 200, token);
        await AppendAsync(store, "Blue", 200, token);

        var accesses = await event_range_count_plan_tests.PlanAccessesAsync(store,
            [("Red", 0, 200), ("Blue", 100, 200), ("Green", 0, 200), (null, 0, 200), (null, 150, 1000)], token);
        var events = accesses.Where(x => x.Table == "pc_events").ToArray();

        events.ShouldNotBeEmpty();
        events.ShouldAllBe(x => x.Operator == "Clustered Index Seek",
            string.Join(", ", accesses.Select(x => $"{x.Operator} {x.Table}.{x.Index}")));
    }

    private static async Task<Guid> AppendAsync(DocumentStore store, string tenant, int count, CancellationToken token)
    {
        await using var session = store.LightweightSession(new SessionOptions { TenantId = tenant });
        var id = Guid.NewGuid();
        session.Events.StartStream(id,
            Enumerable.Range(1, count).Select(i => (object)new MembersJoined(i, tenant, [$"{tenant}{i}"])).ToArray());
        await session.SaveChangesAsync(token);
        return id;
    }
}
