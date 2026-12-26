using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon.HighWater;
using Microsoft.Data.SqlClient;
using Polecat.Tests.Harness;
using Polecat.TestUtils;

namespace Polecat.Tests.Daemon;

/// <summary>
///     #786 / jasperfx#1031 under per-tenant partitioned events, where the database keeps one mark per tenant.
/// </summary>
/// <remarks>
///     #1280: the single-mark facts that used to sit beside these are HighWaterAdvanceCompliance's. No shared suite
///     covers a database that keeps a mark per tenant.
/// </remarks>
[Collection("tenant-partitioning")]
public class high_water_advance_contract_partitioned_tests : IAsyncLifetime
{
    private const string Schema = "pt_hw_contract";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        await executeAsync($"""
            DECLARE @sql nvarchar(max) = N'';
            SELECT @sql = @sql + 'ALTER TABLE [' + s.name + '].[' + t.name + '] DROP CONSTRAINT [' + fk.name + '];'
            FROM sys.foreign_keys fk
            JOIN sys.tables t ON fk.parent_object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE s.name = '{Schema}';
            SELECT @sql = @sql + 'DROP TABLE [' + s.name + '].[' + t.name + '];'
            FROM sys.tables t JOIN sys.schemas s ON t.schema_id = s.schema_id WHERE s.name = '{Schema}';
            SELECT @sql = @sql + 'DROP SEQUENCE [' + s.name + '].[' + sq.name + '];'
            FROM sys.sequences sq JOIN sys.schemas s ON sq.schema_id = s.schema_id WHERE s.name = '{Schema}';
            EXEC sp_executesql @sql;
            """);
        await PartitionTestCleanup.DropEventsPartitionObjectsAsync();
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static DocumentStore createStore() => DocumentStore.For(opts =>
    {
        opts.ConnectionString = ConnectionSource.ConnectionString;
        opts.DatabaseSchemaName = Schema;
        opts.AutoCreateSchemaObjects = AutoCreate.All;
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
        opts.Events.TenancyStyle = TenancyStyle.Conjoined;
        opts.EventGraph.UseTenantPartitionedEvents = true;
    });

    [Fact]
    public async Task a_null_tenant_previews_and_advances_every_tenants_own_mark()
    {
        using var store = createStore();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);
        await appendAsync(store, "Blue", 5);
        await appendAsync(store, "Red", 3);

        IEventStore eventStore = store;
        var database = (await eventStore.AllDatabases()).Single();

        var previews = await eventStore.PreviewHighWaterAdvanceAsync(database, null, Token);
        previews.Select(x => x.TenantId).ShouldBe(["Blue", "Red"]);
        previews.Single(x => x.TenantId == "Red").CommittedCeiling.ShouldBe(await maxSeqIdAsync("Red"));

        var advances = await eventStore.AdvanceHighWaterMarkToLatestAsync(database, null, null, Token);
        advances.ShouldAllBe(x => x.Outcome == HighWaterAdvanceOutcome.Advanced);

        (await readMarkAsync("HighWaterMark:Blue")).ShouldBe(await maxSeqIdAsync("Blue"));
        (await readMarkAsync("HighWaterMark:Red")).ShouldBe(await maxSeqIdAsync("Red"));
        (await readMarkAsync("HighWaterMark")).ShouldBeNull();
    }

    [Fact]
    public async Task an_expectation_needs_a_named_tenant_and_then_guards_only_that_one()
    {
        using var store = createStore();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);
        await appendAsync(store, "Blue", 5);
        await appendAsync(store, "Red", 3);

        IEventStore eventStore = store;
        var database = (await eventStore.AllDatabases()).Single();

        await Should.ThrowAsync<ArgumentException>(
            () => eventStore.AdvanceHighWaterMarkToLatestAsync(database, null, 0, Token));

        var red = (await eventStore.AdvanceHighWaterMarkToLatestAsync(database, "Red", 0, Token)).Single();
        red.TenantId.ShouldBe("Red");
        red.Outcome.ShouldBe(HighWaterAdvanceOutcome.Advanced);

        (await readMarkAsync("HighWaterMark:Red")).ShouldBe(await maxSeqIdAsync("Red"));
        (await readMarkAsync("HighWaterMark:Blue")).ShouldBeNull();
    }

    private static async Task appendAsync(DocumentStore store, string tenant, int count)
    {
        await using var session = store.LightweightSession(new SessionOptions { TenantId = tenant });
        var events = new object[count];
        events[0] = new QuestStarted($"{tenant} Quest");
        for (var i = 1; i < count; i++) events[i] = new MonsterSlain($"M{i}", i);
        session.Events.StartStream(Guid.NewGuid(), events);
        await session.SaveChangesAsync(Token);
    }

    private static async Task<long> maxSeqIdAsync(string tenant)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Token);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"SELECT MAX(seq_id) FROM [{Schema}].[pc_events] WHERE tenant_id = @t;";
        cmd.Parameters.AddWithValue("@t", tenant);
        return (long)(await cmd.ExecuteScalarAsync(Token))!;
    }

    private static async Task<long?> readMarkAsync(string name)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Token);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"SELECT last_seq_id FROM [{Schema}].[pc_event_progression] WHERE name = @name;";
        cmd.Parameters.AddWithValue("@name", name);
        return await cmd.ExecuteScalarAsync(Token) as long?;
    }

    private static async Task executeAsync(string sql)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Token);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(Token);
    }
}
