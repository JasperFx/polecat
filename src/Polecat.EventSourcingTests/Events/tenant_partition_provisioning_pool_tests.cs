using JasperFx;
using JasperFx.Events;
using Microsoft.Data.SqlClient;
using Polecat.Tests.Harness;
using Polecat.TestUtils;

namespace Polecat.Tests.Events;

public record PoolProvisioningHappened(int Number);

/// <summary>
///     #1297: many first saves for new tenants arriving at once on a tenant-partitioned store.
/// </summary>
/// <remarks>
///     Provisioning a tenant takes the migration lock on a connection of its own and registers and SPLITs on
///     a second one. When every provisioner opened its lock connection first and then waited for the lock,
///     the waiters held the pool while the one holding the lock needed another connection to do its work, so
///     more new tenants than <c>Max Pool Size</c> at once ran the pool dry and failed with a pool timeout. The
///     pool is kept tiny here so that the shape is certain rather than a matter of load.
/// </remarks>
[Collection("tenant-partitioning")]
public class tenant_partition_provisioning_pool_tests : IAsyncLifetime
{
    private const string Schema = "pt_pool";
    private const int MaxPoolSize = 5;
    private const int NewTenants = 16;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        await TestSchema.DropSchemaTablesAsync(Schema);
        await PartitionTestCleanup.DropEventsPartitionObjectsAsync();
        await TestSchema.DropSequencesAsync(Schema);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task more_concurrent_new_tenants_than_the_pool_holds_all_save()
    {
        var connectionString = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
        {
            MaxPoolSize = MaxPoolSize,
            // Its own pool, so nothing else in the process shares or drains it.
            ApplicationName = $"pt_pool_{Guid.NewGuid():N}"
        }.ConnectionString;

        using var store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = connectionString;
            opts.DatabaseSchemaName = Schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.EventGraph.UseTenantPartitionedEvents = true;
        });

        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);

        var tenants = Enumerable.Range(0, NewTenants).Select(i => $"pool_tenant_{i}").ToArray();
        var streams = tenants.ToDictionary(t => t, _ => Guid.NewGuid());

        using var go = new Barrier(NewTenants);
        var saves = tenants.Select(tenant => Task.Run(async () =>
        {
            go.SignalAndWait(Token);

            await using var session = store.LightweightSession(new SessionOptions { TenantId = tenant });
            session.Events.StartStream(streams[tenant], new PoolProvisioningHappened(1));
            await session.SaveChangesAsync(Token);
        }, Token)).ToArray();

        // Every save, not just the first failure, so a red run shows how many the pool turned away.
        var failures = new List<Exception>();
        foreach (var save in saves)
        {
            try
            {
                await save;
            }
            catch (Exception e)
            {
                failures.Add(e);
            }
        }

        failures.ShouldBeEmpty(string.Join(Environment.NewLine, failures.Select(x => x.Message).Distinct()));

        foreach (var tenant in tenants)
        {
            await using var query = store.QuerySession(new SessionOptions { TenantId = tenant });
            (await query.Events.FetchStreamAsync(streams[tenant], token: Token)).Count.ShouldBe(1);
        }
    }
}
