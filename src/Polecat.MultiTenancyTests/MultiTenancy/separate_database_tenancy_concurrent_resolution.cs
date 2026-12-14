using JasperFx;
using JasperFx.Events;
using Polecat.Storage;

namespace Polecat.Tests.MultiTenancy;

/// <summary>
///     #1218 (marten#6291): <c>SeparateDatabaseTenancy</c> cached each tenant's <see cref="PolecatDatabase" /> in a
///     plain <c>Dictionary</c>, inserted on the first resolution of the tenant. Sessions, read-your-writes
///     (<c>FindDatabaseForTenantAsync</c>) and the daemon and coordinator (<c>AllDatabases()</c>) all resolve tenants,
///     and at the same time, so two of them could each build a database for one tenant. The daemon then advanced one
///     instance's <c>Tracker</c> while read-your-writes waited on the other, and the dictionary itself could be
///     corrupted.
/// </summary>
/// <remarks>
///     In memory: <c>PolecatDatabase</c>'s constructor only parses the connection string, so nothing here connects,
///     and the tenant databases are never created.
/// </remarks>
public class separate_database_tenancy_concurrent_resolution
{
    private const int TenantCount = 200;
    private const int Threads = 16;
    private const int Trials = 20;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Never opened: these databases need not exist
    private static string ConnectionStringFor(string name) =>
        ConnectionSource.ConnectionStringFor(ConnectionSource.Scoped($"concurrent_{name}"));

    private static DocumentStore buildStore(string[] tenants)
    {
        var options = new StoreOptions
        {
            ConnectionString = ConnectionStringFor("main"),
            AutoCreateSchemaObjects = AutoCreate.None,
            DatabaseSchemaName = "concurrent_tenancy"
        };

        options.MultiTenantedDatabases(tenancy =>
        {
            foreach (var tenant in tenants)
            {
                tenancy.AddTenant(tenant, ConnectionStringFor(tenant));
            }
        });

        return new DocumentStore(options);
    }

    [Fact]
    public async Task concurrent_first_resolution_builds_one_database_per_tenant()
    {
        var tenants = Enumerable.Range(0, TenantCount).Select(i => $"tenant{i}").ToArray();

        for (var trial = 0; trial < Trials; trial++)
        {
            await using var store = buildStore(tenants);
            var tenancy = store.Options.Tenancy!;
            var eventStore = (IEventStore)store;

            using var barrier = new Barrier(Threads);
            var seen = new System.Collections.Concurrent.ConcurrentBag<(string Tenant, object Database)>();

            await Task.WhenAll(Enumerable.Range(0, Threads).Select(thread => Task.Run(async () =>
            {
                // Each thread asks for the tenants in its own order, the way unrelated requests would
                var order = tenants.OrderBy(_ => Random.Shared.Next()).ToArray();
                barrier.SignalAndWait(Ct);

                foreach (var tenant in order)
                {
                    switch (thread % 3)
                    {
                        // A session
                        case 0:
                            seen.Add((tenant, tenancy.GetDatabase(tenant)));
                            break;

                        // Read-your-writes
                        case 1:
                            seen.Add((tenant, (await eventStore.FindDatabaseForTenantAsync(tenant, Ct))!));
                            break;

                        // The daemon and the coordinator
                        default:
                            var all = await eventStore.AllDatabases();
                            all.Count.ShouldBe(TenantCount);
                            seen.Add((tenant, tenancy.GetDatabase(tenant)));
                            break;
                    }
                }
            }, Ct)));

            foreach (var group in seen.GroupBy(x => x.Tenant))
            {
                group.Select(x => x.Database).Distinct(ReferenceEqualityComparer.Instance).Count()
                    .ShouldBe(1, $"trial {trial}: tenant {group.Key} got more than one database");
            }

            // The daemon and read-your-writes see the very instances everything else was handed
            var daemonDatabases = await eventStore.AllDatabases();
            daemonDatabases.Count.ShouldBe(TenantCount);
            foreach (var tenant in tenants)
            {
                var database = tenancy.GetDatabase(tenant);
                daemonDatabases.ShouldContain(x => ReferenceEquals(x, database));
                (await eventStore.FindDatabaseForTenantAsync(tenant, Ct)).ShouldBeSameAs(database);
                seen.First(x => x.Tenant == tenant).Database.ShouldBeSameAs(database);
            }
        }
    }

    [Fact]
    public async Task a_tenant_resolves_to_one_database_whatever_the_case_of_its_id()
    {
        await using var store = buildStore(["Tenant1", "tenant2"]);
        var tenancy = store.Options.Tenancy!;

        var database = tenancy.GetDatabase("TENANT1");
        tenancy.GetDatabase("tenant1").ShouldBeSameAs(database);
        tenancy.GetDatabase("Tenant1").ShouldBeSameAs(database);
        (await tenancy.FindDatabaseAsync("tenant1", Ct)).ShouldBeSameAs(database);

        // Named for the tenant as registered, whichever spelling asked first
        database.Identifier.ShouldBe("Polecat_Tenant1");

        tenancy.AllDatabases().Count.ShouldBe(2);
        tenancy.AllDatabases()[0].ShouldBeSameAs(database);
    }
}
