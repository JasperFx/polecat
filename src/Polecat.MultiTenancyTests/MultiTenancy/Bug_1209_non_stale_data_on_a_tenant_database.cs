using JasperFx;
using JasperFx.Core;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Polecat.Linq;
using Polecat.Storage;
using Polecat.TestUtils;

namespace Polecat.Tests.MultiTenancy;

/// <summary>
///     #1209. <c>QueryForNonStaleData</c> polled progress through <see cref="StoreOptions.ConnectionString" />, the
///     store's own database, rather than the database of the session running the query. Under database-per-tenant
///     tenancy that is somebody else's: the first tenant's database under <c>MultiTenantedDatabases</c> (#514),
///     and the control database, which has no event tables, under <c>MultiTenantedMasterTable</c>.
/// </summary>
public class Bug_1209_non_stale_data_on_a_tenant_database : IClassFixture<Bug1209DatabasesFixture>
{
    private const string TenantA = "nonstale_tenant_a";
    private const string TenantB = "nonstale_tenant_b";

    internal static readonly string DbA = ConnectionSource.Scoped("nonstale_a");
    internal static readonly string DbB = ConnectionSource.Scoped("nonstale_b");
    internal static readonly string DbControl = ConnectionSource.Scoped("nonstale_control");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string ConnectionFor(string db) => ConnectionSource.ConnectionStringFor(db);

    private static void ConfigureBasics(StoreOptions opts, string schema)
    {
        opts.DatabaseSchemaName = schema;
        opts.AutoCreateSchemaObjects = AutoCreate.All;
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
        opts.Projections.Add<TenantTallyProjection>(ProjectionLifecycle.Async);
    }

    private static async Task<DocumentStore> BuildStoreAsync(bool masterTable)
    {
        var schema = "nonstale_" + Guid.NewGuid().ToString("N")[..8];

        DocumentStore store;
        if (masterTable)
        {
            store = DocumentStore.For(opts =>
            {
                ConfigureBasics(opts, schema);
                opts.MultiTenantedMasterTable(ConnectionFor(DbControl), schema);
            });

            var tenancy = (MasterTableTenancy)store.Options.Tenancy!;
            await tenancy.AddDatabaseRecordAsync(TenantA, ConnectionFor(DbA), Ct);
            await tenancy.AddDatabaseRecordAsync(TenantB, ConnectionFor(DbB), Ct);
        }
        else
        {
            // No top level connection string, so the store's is the first tenant's database (#514)
            store = DocumentStore.For(opts =>
            {
                ConfigureBasics(opts, schema);
                opts.MultiTenantedDatabases(tenancy =>
                {
                    tenancy.AddTenant(TenantA, ConnectionFor(DbA));
                    tenancy.AddTenant(TenantB, ConnectionFor(DbB));
                });
            });
        }

        foreach (var tenant in new[] { TenantA, TenantB })
        {
            await store.Options.Tenancy!.GetDatabase(tenant).ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
        }

        return store;
    }

    private static async Task<Guid> AppendAsync(DocumentStore store, string tenantId, int count)
    {
        var id = Guid.NewGuid();
        await using var session = store.LightweightSession(new SessionOptions { TenantId = tenantId });

        session.Events.StartStream(id, new TenantCounted());
        for (var i = 1; i < count; i++)
        {
            session.Events.Append(id, new TenantCounted());
        }

        await session.SaveChangesAsync(Ct);
        return id;
    }

    private static async Task RunDaemonToCompletionAsync(DocumentStore store, string tenantId)
    {
        using var daemon = await store.BuildProjectionDaemonAsync(tenantId);
        await daemon.StartAllAsync();
        await daemon.WaitForNonStaleData(30.Seconds());
        await daemon.StopAllAsync();
    }

    /// <summary>
    ///     Tenant B has events no daemon has projected, so a query for tenant B has something to wait for. The probe
    ///     used to look at tenant A's database, which has no events and so nothing to wait for, and the query
    ///     returned at once; or at the control database, which has no event table.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task a_query_waits_for_its_own_tenant_database(bool masterTable)
    {
        using var store = await BuildStoreAsync(masterTable);
        await AppendAsync(store, TenantB, 3);

        await using var query = store.QuerySession(new SessionOptions { TenantId = TenantB });
        await Should.ThrowAsync<TimeoutException>(() => query.Query<TenantTally>()
            .QueryForNonStaleData(1.Seconds())
            .ToListAsync(Ct));
    }

    /// <summary>
    ///     Tenant B is caught up and tenant A is not. A query for tenant B has nothing to wait for, where the probe
    ///     used to wait on tenant A's database until it timed out.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task a_query_is_not_held_to_another_tenant_database(bool masterTable)
    {
        using var store = await BuildStoreAsync(masterTable);
        await AppendAsync(store, TenantA, 2);
        var id = await AppendAsync(store, TenantB, 3);

        await RunDaemonToCompletionAsync(store, TenantB);

        await using var query = store.QuerySession(new SessionOptions { TenantId = TenantB });
        var tallies = await query.Query<TenantTally>()
            .QueryForNonStaleData(10.Seconds())
            .ToListAsync(Ct);

        tallies.ShouldHaveSingleItem().Id.ShouldBe(id);
        tallies.Single().Count.ShouldBe(3);
    }
}

/// <summary>Creates the class's databases once and drops them after, as <see cref="TenantDatabasesFixture" /> does.</summary>
public class Bug1209DatabasesFixture : IAsyncLifetime
{
    private static readonly string[] Databases =
    [
        Bug_1209_non_stale_data_on_a_tenant_database.DbA,
        Bug_1209_non_stale_data_on_a_tenant_database.DbB,
        Bug_1209_non_stale_data_on_a_tenant_database.DbControl
    ];

    public async ValueTask InitializeAsync()
    {
        await DropAsync();

        await using var conn = new SqlConnection(ConnectionSource.MasterConnectionString);
        await conn.OpenAsync();

        foreach (var db in Databases)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"IF DB_ID('{db}') IS NULL CREATE DATABASE [{db}];";
            await cmd.ExecuteNonQueryAsync();
        }

        SqlConnection.ClearAllPools();
    }

    public ValueTask DisposeAsync() => new(DropAsync());

    private static async Task DropAsync()
    {
        SqlConnection.ClearAllPools();

        await using var conn = new SqlConnection(ConnectionSource.MasterConnectionString);
        await conn.OpenAsync();

        foreach (var db in Databases)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                IF DB_ID('{db}') IS NOT NULL
                BEGIN
                    ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                    DROP DATABASE [{db}];
                END
                """;
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
