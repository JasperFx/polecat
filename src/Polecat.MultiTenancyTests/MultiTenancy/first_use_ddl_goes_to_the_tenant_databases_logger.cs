using JasperFx;
using Microsoft.Data.SqlClient;
using Polecat.Storage;
using Polecat.TestUtils;
using Weasel.Core.Migrations;
using Weasel.SqlServer.MultiTenancy;

namespace Polecat.Tests.MultiTenancy;

public class TenantLoggedDdlDoc
{
    public Guid Id { get; set; }
}

/// <summary>
///     #1214 (fisher#755): under database-per-tenant tenancy, a tenant database's first-use DDL goes to that
///     database's <c>MigrationLogger</c>, and the master table's DDL goes to the store database's.
/// </summary>
/// <remarks>
///     Each store has a control database as its own, so neither tenant database shares the store database's
///     ensurer. The loggers are set after the store is built, and nothing applies the configured schema first.
/// </remarks>
public class first_use_ddl_goes_to_the_tenant_databases_logger : IClassFixture<FirstUseDdlDatabasesFixture>
{
    private const string TenantA = "fudl_tenant_a";
    private const string TenantB = "fudl_tenant_b";

    internal static readonly string DbA = ConnectionSource.Scoped("fudl_a");
    internal static readonly string DbB = ConnectionSource.Scoped("fudl_b");
    internal static readonly string DbControl = ConnectionSource.Scoped("fudl_control");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string ConnectionFor(string db) => ConnectionSource.ConnectionStringFor(db);

    private static void configureBasics(StoreOptions opts, string schema)
    {
        opts.DatabaseSchemaName = schema;
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
    }

    private static string newSchema() => "fudl_" + Guid.NewGuid().ToString("N")[..8];

    private static async Task storeAsync(DocumentStore store, string tenantId)
    {
        await using var session = store.LightweightSession(new SessionOptions { TenantId = tenantId });
        session.Store(new TenantLoggedDdlDoc { Id = Guid.NewGuid() });
        await session.SaveChangesAsync(Ct);
    }

    [Fact]
    public async Task a_static_tenant_databases_first_use_ddl_goes_to_its_own_logger()
    {
        using var store = DocumentStore.For(opts =>
        {
            configureBasics(opts, newSchema());
            opts.ConnectionString = ConnectionFor(DbControl);
            opts.MultiTenantedDatabases(tenancy =>
            {
                tenancy.AddTenant(TenantA, ConnectionFor(DbA));
                tenancy.AddTenant(TenantB, ConnectionFor(DbB));
            });
        });

        var storeDdl = new StringWriter();
        var tenantADdl = new StringWriter();
        var tenantBDdl = new StringWriter();
        store.Database.MigrationLogger = new DefaultMigrationLogger(storeDdl);
        store.Options.Tenancy!.GetDatabase(TenantA).MigrationLogger = new DefaultMigrationLogger(tenantADdl);
        store.Options.Tenancy!.GetDatabase(TenantB).MigrationLogger = new DefaultMigrationLogger(tenantBDdl);

        await storeAsync(store, TenantB);

        tenantBDdl.ToString().ShouldContain("pc_doc_tenantloggedddldoc");
        tenantADdl.ToString().ShouldBeEmpty();
        storeDdl.ToString().ShouldBeEmpty();
    }

    [Fact]
    public async Task a_master_table_tenant_databases_first_use_ddl_goes_to_its_own_logger()
    {
        using var store = DocumentStore.For(opts =>
        {
            configureBasics(opts, newSchema());
            opts.MultiTenantedMasterTable(ConnectionFor(DbControl));
        });

        var controlDdl = new StringWriter();
        store.Database.MigrationLogger = new DefaultMigrationLogger(controlDdl);

        var tenancy = (MasterTableTenancy)store.Options.Tenancy!;
        await tenancy.AddDatabaseRecordAsync(TenantA, ConnectionFor(DbA), Ct);

        // The control table is created on the tenancy's first use, into the store's own database
        controlDdl.ToString().ShouldContain(SqlServerMasterTenantTableDialect.DefaultTableName);

        var tenantDdl = new StringWriter();
        ((ITenancy)tenancy).GetDatabase(TenantA).MigrationLogger = new DefaultMigrationLogger(tenantDdl);

        await storeAsync(store, TenantA);

        tenantDdl.ToString().ShouldContain("pc_doc_tenantloggedddldoc");
        controlDdl.ToString().ShouldNotContain("pc_doc_tenantloggedddldoc");
    }
}

/// <summary>Creates the class's databases once and drops them after, as <see cref="Bug1209DatabasesFixture" /> does.</summary>
public class FirstUseDdlDatabasesFixture : IAsyncLifetime
{
    private static readonly string[] Databases =
    [
        first_use_ddl_goes_to_the_tenant_databases_logger.DbA,
        first_use_ddl_goes_to_the_tenant_databases_logger.DbB,
        first_use_ddl_goes_to_the_tenant_databases_logger.DbControl
    ];

    public async ValueTask InitializeAsync()
    {
        await dropAsync();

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

    public ValueTask DisposeAsync() => new(dropAsync());

    private static async Task dropAsync()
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
