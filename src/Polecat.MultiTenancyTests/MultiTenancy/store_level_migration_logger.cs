using JasperFx;
using Microsoft.Data.SqlClient;
using Polecat.Storage;
using Polecat.TestUtils;
using Weasel.Core.Migrations;
using Weasel.SqlServer.MultiTenancy;

namespace Polecat.Tests.MultiTenancy;

public class StoreLoggedDdlDoc
{
    public Guid Id { get; set; }
}

public record StoreLoggedDdlEvent(string Name);

/// <summary>
///     #1215 (fisher#757): <c>StoreOptions.MigrationLogger</c> is the migration logger of every database the store
///     builds, tenant databases included.
/// </summary>
/// <remarks>
///     <para>
///         Every <c>PolecatDatabase</c> used to be built with a new <see cref="DefaultMigrationLogger" /> over the
///         console. Since #1214 first-use DDL goes to the database's logger, but under database-per-tenant setting
///         <c>store.Database.MigrationLogger</c> reached one database, and a tenant resolved at runtime always wrote to
///         the console.
///     </para>
///     <para>
///         The logger is a <see cref="DefaultMigrationLogger" /> over a <see cref="StringWriter" />, as in
///         <c>first_use_ddl_goes_to_the_tenant_databases_logger</c>, so failure semantics are the default ones.
///         Nothing applies the configured schema first: all of the DDL below comes from first use.
///     </para>
/// </remarks>
public class store_level_migration_logger : IClassFixture<StoreLevelLoggerDatabasesFixture>
{
    private const string TenantA = "sllog_tenant_a";
    private const string TenantB = "sllog_tenant_b";

    internal static readonly string DbA = ConnectionSource.Scoped("sllog_a");
    internal static readonly string DbB = ConnectionSource.Scoped("sllog_b");
    internal static readonly string DbControl = ConnectionSource.Scoped("sllog_control");

    private readonly StringWriter _ddl = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string ConnectionFor(string db) => ConnectionSource.ConnectionStringFor(db);

    private static string newSchema() => "sllog_" + Guid.NewGuid().ToString("N")[..8];

    private static void configureBasics(StoreOptions opts)
    {
        opts.DatabaseSchemaName = newSchema();
        opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
    }

    private static async Task storeAsync(DocumentStore store, string tenantId)
    {
        await using var session = store.LightweightSession(new SessionOptions { TenantId = tenantId });
        session.Store(new StoreLoggedDdlDoc { Id = Guid.NewGuid() });
        session.Events.StartStream(Guid.NewGuid(), new StoreLoggedDdlEvent("a"));
        await session.SaveChangesAsync(Ct);
    }

    [Fact]
    public void the_default_is_weasels_default_logger()
    {
        new StoreOptions().MigrationLogger.ShouldBeOfType<DefaultMigrationLogger>();

        using var store = DocumentStore.For(ConnectionSource.ConnectionString);
        store.Database.MigrationLogger.ShouldBeOfType<DefaultMigrationLogger>();
    }

    [Fact]
    public void a_null_logger_is_refused()
    {
        Should.Throw<ArgumentNullException>(() => new StoreOptions().MigrationLogger = null!);
    }

    [Fact]
    public async Task every_static_tenant_database_writes_its_first_use_ddl_to_the_store_logger()
    {
        var logger = new DefaultMigrationLogger(_ddl);

        using var store = DocumentStore.For(opts =>
        {
            configureBasics(opts);
            opts.ConnectionString = ConnectionFor(DbControl);
            opts.MultiTenantedDatabases(tenancy =>
            {
                tenancy.AddTenant(TenantA, ConnectionFor(DbA));
                tenancy.AddTenant(TenantB, ConnectionFor(DbB));
            });
            opts.MigrationLogger = logger;
        });

        store.Database.MigrationLogger.ShouldBeSameAs(logger);
        store.Options.Tenancy!.AllDatabases().Count.ShouldBe(2);
        foreach (var database in store.Options.Tenancy!.AllDatabases())
        {
            database.MigrationLogger.ShouldBeSameAs(logger);
        }

        foreach (var tenant in new[] { TenantA, TenantB })
        {
            _ddl.GetStringBuilder().Clear();

            await storeAsync(store, tenant);

            _ddl.ToString().ShouldContain("pc_doc_storeloggedddldoc", customMessage: tenant);
            _ddl.ToString().ShouldContain("pc_streams", customMessage: tenant);
        }
    }

    /// <remarks>
    ///     The case nothing else could reach: the tenant's database is built when the tenant is first resolved, after
    ///     the store is, so there was no handle to set a logger on beforehand. The control table is the store
    ///     database's, and its DDL lands in the same logger.
    /// </remarks>
    [Fact]
    public async Task a_tenant_added_at_runtime_writes_its_first_use_ddl_to_the_store_logger()
    {
        var connectionString = ConnectionFor(DbControl);
        var ddl = _ddl;

        var options = new StoreOptions();
        configureBasics(options);

        #region sample_polecat_store_level_migration_logger

        options.MultiTenantedMasterTable(connectionString);

        // Every database this store builds writes its migration DDL here, including the database of a tenant added
        // at runtime
        options.MigrationLogger = new DefaultMigrationLogger(ddl);

        #endregion

        using var store = new DocumentStore(options);

        var tenancy = (MasterTableTenancy)store.Options.Tenancy!;
        await tenancy.AddDatabaseRecordAsync(TenantA, ConnectionFor(DbA), Ct);
        _ddl.ToString().ShouldContain(SqlServerMasterTenantTableDialect.DefaultTableName);

        _ddl.GetStringBuilder().Clear();
        await storeAsync(store, TenantA);

        ((ITenancy)tenancy).GetDatabase(TenantA).MigrationLogger.ShouldBeSameAs(store.Options.MigrationLogger);
        _ddl.ToString().ShouldContain("pc_doc_storeloggedddldoc");
        _ddl.ToString().ShouldContain("pc_streams");
    }

    [Fact]
    public async Task one_databases_own_logger_still_overrides_the_store_logger_for_that_database()
    {
        using var store = DocumentStore.For(opts =>
        {
            configureBasics(opts);
            opts.ConnectionString = ConnectionFor(DbControl);
            opts.MultiTenantedDatabases(tenancy =>
            {
                tenancy.AddTenant(TenantA, ConnectionFor(DbA));
                tenancy.AddTenant(TenantB, ConnectionFor(DbB));
            });
            opts.MigrationLogger = new DefaultMigrationLogger(_ddl);
        });

        var tenantBDdl = new StringWriter();
        store.Options.Tenancy!.GetDatabase(TenantB).MigrationLogger = new DefaultMigrationLogger(tenantBDdl);

        await storeAsync(store, TenantB);
        await storeAsync(store, TenantA);

        tenantBDdl.ToString().ShouldContain("pc_doc_storeloggedddldoc");
        _ddl.ToString().ShouldContain("pc_doc_storeloggedddldoc");
        store.Options.Tenancy!.GetDatabase(TenantA).MigrationLogger.ShouldBeSameAs(store.Options.MigrationLogger);
    }
}

/// <summary>Creates the class's databases once and drops them after, as <see cref="FirstUseDdlDatabasesFixture" /> does.</summary>
public class StoreLevelLoggerDatabasesFixture : IAsyncLifetime
{
    private static readonly string[] Databases =
    [
        store_level_migration_logger.DbA,
        store_level_migration_logger.DbB,
        store_level_migration_logger.DbControl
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
