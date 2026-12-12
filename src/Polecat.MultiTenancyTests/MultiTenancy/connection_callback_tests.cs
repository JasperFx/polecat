using System.Security;
using JasperFx;
using JasperFx.Core;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Polecat.Linq;
using Polecat.Storage;
using Polecat.TestUtils;

namespace Polecat.Tests.MultiTenancy;

/// <summary>
///     #1206 (from wolverine#6397): <see cref="StoreOptions.ConfigureConnections" /> runs on every connection Polecat
///     makes from a connection string. The connection strings here carry no user and no password, and the callback
///     supplies the login as a <see cref="SqlCredential" />, which SqlClient keeps on the connection and never in the
///     string, as it does an access token. So a connection Polecat makes without the callback fails to log in, and
///     every path these facts drive (schema migration through Weasel, sessions, LINQ, appends, the async daemon,
///     cleaning, tenant databases and the master table's own database) proves it got the callback.
/// </summary>
public class connection_callback_tests : IClassFixture<ConnectionCallbackDatabasesFixture>
{
    private const string TenantA = "cb_tenant_a";
    private const string TenantB = "cb_tenant_b";

    internal static readonly string DbA = ConnectionSource.Scoped("conn_cb_a");
    internal static readonly string DbB = ConnectionSource.Scoped("conn_cb_b");
    internal static readonly string ControlDb = ConnectionSource.Scoped("conn_cb_control");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string NewSchema() => "conn_cb_" + Guid.NewGuid().ToString("N")[..8];

    /// <summary>A connection string for <paramref name="database" /> with the user and password taken out.</summary>
    private static string WithoutLogin(string? database = null)
    {
        var builder = new SqlConnectionStringBuilder(database == null
            ? ConnectionSource.ConnectionString
            : ConnectionSource.ConnectionStringFor(database));
        builder.Remove("User ID");
        builder.Remove("Password");
        return builder.ConnectionString;
    }

    private static readonly SqlCredential Login = buildCredential();

    private static SqlCredential buildCredential()
    {
        var builder = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString);
        var password = new SecureString();
        foreach (var c in builder.Password) password.AppendChar(c);
        password.MakeReadOnly();
        return new SqlCredential(builder.UserID, password);
    }

    private int _callbacks;

    private void ConfigureBasics(StoreOptions opts, string schema, bool withCallback = true)
    {
        opts.DatabaseSchemaName = schema;
        opts.AutoCreateSchemaObjects = AutoCreate.All;
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
        opts.Projections.Add<TenantTallyProjection>(ProjectionLifecycle.Async);

        if (withCallback)
        {
            opts.ConfigureConnections(connection =>
            {
                Interlocked.Increment(ref _callbacks);
                connection.Credential = Login;
            });
        }
    }

    [Fact]
    public void the_callback_is_exposed_and_a_null_one_is_refused()
    {
        var options = new StoreOptions();
        options.ConnectionConfiguration.ShouldBeNull();

        Action<SqlConnection> callback = _ => { };
        options.ConfigureConnections(callback);
        options.ConnectionConfiguration.ShouldBeSameAs(callback);

        Should.Throw<ArgumentNullException>(() => options.ConfigureConnections(null!));
    }

    [Fact]
    public async Task without_the_callback_these_connection_strings_cannot_log_in()
    {
        await using var store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = WithoutLogin();
            ConfigureBasics(opts, NewSchema(), withCallback: false);
        });

        await using var session = store.LightweightSession();
        session.Store(new CallbackDoc { Id = Guid.NewGuid(), Name = "nope" });

        var ex = await Should.ThrowAsync<SqlException>(() => session.SaveChangesAsync(Ct));
        ex.Number.ShouldBe(18456); // Login failed
    }

    [Fact]
    public async Task every_connection_to_a_single_database_gets_the_callback()
    {
        var schema = NewSchema();
        await using var store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = WithoutLogin();
            ConfigureBasics(opts, schema);
        });

        try
        {
            // Weasel's migration
            await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

            await exerciseAsync(store, null);

            // The cleaner opens connections of its own
            await store.Advanced.Clean.DeleteAllDocumentsAsync(Ct);
            await using (var query = store.QuerySession())
            {
                (await query.Query<CallbackDoc>().CountAsync(Ct)).ShouldBe(0);
            }

            _callbacks.ShouldBeGreaterThan(0);
        }
        finally
        {
            await store.Advanced.Clean.CompletelyRemoveAllAsync(Ct);
        }
    }

    [Fact]
    public async Task tenant_databases_of_a_static_tenancy_get_the_callback()
    {
        var schema = NewSchema();
        await using var store = DocumentStore.For(opts =>
        {
            ConfigureBasics(opts, schema);
            opts.MultiTenantedDatabases(tenancy =>
            {
                tenancy.AddTenant(TenantA, WithoutLogin(DbA));
                tenancy.AddTenant(TenantB, WithoutLogin(DbB));
            });
        });

        try
        {
            foreach (var database in await store.Options.Tenancy!.BuildDatabasesAsync(Ct))
            {
                await database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
            }

            await exerciseAsync(store, TenantA);
            await exerciseAsync(store, TenantB);
        }
        finally
        {
            await store.Advanced.Clean.CompletelyRemoveAllAsync(Ct);
        }
    }

    [Fact]
    public async Task the_master_table_and_its_tenant_databases_get_the_callback()
    {
        var schema = NewSchema();
        await using var store = DocumentStore.For(opts =>
        {
            ConfigureBasics(opts, schema);
            opts.MultiTenantedMasterTable(WithoutLogin(ControlDb), schema);
        });

        try
        {
            var tenancy = (MasterTableTenancy)store.Options.Tenancy!;
            await tenancy.AddDatabaseRecordAsync(TenantA, WithoutLogin(DbA), Ct);
            await tenancy.AddDatabaseRecordAsync(TenantB, WithoutLogin(DbB), Ct);

            foreach (var database in await tenancy.BuildDatabasesAsync())
            {
                await database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
            }

            await exerciseAsync(store, TenantA);
            await exerciseAsync(store, TenantB);
        }
        finally
        {
            await store.Advanced.Clean.CompletelyRemoveAllAsync(Ct);
        }
    }

    /// <summary>
    ///     A document write and reads, a LINQ query, an event append and an async projection run by the daemon,
    ///     against one tenant's database (or the store's own when <paramref name="tenantId" /> is null).
    /// </summary>
    private static async Task exerciseAsync(DocumentStore store, string? tenantId)
    {
        var sessionOptions = new SessionOptions { TenantId = tenantId ?? StorageConstants.DefaultTenantId };
        var docId = Guid.NewGuid();
        var streamId = Guid.NewGuid();

        await using (var session = store.LightweightSession(sessionOptions))
        {
            session.Store(new CallbackDoc { Id = docId, Name = "Callback " + tenantId });
            session.Events.StartStream<TenantTally>(streamId, new TenantCounted(), new TenantCounted());
            await session.SaveChangesAsync(Ct);
        }

        await using (var query = store.QuerySession(sessionOptions))
        {
            (await query.LoadAsync<CallbackDoc>(docId, Ct)).ShouldNotBeNull().Name.ShouldBe("Callback " + tenantId);
            (await query.Query<CallbackDoc>().Where(x => x.Name == "Callback " + tenantId).CountAsync(Ct)).ShouldBe(1);
            (await query.Events.FetchStreamAsync(streamId, token: Ct)).Count.ShouldBe(2);
        }

        var database = tenantId == null
            ? store.Database
            : store.Options.Tenancy!.GetDatabase(tenantId);

        using var daemon = tenantId == null
            ? await store.BuildProjectionDaemonAsync()
            : await store.BuildProjectionDaemonAsync(tenantId);
        await daemon.StartAllAsync();
        try
        {
            await database.WaitForNonStaleProjectionDataAsync(30.Seconds());
        }
        finally
        {
            await daemon.StopAllAsync();
        }

        await using (var query = store.QuerySession(sessionOptions))
        {
            (await query.LoadAsync<TenantTally>(streamId, Ct)).ShouldNotBeNull().Count.ShouldBe(2);
        }
    }

    public class CallbackDoc
    {
        public Guid Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }
}

public class ConnectionCallbackDatabasesFixture : IAsyncLifetime
{
    private static readonly string[] Databases =
        [connection_callback_tests.DbA, connection_callback_tests.DbB, connection_callback_tests.ControlDb];

    public async ValueTask InitializeAsync()
    {
        await DropDatabasesAsync();

        await using var conn = new SqlConnection(ConnectionSource.MasterConnectionString);
        await conn.OpenAsync();

        foreach (var db in Databases)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"IF DB_ID('{db}') IS NULL CREATE DATABASE [{db}];";
            await cmd.ExecuteNonQueryAsync();
        }
    }

    public ValueTask DisposeAsync() => new(DropDatabasesAsync());

    private static async Task DropDatabasesAsync()
    {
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
