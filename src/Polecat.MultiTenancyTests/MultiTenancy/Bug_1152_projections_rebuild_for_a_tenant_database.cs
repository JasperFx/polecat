using JasperFx;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Spectre.Console;

namespace Polecat.Tests.MultiTenancy;

/// <summary>
///     #1152: <c>projections rebuild -p {projection} -t {tenant}</c> on a database-per-tenant store printed
///     "Starting to rebuild projections {projection} in Polecat_{tenant}", then "Errors detected". JasperFx resolves
///     <c>--tenant</c> to the database that holds the tenant and builds the daemon with that database's identifier;
///     Polecat read the identifier as a tenant id and found no such tenant. Run through <c>RunJasperFxCommands</c>,
///     the way the reporter ran it.
/// </summary>
public class Bug_1152_projections_rebuild_for_a_tenant_database : IClassFixture<Bug1152DatabasesFixture>
{
    private const string TenantA = "rebuild_tenant_a";
    private const string TenantB = "rebuild_tenant_b";

    internal static readonly string DbA = ConnectionSource.Scoped("bug1152_a");
    internal static readonly string DbB = ConnectionSource.Scoped("bug1152_b");

    private readonly string _schema = "bug1152_" + Guid.NewGuid().ToString("N")[..8];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private void configure(StoreOptions opts)
    {
        opts.DatabaseSchemaName = _schema;
        opts.AutoCreateSchemaObjects = AutoCreate.All;
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;

        // Predefined databases, as in the report
        opts.MultiTenantedDatabases(tenancy =>
        {
            tenancy.AddTenant(TenantA, ConnectionSource.ConnectionStringFor(DbA));
            tenancy.AddTenant(TenantB, ConnectionSource.ConnectionStringFor(DbB));
        });

        opts.Projections.Add<TenantTallyProjection>(ProjectionLifecycle.Async);
    }

    private async Task<(int ExitCode, string Output)> runAsync(params string[] arguments)
    {
        var writer = new StringWriter();
        var console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Ansi = AnsiSupport.No,
            ColorSystem = ColorSystemSupport.NoColors,
            Out = new AnsiConsoleOutput(writer)
        });
        console.Profile.Width = 500;

        var original = AnsiConsole.Console;
        AnsiConsole.Console = console;
        try
        {
            var exitCode = await Host.CreateDefaultBuilder()
                .ConfigureServices(services => services.AddPolecat(configure))
                .RunJasperFxCommands(["projections", ..arguments]);

            return (exitCode, writer.ToString());
        }
        finally
        {
            AnsiConsole.Console = original;
        }
    }

    private static async Task<TenantTally?> tallyAsync(DocumentStore store, string tenantId, Guid id)
    {
        await using var session = store.QuerySession(new SessionOptions { TenantId = tenantId });
        return await session.LoadAsync<TenantTally>(id, Ct);
    }

    [Fact]
    public async Task rebuild_for_one_tenant_rebuilds_that_tenants_database()
    {
        using var store = DocumentStore.For(configure);

        var streamA = Guid.NewGuid();
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = TenantA }))
        {
            session.Events.StartStream(streamA, new TenantCounted(), new TenantCounted(), new TenantCounted());
            await session.SaveChangesAsync(Ct);
        }

        var streamB = Guid.NewGuid();
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = TenantB }))
        {
            session.Events.StartStream(streamB, new TenantCounted());
            await session.SaveChangesAsync(Ct);
        }

        // No daemon has run, so nothing is projected until the rebuild does it
        (await tallyAsync(store, TenantA, streamA)).ShouldBeNull();

        var (exitCode, output) = await runAsync("rebuild", "-p", "TenantTally", "-t", TenantA);

        output.ShouldContain($"Starting to rebuild projections TenantTally in Polecat_{TenantA}");
        output.ShouldNotContain("Errors detected");
        exitCode.ShouldBe(0, output);

        (await tallyAsync(store, TenantA, streamA)).ShouldNotBeNull().Count.ShouldBe(3);

        // Only the tenant asked for
        (await tallyAsync(store, TenantB, streamB)).ShouldBeNull();
    }
}

public class Bug1152DatabasesFixture : IAsyncLifetime
{
    private static readonly string[] Databases =
        [Bug_1152_projections_rebuild_for_a_tenant_database.DbA, Bug_1152_projections_rebuild_for_a_tenant_database.DbB];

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
