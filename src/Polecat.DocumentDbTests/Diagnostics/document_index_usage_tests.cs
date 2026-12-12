using JasperFx.Core.Reflection;
using Polecat.Linq;
using JasperFx.Documents;
using Microsoft.Data.SqlClient;
using Polecat.Tests.Harness;
using Shouldly;
using Xunit;

namespace Polecat.Tests.Diagnostics;

/// <summary>
///     #1162 (jasperfx#1319): what the shared <c>DocumentIndexUsageCompliance</c> leaves to each store, because
///     usage counters are the engine's — that SQL Server does count, that its window is the instance's start, and
///     that a login which may not read the statistics still gets the index list.
/// </summary>
public class document_index_usage_tests: OneOffConfigurationsContext
{
    public class Shipment
    {
        public Guid Id { get; set; }
        public string Tracking { get; set; } = string.Empty;
        public int Weight { get; set; }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly string ShipmentType = typeof(Shipment).FullNameInCode();

    private IDocumentStoreDiagnostics configure()
    {
        ConfigureStore(opts => opts.Schema.For<Shipment>()
            .UniqueIndex(x => x.Tracking)
            .Index(x => x.Weight));

        return (IDocumentStoreDiagnostics)theStore;
    }

    [Fact]
    public async Task a_read_through_an_index_is_counted_and_the_window_is_the_instance_start()
    {
        var diagnostics = configure();

        await using (var session = theStore.LightweightSession())
        {
            session.Store(new Shipment { Id = Guid.NewGuid(), Tracking = "T-1", Weight = 5 });
            session.Store(new Shipment { Id = Guid.NewGuid(), Tracking = "T-2", Weight = 7 });
            await session.SaveChangesAsync(Ct);
        }

        var before = (await diagnostics.DescribeIndexUsageAsync(ShipmentType, Ct)).ShouldNotBeNull();
        var tracking = before.Indexes.Single(x => x.Name.Contains("tracking", StringComparison.OrdinalIgnoreCase));
        tracking.IsUnique.ShouldBeTrue();
        tracking.Definition.ShouldStartWith("CREATE UNIQUE NONCLUSTERED INDEX");

        // Seek through the unique index a few times
        await using (var query = theStore.QuerySession())
        {
            for (var i = 0; i < 3; i++)
            {
                (await query.Query<Shipment>().Where(x => x.Tracking == "T-1").ToListAsync(Ct)).Count.ShouldBe(1);
            }
        }

        var after = (await diagnostics.DescribeIndexUsageAsync(ShipmentType, Ct)).ShouldNotBeNull();
        after.Engine.ShouldBe("SqlServer");
        after.WindowStart.ShouldNotBeNull();
        after.WindowStart!.Value.ShouldBeLessThan(DateTimeOffset.UtcNow.AddMinutes(1));
        after.Note.ShouldBeNull();

        var read = after.Indexes.Single(x => x.Name == tracking.Name);
        read.Scans.ShouldNotBeNull();
        read.Scans!.Value.ShouldBeGreaterThan(tracking.Scans ?? 0);
        read.LastUsed.ShouldNotBeNull();
        read.SizeBytes.ShouldNotBeNull();
        read.SizeBytes!.Value.ShouldBeGreaterThan(0);

        // Two inserts maintained every index on the table
        after.Indexes.Single(x => x.IsPrimaryKey).WritesSinceWindowStart!.Value.ShouldBeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task an_unknown_type_is_null_and_a_table_not_yet_created_says_so()
    {
        var diagnostics = configure();
        await theStore.Advanced.Clean.CompletelyRemoveAllAsync(Ct);

        (await diagnostics.DescribeIndexUsageAsync("No.Such.Document", Ct)).ShouldBeNull();

        var report = (await diagnostics.DescribeIndexUsageAsync(ShipmentType, Ct)).ShouldNotBeNull();
        report.Indexes.ShouldBeEmpty();
        report.Note.ShouldNotBeNull().ShouldContain("has not been created yet");
    }

    /// <summary>
    ///     A login without <c>VIEW DATABASE PERFORMANCE STATE</c> is refused by the dynamic management views (Msg
    ///     262, 297 or 300), and still gets the list of indexes, with null numbers and a note saying why.
    /// </summary>
    /// <remarks>
    ///     A real login rather than <c>EXECUTE AS USER</c>: an impersonated database user is refused every
    ///     server-scoped object with Msg 15562, which is not what a low-privilege application sees. A login lives
    ///     at server scope, so its name is <see cref="ConnectionSource.Scoped" /> and every worker gets its own.
    /// </remarks>
    [Fact]
    public async Task a_login_that_cannot_read_the_statistics_still_gets_the_index_list()
    {
        configure();
        await using (var session = theStore.LightweightSession())
        {
            session.Store(new Shipment { Id = Guid.NewGuid(), Tracking = "T-1", Weight = 1 });
            await session.SaveChangesAsync(Ct);
        }

        var schema = theStore.Options.DatabaseSchemaName;
        var login = ConnectionSource.Scoped("index_usage_reader");
        var password = "Pc!" + Guid.NewGuid().ToString("N");

        await ServerLogins.DropAsync(login, Ct);
        await execAsync($"""
                         CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;
                         CREATE USER [{login}] FOR LOGIN [{login}];
                         GRANT SELECT ON SCHEMA::[{schema}] TO [{login}];
                         """);

        try
        {
            var restricted = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
            {
                UserID = login,
                Password = password,
                Pooling = false
            }.ConnectionString;

            await using var store = DocumentStore.For(opts =>
            {
                opts.ConnectionString = restricted;
                opts.DatabaseSchemaName = schema;
                opts.AutoCreateSchemaObjects = JasperFx.AutoCreate.None;
                opts.Schema.For<Shipment>().UniqueIndex(x => x.Tracking).Index(x => x.Weight);
            });

            var report = (await ((IDocumentStoreDiagnostics)store).DescribeIndexUsageAsync(ShipmentType, Ct))
                .ShouldNotBeNull();

            report.Note.ShouldNotBeNull().ShouldContain("PERFORMANCE STATE");
            report.WindowStart.ShouldBeNull();
            report.Indexes.ShouldContain(x => x.Name.Contains("tracking", StringComparison.OrdinalIgnoreCase) && x.IsUnique);
            report.Indexes.Single(x => x.IsPrimaryKey).IsUnique.ShouldBeTrue();
            report.Indexes.ShouldAllBe(x => x.Scans == null && x.SizeBytes == null && x.LastUsed == null
                                            && x.WritesSinceWindowStart == null);
        }
        finally
        {
            // #1202: the restricted login's session can outlive its closed connection on the server
            await ServerLogins.DropAsync(login, Ct);
        }

        static async Task execAsync(string sql)
        {
            await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
            await conn.OpenAsync(Ct);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync(Ct);
        }
    }

    /// <summary>
    ///     #1202: SQL Server refuses <c>DROP LOGIN</c> while the login has a session, and a session can outlive
    ///     the client's closed connection. The cleanup this class relies on has to drop a login that is still
    ///     logged in, which this holds open on purpose.
    /// </summary>
    [Fact]
    public async Task the_cleanup_drops_a_login_that_is_still_logged_in()
    {
        var login = ConnectionSource.Scoped("index_usage_live_session");
        var password = "Pc!" + Guid.NewGuid().ToString("N");

        await ServerLogins.DropAsync(login, Ct);
        await using (var admin = new SqlConnection(ConnectionSource.ConnectionString))
        {
            await admin.OpenAsync(Ct);
            await using var create = admin.CreateCommand();
            create.CommandText = $"""
                                  CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;
                                  CREATE USER [{login}] FOR LOGIN [{login}];
                                  """;
            await create.ExecuteNonQueryAsync(Ct);
        }

        await using var live = new SqlConnection(new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
        {
            UserID = login,
            Password = password,
            Pooling = false
        }.ConnectionString);
        await live.OpenAsync(Ct);

        await ServerLogins.DropAsync(login, Ct);

        await using var check = new SqlConnection(ConnectionSource.ConnectionString);
        await check.OpenAsync(Ct);
        await using var cmd = check.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM sys.server_principals WHERE name = N'{login}'";
        ((int)(await cmd.ExecuteScalarAsync(Ct))!).ShouldBe(0);
    }
}
