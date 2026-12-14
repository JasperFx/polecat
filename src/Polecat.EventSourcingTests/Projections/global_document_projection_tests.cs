using JasperFx;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Polecat.Linq;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Projections;

// #1223: the single global document pattern, after HotelManagement's SalesReport

#region sample_polecat_global_document_events

public record FolioSettled(Guid BookingId, decimal TotalCharges);

public record FolioRefunded(Guid BookingId, decimal Amount);

#endregion

#region sample_polecat_global_document_projection

public class SalesReport
{
    // The one well-known identity. Every contributing event maps to it
    public const string TheReport = "sales";

    public string Id { get; set; } = TheReport;
    public decimal TotalRevenue { get; set; }
    public int TransactionCount { get; set; }
    public decimal AverageBookingValue { get; set; }
}

public partial class SalesReportProjection : MultiStreamProjection<SalesReport, string>
{
    public SalesReportProjection()
    {
        // One Identity() rule per contributing event type, all naming the same document.
        // A common interface or base type on the events would need just one rule
        Identity<FolioSettled>(_ => SalesReport.TheReport);
        Identity<FolioRefunded>(_ => SalesReport.TheReport);
    }

    public void Apply(FolioSettled e, SalesReport report)
    {
        report.TotalRevenue += e.TotalCharges;
        report.TransactionCount++;
        report.AverageBookingValue = Math.Round(report.TotalRevenue / report.TransactionCount, 2);
    }

    public void Apply(FolioRefunded e, SalesReport report)
    {
        report.TotalRevenue -= e.Amount;
        report.AverageBookingValue = Math.Round(report.TotalRevenue / report.TransactionCount, 2);
    }
}

#endregion

[Collection("integration")]
public class global_document_projection_tests : IntegrationContext
{
    public global_document_projection_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static async Task<SalesReport?> readAsync(IQuerySession session, CancellationToken cancellation)
    {
        #region sample_polecat_reading_global_document

        var report = await session.LoadAsync<SalesReport>(SalesReport.TheReport, cancellation);

        #endregion

        return report;
    }

    [Fact]
    public async Task every_contributing_event_lands_on_the_one_document()
    {
        await StoreOptions(opts =>
        {
            // Its own schema: the daemon's high-water mark is per events table (#791)
            opts.DatabaseSchemaName = "global_document";

            #region sample_polecat_registering_global_document_projection

            // Async: the daemon is the only writer of the one row every contributing event updates
            opts.Projections.Add<SalesReportProjection>(ProjectionLifecycle.Async);

            #endregion
        });

        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream(Guid.NewGuid(), new FolioSettled(Guid.NewGuid(), 300m));
            session.Events.StartStream(Guid.NewGuid(), new FolioSettled(Guid.NewGuid(), 500m));
            await session.SaveChangesAsync(Token);
        }

        await using (var session = theStore.LightweightSession())
        {
            var refunded = Guid.NewGuid();
            session.Events.StartStream(refunded, new FolioSettled(refunded, 400m));
            session.Events.Append(refunded, new FolioRefunded(refunded, 100m));
            await session.SaveChangesAsync(Token);
        }

        using (var daemon = (IProjectionDaemon)await theStore.BuildProjectionDaemonAsync())
        {
            await daemon.StartAllAsync();
            await daemon.CatchUpAsync(TimeSpan.FromSeconds(60), CancellationToken.None);
            await daemon.StopAllAsync();
        }

        await using var query = theStore.QuerySession();
        var report = await readAsync(query, Token);

        report.ShouldNotBeNull();
        report.TransactionCount.ShouldBe(3);
        report.TotalRevenue.ShouldBe(1100m);
        report.AverageBookingValue.ShouldBe(366.67m);

        (await query.Query<SalesReport>().CountAsync(Token)).ShouldBe(1);
    }
}

public class global_document_projection_under_conjoined_tenancy : IAsyncLifetime
{
    private const string Schema = "global_document_conjoined";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await TestSchema.DropSchemaTablesAsync(Schema);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task each_tenant_gets_its_own_copy_of_the_document()
    {
        using var store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = Schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;

            #region sample_polecat_global_document_under_conjoined_tenancy

            // The projected documents follow the events: each tenant gets its own "sales" report
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.Projections.Add<SalesReportProjection>(ProjectionLifecycle.Async);

            #endregion
        });

        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);

        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "red" }))
        {
            red.Events.StartStream(Guid.NewGuid(), new FolioSettled(Guid.NewGuid(), 100m));
            red.Events.StartStream(Guid.NewGuid(), new FolioSettled(Guid.NewGuid(), 200m));
            await red.SaveChangesAsync(Token);
        }

        await using (var blue = store.LightweightSession(new SessionOptions { TenantId = "blue" }))
        {
            blue.Events.StartStream(Guid.NewGuid(), new FolioSettled(Guid.NewGuid(), 50m));
            await blue.SaveChangesAsync(Token);
        }

        using (var daemon = (IProjectionDaemon)await store.BuildProjectionDaemonAsync())
        {
            await daemon.StartAllAsync();
            await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(60));
        }

        await using var redQuery = store.QuerySession(new SessionOptions { TenantId = "red" });
        var redReport = await redQuery.LoadAsync<SalesReport>(SalesReport.TheReport, Token);
        redReport.ShouldNotBeNull();
        redReport.TotalRevenue.ShouldBe(300m);
        redReport.TransactionCount.ShouldBe(2);

        await using var blueQuery = store.QuerySession(new SessionOptions { TenantId = "blue" });
        var blueReport = await blueQuery.LoadAsync<SalesReport>(SalesReport.TheReport, Token);
        blueReport.ShouldNotBeNull();
        blueReport.TotalRevenue.ShouldBe(50m);
        blueReport.TransactionCount.ShouldBe(1);
    }
}
