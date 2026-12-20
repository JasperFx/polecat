using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Polecat.Linq;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Projections;

public readonly record struct SalesDay(DateOnly Value);

public record OrderPlacedOn(SalesDay Day, decimal Amount);

public class DailyOrderTotal
{
    public SalesDay Id { get; set; }
    public decimal Amount { get; set; }
    public int Orders { get; set; }

    public void Apply(OrderPlacedOn e)
    {
        Amount += e.Amount;
        Orders++;
    }
}

public partial class DailyOrderTotalProjection : MultiStreamProjection<DailyOrderTotal, SalesDay>
{
    public DailyOrderTotalProjection()
    {
        Identity<OrderPlacedOn>(x => x.Day);
    }
}

public class RawDailyOrderTotal
{
    public DateOnly Id { get; set; }
    public decimal Amount { get; set; }
    public int Orders { get; set; }

    public void Apply(OrderPlacedOn e)
    {
        Amount += e.Amount;
        Orders++;
    }
}

public partial class RawDailyOrderTotalProjection : MultiStreamProjection<RawDailyOrderTotal, DateOnly>
{
    public RawDailyOrderTotalProjection()
    {
        Identity<OrderPlacedOn>(x => x.Day.Value);
    }
}

/// <summary>
///     #1239 (marten#6341). A multi-stream projection keyed by a strong-typed day, <c>SalesDay(DateOnly)</c>, and by the
///     raw <see cref="DateOnly" /> (jasperfx#1458): one read model per day, in a <c>date</c> id column.
/// </summary>
public class date_only_projection_identity : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task appendAsync(DateOnly monday)
    {
        var tuesday = monday.AddDays(1);

        await using var session = theStore.LightweightSession();
        session.Events.StartStream(Guid.NewGuid(), new OrderPlacedOn(new SalesDay(monday), 10m),
            new OrderPlacedOn(new SalesDay(tuesday), 5m));
        session.Events.StartStream(Guid.NewGuid(), new OrderPlacedOn(new SalesDay(monday), 2.5m));
        await session.SaveChangesAsync(Ct);
    }

    private async Task rebuildAsync<TProjection>(ProjectionLifecycle lifecycle)
    {
        if (lifecycle != ProjectionLifecycle.Async) return;

        using var daemon = (IProjectionDaemon)await theStore.BuildProjectionDaemonAsync();
        await daemon.RebuildProjectionAsync<TProjection>(Ct);
    }

    [Theory]
    [InlineData(ProjectionLifecycle.Inline)]
    [InlineData(ProjectionLifecycle.Async)]
    public async Task one_document_per_day(ProjectionLifecycle lifecycle)
    {
        ConfigureStore(opts => opts.Projections.Add<DailyOrderTotalProjection>(lifecycle));

        var monday = new DateOnly(2026, 12, 21);
        await appendAsync(monday);
        await rebuildAsync<DailyOrderTotalProjection>(lifecycle);

        await using var query = theStore.QuerySession();
        var mondayTotal = (await query.LoadAsync<DailyOrderTotal>(new SalesDay(monday), Ct)).ShouldNotBeNull();
        mondayTotal.Amount.ShouldBe(12.5m);
        mondayTotal.Orders.ShouldBe(2);

        (await query.Query<DailyOrderTotal>().OrderBy(x => x.Id).Select(x => x.Orders).ToListAsync(Ct))
            .ShouldBe([2, 1]);
    }

    [Theory]
    [InlineData(ProjectionLifecycle.Inline)]
    [InlineData(ProjectionLifecycle.Async)]
    public async Task one_document_per_raw_day(ProjectionLifecycle lifecycle)
    {
        ConfigureStore(opts => opts.Projections.Add<RawDailyOrderTotalProjection>(lifecycle));

        var monday = new DateOnly(2026, 12, 21);
        await appendAsync(monday);
        await rebuildAsync<RawDailyOrderTotalProjection>(lifecycle);

        await using var query = theStore.QuerySession();
        var mondayTotal = (await query.LoadAsync<RawDailyOrderTotal>(monday, Ct)).ShouldNotBeNull();
        mondayTotal.Amount.ShouldBe(12.5m);
        mondayTotal.Orders.ShouldBe(2);

        (await query.Query<RawDailyOrderTotal>().OrderBy(x => x.Id).Select(x => x.Orders).ToListAsync(Ct))
            .ShouldBe([2, 1]);
    }
}
