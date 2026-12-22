using JasperFx.Events;
using JasperFx.Events.ComplianceTests.DotNet;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.EntityFrameworkCore;

namespace Polecat.EntityFrameworkCore.Tests.Compliance;

#region Polecat's three EF projections over the shared logic

public class ComplianceOrderProjection : EfCoreSingleStreamProjection<ComplianceEfOrder, ComplianceEfDbContext>
{
    protected override ComplianceEfOrder? ApplyEvent(ComplianceEfOrder? snapshot, Guid identity, IEvent @event,
        ComplianceEfDbContext dbContext, IQuerySession session)
        => ComplianceEfProjections.ApplyOrder(snapshot, @event, dbContext);
}

public class ComplianceCustomerHistoryProjection
    : EfCoreMultiStreamProjection<ComplianceEfCustomerHistory, string, ComplianceEfDbContext>
{
    public ComplianceCustomerHistoryProjection()
    {
        Identity<ComplianceCustomerOrderPlaced>(ComplianceEfProjections.CustomerIdentity);
    }

    protected override ComplianceEfCustomerHistory? ApplyEvent(ComplianceEfCustomerHistory? snapshot, string identity,
        IEvent @event, ComplianceEfDbContext dbContext)
        => ComplianceEfProjections.ApplyCustomer(snapshot, identity, @event);
}

public class ComplianceOrderDetailProjection : EfCoreEventProjection<ComplianceEfDbContext>
{
    protected override async Task ProjectAsync(IEvent @event, ComplianceEfDbContext dbContext,
        IDocumentOperations operations, CancellationToken token)
    {
        await ComplianceEfProjections.ProjectDetailAsync(@event, dbContext, token);

        var log = ComplianceEfProjections.OrderLogFor(@event);
        if (log != null) operations.Store(log);
    }
}

#endregion

/// <summary>#1250: Polecat's side of the shared EF Core projection suites (jasperfx#1475).</summary>
public class PolecatEfCoreProjectionFixture : EfCoreProjectionComplianceFixture
{
    private static readonly string[] EfTables =
    [
        ComplianceEfDbContext.OrdersTable, "ef_compliance_order_summaries", "ef_compliance_customer_histories",
        "ef_compliance_order_details"
    ];

    private DocumentStore? _store;
    private IProjectionDaemon? _daemon;

    private DocumentStore Store => _store ?? throw new InvalidOperationException("BuildStoreAsync was not called");

    public override async Task BuildStoreAsync(EfComplianceProjection projection, ProjectionLifecycle lifecycle)
    {
        var schema =
            $"efcore_compliance_{projection.ToString().ToLowerInvariant()}_{lifecycle.ToString().ToLowerInvariant()}";

        _store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.DatabaseSchemaName = schema;

            switch (projection)
            {
                case EfComplianceProjection.SingleStream:
                    opts.Projections.Add<ComplianceOrderProjection, ComplianceEfOrder, ComplianceEfDbContext>(
                        opts, new ComplianceOrderProjection(), lifecycle);
                    break;

                case EfComplianceProjection.MultiStream:
                    opts.Projections
                        .Add<ComplianceCustomerHistoryProjection, ComplianceEfCustomerHistory, string,
                            ComplianceEfDbContext>(opts, new ComplianceCustomerHistoryProjection(), lifecycle);
                    break;

                case EfComplianceProjection.EventProjection:
                    opts.Projections.Add<ComplianceOrderDetailProjection, ComplianceEfDbContext>(
                        opts, new ComplianceOrderDetailProjection(), lifecycle);
                    break;
            }
        });

        await _store.Advanced.Clean.CompletelyRemoveAllAsync(Cancellation);
        await _store.Database.ApplyAllConfiguredChangesToDatabaseAsync();

        // The EF tables are EF's own, in the catalog's default schema, so they are created and emptied here
        await EfCoreTestHelper.EnsureEfCoreTablesAsync<ComplianceEfDbContext>(ConnectionSource.ConnectionString);
        await EfCoreTestHelper.CleanEfCoreTablesAsync(ConnectionSource.ConnectionString, EfTables);

        if (lifecycle == ProjectionLifecycle.Async)
        {
            _daemon = await _store.BuildProjectionDaemonAsync();
            await _daemon.StartAllAsync();
        }
    }

    public override async ValueTask DisposeAsync()
    {
        if (_daemon != null)
        {
            await _daemon.StopAllAsync();
            _daemon.Dispose();
        }

        _store?.Dispose();
    }

    public override async Task StartStreamAsync(Guid streamId, params object[] events)
    {
        await using var session = Store.LightweightSession();
        session.Events.StartStream(streamId, events);
        await session.SaveChangesAsync(Cancellation);
    }

    public override async Task AppendAsync(Guid streamId, params object[] events)
    {
        await using var session = Store.LightweightSession();
        session.Events.Append(streamId, events);
        await session.SaveChangesAsync(Cancellation);
    }

    public override async Task AppendInOneSaveAsync(IReadOnlyList<(Guid StreamId, object Event)> appends,
        bool startStreams)
    {
        await using var session = Store.LightweightSession();
        foreach (var (streamId, @event) in appends)
        {
            if (startStreams) session.Events.StartStream(streamId, @event);
            else session.Events.Append(streamId, @event);
        }

        await session.SaveChangesAsync(Cancellation);
    }

    public override Task WaitForProjectionsAsync()
        => _daemon == null
            ? Task.CompletedTask
            : Store.Database.WaitForNonStaleProjectionDataAsync(TimeSpan.FromSeconds(15));

    public override ComplianceEfDbContext CreateDbContext()
        => new(new DbContextOptionsBuilder<ComplianceEfDbContext>()
            .UseSqlServer(ConnectionSource.ConnectionString).Options);

    public override async Task<ComplianceEfOrder?> AggregateStreamAsync(Guid streamId)
    {
        await using var session = Store.QuerySession();
        return await session.Events.AggregateStreamAsync<ComplianceEfOrder>(streamId, token: Cancellation);
    }

    public override async Task<ComplianceEfOrderLog?> LoadOrderLogAsync(Guid id)
    {
        await using var session = Store.QuerySession();
        return await session.LoadAsync<ComplianceEfOrderLog>(id, Cancellation);
    }
}

public class inline_ef_core_projection_compliance : InlineEfCoreProjectionCompliance<PolecatEfCoreProjectionFixture>;

public class async_ef_core_projection_compliance : AsyncEfCoreProjectionCompliance<PolecatEfCoreProjectionFixture>;

public class live_ef_core_aggregation_compliance : LiveEfCoreAggregationCompliance<PolecatEfCoreProjectionFixture>;
