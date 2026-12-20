using System.Data.Common;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Polecat.EntityFrameworkCore.Tests;

/// <summary>Counts the SELECTs a DbContext sends against the ef_orders table.</summary>
public class EfOrderQueryCounter : DbCommandInterceptor
{
    public static readonly EfOrderQueryCounter Instance = new();

    private int _count;

    public int Count => _count;

    public void Reset() => Interlocked.Exchange(ref _count, 0);

    public override InterceptionResult<DbDataReader> ReaderExecuting(DbCommand command, CommandEventData eventData,
        InterceptionResult<DbDataReader> result)
    {
        countQuery(command);
        return result;
    }

    public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand command,
        CommandEventData eventData, InterceptionResult<DbDataReader> result,
        CancellationToken cancellationToken = default)
    {
        countQuery(command);
        return ValueTask.FromResult(result);
    }

    private void countQuery(DbCommand command)
    {
        var sql = command.CommandText.TrimStart();
        if (sql.StartsWith("SELECT", StringComparison.OrdinalIgnoreCase)
            && sql.Contains("ef_orders", StringComparison.Ordinal))
        {
            Interlocked.Increment(ref _count);
        }
    }
}

public class CountingOrdersDbContext : DbContext
{
    public CountingOrdersDbContext(DbContextOptions<CountingOrdersDbContext> options) : base(options)
    {
    }

    public DbSet<Order> Orders => Set<Order>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        optionsBuilder.AddInterceptors(EfOrderQueryCounter.Instance);
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(entity =>
        {
            entity.ToTable("ef_orders");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id");
            entity.Property(e => e.CustomerName).HasColumnName("customer_name").HasMaxLength(200);
            entity.Property(e => e.TotalAmount).HasColumnName("total_amount").HasColumnType("decimal(18,2)");
            entity.Property(e => e.ItemCount).HasColumnName("item_count");
            entity.Property(e => e.IsShipped).HasColumnName("is_shipped");
            entity.Property(e => e.IsCancelled).HasColumnName("is_cancelled");
        });
    }
}

public class CountingOrderAggregate : EfCoreSingleStreamProjection<Order, CountingOrdersDbContext>
{
    public CountingOrderAggregate()
    {
        IncludeType<OrderPlaced>();
        IncludeType<OrderShipped>();
    }

    protected override Order? ApplyEvent(Order? snapshot, Guid identity, IEvent @event,
        CountingOrdersDbContext dbContext, IQuerySession session)
    {
        switch (@event.Data)
        {
            case OrderPlaced placed:
                return new Order
                {
                    Id = placed.OrderId,
                    CustomerName = placed.CustomerName,
                    TotalAmount = placed.Amount,
                    ItemCount = placed.Items
                };

            case OrderShipped when snapshot != null:
                snapshot.IsShipped = true;
                break;
        }

        return snapshot;
    }
}

/// <summary>
///     marten#6345 (markotny). The EF Core projection storage loaded the existing aggregates of a page with one
///     <c>FindAsync</c> round trip per id, so rebuilds were bound by round trips. It now loads them with one query
///     per thousand ids.
/// </summary>
public class Bug_6345_ef_aggregates_load_one_query_per_chunk : IAsyncLifetime
{
    private DocumentStore _store = null!;

    public async ValueTask InitializeAsync()
    {
        _store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.DatabaseSchemaName = "efcore_bug_6345";

            opts.Projections.Add<CountingOrderAggregate, Order, CountingOrdersDbContext>(
                opts, new CountingOrderAggregate(), ProjectionLifecycle.Inline);
        });

        await _store.Database.ApplyAllConfiguredChangesToDatabaseAsync();
        await EfCoreTestHelper.EnsureEfCoreTablesAsync<TestDbContext>(ConnectionSource.ConnectionString);
    }

    public ValueTask DisposeAsync()
    {
        _store?.Dispose();
        return default;
    }

    [Fact]
    public async Task loads_existing_aggregates_with_one_query_instead_of_one_per_stream()
    {
        var orderIds = await shipExistingOrdersAsync(20);

        EfOrderQueryCounter.Instance.Count.ShouldBe(1);
        (await shippedCountAsync(orderIds)).ShouldBe(orderIds.Length);
    }

    [Fact]
    public async Task loads_more_aggregates_than_one_chunk_with_one_query_per_chunk()
    {
        // The storage queries 1,000 ids at a time
        var orderIds = await shipExistingOrdersAsync(1001);

        EfOrderQueryCounter.Instance.Count.ShouldBe(2);
        (await shippedCountAsync(orderIds)).ShouldBe(orderIds.Length);
    }

    /// <summary>
    ///     Starts one order stream per id, then appends to all of them in a single session, so the inline
    ///     projection has to load every existing aggregate at once. Only the second save is counted.
    /// </summary>
    private async Task<Guid[]> shipExistingOrdersAsync(int count)
    {
        var token = TestContext.Current.CancellationToken;
        var orderIds = Enumerable.Range(0, count).Select(_ => Guid.NewGuid()).ToArray();

        await using (var session = _store.LightweightSession())
        {
            foreach (var orderId in orderIds)
            {
                session.Events.StartStream(orderId, new OrderPlaced(orderId, "Erin", 10m, 1));
            }

            await session.SaveChangesAsync(token);
        }

        EfOrderQueryCounter.Instance.Reset();

        await using (var session = _store.LightweightSession())
        {
            foreach (var orderId in orderIds)
            {
                session.Events.Append(orderId, new OrderShipped(orderId));
            }

            await session.SaveChangesAsync(token);
        }

        return orderIds;
    }

    private static async Task<int> shippedCountAsync(Guid[] orderIds)
    {
        var token = TestContext.Current.CancellationToken;

        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(token);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            "SELECT COUNT(*) FROM ef_orders WHERE is_shipped = 1 AND id IN (SELECT CAST(value AS uniqueidentifier) FROM OPENJSON(@ids))";
        cmd.Parameters.Add(new SqlParameter("@ids", System.Data.SqlDbType.NVarChar)
        {
            Value = System.Text.Json.JsonSerializer.Serialize(orderIds)
        });
        return (int)(await cmd.ExecuteScalarAsync(token))!;
    }
}
