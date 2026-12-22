using JasperFx;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

// Dedicated test models for GroupJoin tests to avoid cross-test interference
public class JoinCustomer
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public string City { get; set; } = "";
}

public class JoinOrder
{
    public Guid Id { get; set; }
    public Guid CustomerId { get; set; }
    public string Status { get; set; } = "";
    public decimal Amount { get; set; }
}

public class JoinEmployee
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public string City { get; set; } = "";
}

public class group_join_tests : OneOffConfigurationsContext
{
    private Guid _aliceId;
    private Guid _bobId;
    private Guid _charlieId;

    private async Task StoreSeedDataAsync()
    {
        ConfigureStore(_ => { });

        _aliceId = Guid.NewGuid();
        _bobId = Guid.NewGuid();
        _charlieId = Guid.NewGuid();

        await using var session = theStore.LightweightSession();

        session.Store(new JoinCustomer { Id = _aliceId, Name = "Alice", City = "Seattle" });
        session.Store(new JoinCustomer { Id = _bobId, Name = "Bob", City = "Portland" });
        session.Store(new JoinCustomer { Id = _charlieId, Name = "Charlie", City = "Seattle" });

        // Alice has 2 orders, Bob has 1, Charlie has 0
        session.Store(new JoinOrder { Id = Guid.NewGuid(), CustomerId = _aliceId, Status = "Shipped", Amount = 100m });
        session.Store(new JoinOrder { Id = Guid.NewGuid(), CustomerId = _aliceId, Status = "Pending", Amount = 250m });
        session.Store(new JoinOrder { Id = Guid.NewGuid(), CustomerId = _bobId, Status = "Delivered", Amount = 50m });

        // Employees in various cities (for cross-type join tests)
        session.Store(new JoinEmployee { Id = Guid.NewGuid(), Name = "Eve", City = "Seattle" });
        session.Store(new JoinEmployee { Id = Guid.NewGuid(), Name = "Frank", City = "Portland" });
        session.Store(new JoinEmployee { Id = Guid.NewGuid(), Name = "Grace", City = "Denver" });

        await session.SaveChangesAsync();
    }

    [Fact]
    public async Task inner_join_full_entity_projection()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();

        var results = await query.Query<JoinCustomer>()
            .GroupJoin(query.Query<JoinOrder>(),
                c => c.Id, o => o.CustomerId,
                (c, orders) => new { Customer = c, orders })
            .SelectMany(x => x.orders, (x, o) => new { x.Customer, Order = o })
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);

        var aliceOrders = results.Where(r => r.Customer.Name == "Alice").ToList();
        aliceOrders.Count.ShouldBe(2);
        aliceOrders.ShouldAllBe(r => r.Customer.Id == _aliceId);
        aliceOrders.Select(r => r.Order.Amount).OrderBy(a => a).ShouldBe([100m, 250m]);

        var bobRow = results.First(r => r.Customer.Name == "Bob");
        bobRow.Order.CustomerId.ShouldBe(_bobId);
    }

    [Fact]
    public async Task select_outer_only_properties()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();

        // Result selector only references outer entity properties, no inner fields
        var results = await query.Query<JoinCustomer>()
            .GroupJoin(query.Query<JoinOrder>(),
                c => c.Id, o => o.CustomerId,
                (c, orders) => new { c, orders })
            .SelectMany(x => x.orders, (x, o) => new { x.c.Name, x.c.City })
            .ToListAsync(TestContext.Current.CancellationToken);

        // One row per matching join pair (Alice:2, Bob:1) = 3
        results.Count.ShouldBe(3);
        results.Count(r => r.City == "Seattle").ShouldBe(2);
        results.Count(r => r.City == "Portland").ShouldBe(1);
    }

    [Fact]
    public async Task left_join_with_nullable_cast()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();

        // LEFT JOIN with null-safe amount access (adapted from Marten's (decimal?)o.Amount pattern)
        var results = await query.Query<JoinCustomer>()
            .GroupJoin(query.Query<JoinOrder>(),
                c => c.Id, o => o.CustomerId,
                (c, orders) => new { c, orders })
            .SelectMany(x => x.orders.DefaultIfEmpty(),
                (x, o) => new { CustomerName = x.c.Name, OrderAmount = o != null ? o.Amount : 0m })
            .ToListAsync(TestContext.Current.CancellationToken);

        // Alice:2, Bob:1, Charlie:1 (null inner) = 4
        results.Count.ShouldBe(4);
        results.Count(r => r.CustomerName == "Alice").ShouldBe(2);
        results.Count(r => r.CustomerName == "Bob").ShouldBe(1);
        results.Count(r => r.CustomerName == "Charlie").ShouldBe(1);

        // Charlie's row should have 0 amount (null guard)
        var charlieRow = results.First(r => r.CustomerName == "Charlie");
        charlieRow.OrderAmount.ShouldBe(0m);
    }
}
