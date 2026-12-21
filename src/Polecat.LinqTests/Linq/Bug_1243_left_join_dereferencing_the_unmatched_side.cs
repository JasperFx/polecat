using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class Bug1243Customer
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
}

public class Bug1243Address
{
    public string City { get; set; } = "";
}

public class Bug1243Order
{
    public Guid Id { get; set; }
    public Guid CustomerId { get; set; }
    public string Status { get; set; } = "";
    public decimal Amount { get; set; }
    public Bug1243Address? ShipTo { get; set; }
}

public record Bug1243Row(string Customer, string? Status);

/// <summary>
///     #1243: a join's result selector runs over the materialized documents, and the side with no match is null. A
///     selector that dereferenced it, <c>(c, o) =&gt; new { c.Name, o!.Status }</c>, threw
///     <see cref="NullReferenceException" /> for every row without a match. Marten translates the selector to SQL,
///     where a missing side reads as <c>NULL</c>, so the same query answered there. The missing side now reads as
///     null in Polecat too: each member or method read through it is the default of its type.
/// </summary>
public class Bug_1243_left_join_dereferencing_the_unmatched_side : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly Guid Alice = Guid.NewGuid();
    private static readonly Guid Charlie = Guid.NewGuid();

    private async Task<IQuerySession> seedAsync()
    {
        ConfigureStore(_ => { });

        await using (var session = theStore.LightweightSession())
        {
            session.Store(new Bug1243Customer { Id = Alice, Name = "Alice" });

            // Charlie has no orders
            session.Store(new Bug1243Customer { Id = Charlie, Name = "Charlie" });

            session.Store(new Bug1243Order
            {
                Id = Guid.NewGuid(), CustomerId = Alice, Status = "Shipped", Amount = 100m,
                ShipTo = new Bug1243Address { City = "Austin" }
            });

            // An order whose customer does not exist, for the right join
            session.Store(new Bug1243Order { Id = Guid.NewGuid(), CustomerId = Guid.NewGuid(), Status = "Orphaned" });

            await session.SaveChangesAsync(Ct);
        }

        return theStore.QuerySession();
    }

    [Fact]
    public async Task left_join_reads_a_member_of_the_unmatched_side_as_null()
    {
        await using var query = await seedAsync();

        var rows = await query.Query<Bug1243Customer>()
            .LeftJoin(query.Query<Bug1243Order>(), c => c.Id, o => o.CustomerId,
                (c, o) => new Bug1243Row(c.Name, o!.Status))
            .ToListAsync(Ct);

        rows.OrderBy(x => x.Customer).ShouldBe([
            new Bug1243Row("Alice", "Shipped"),
            new Bug1243Row("Charlie", null)
        ]);
    }

    [Fact]
    public async Task left_join_into_an_anonymous_type_with_nested_members_and_method_calls()
    {
        await using var query = await seedAsync();

        var rows = await query.Query<Bug1243Customer>()
            .LeftJoin(query.Query<Bug1243Order>(), c => c.Id, o => o.CustomerId,
                (c, o) => new
                {
                    c.Name,
                    Status = o!.Status.ToUpperInvariant(),
                    City = o.ShipTo!.City,
                    Amount = o.Amount,
                    NullableAmount = (decimal?)o.Amount
                })
            .ToListAsync(Ct);

        var charlie = rows.Single(x => x.Name == "Charlie");
        charlie.Status.ShouldBeNull();
        charlie.City.ShouldBeNull();
        charlie.Amount.ShouldBe(0m);
        charlie.NullableAmount.ShouldBeNull();

        var alice = rows.Single(x => x.Name == "Alice");
        alice.Status.ShouldBe("SHIPPED");
        alice.City.ShouldBe("Austin");
        alice.Amount.ShouldBe(100m);
        alice.NullableAmount.ShouldBe(100m);
    }

    [Fact]
    public async Task left_join_with_a_null_check_of_its_own_is_unchanged()
    {
        await using var query = await seedAsync();

        var rows = await query.Query<Bug1243Customer>()
            .LeftJoin(query.Query<Bug1243Order>(), c => c.Id, o => o.CustomerId,
                (c, o) => new Bug1243Row(c.Name, o == null ? "none" : o.Status))
            .ToListAsync(Ct);

        rows.OrderBy(x => x.Customer).ShouldBe([
            new Bug1243Row("Alice", "Shipped"),
            new Bug1243Row("Charlie", "none")
        ]);
    }

    [Fact]
    public async Task right_join_reads_a_member_of_the_unmatched_outer_side_as_null()
    {
        await using var query = await seedAsync();

        var rows = await query.Query<Bug1243Customer>()
            .RightJoin(query.Query<Bug1243Order>(), c => c.Id, o => o.CustomerId,
                (c, o) => new Bug1243Row(c!.Name, o.Status))
            .ToListAsync(Ct);

        rows.OrderBy(x => x.Status).ShouldBe([
            new Bug1243Row(null!, "Orphaned"),
            new Bug1243Row("Alice", "Shipped")
        ]);
    }
}
