using Polecat.Linq;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.StrongTypedId;

public record struct OrderItemId(int Value);

public class OrderItem
{
    public OrderItemId Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

// #1280: assignment, store, insert, update, load, delete by document, Where and OrderBy are StrongTypedDocumentIdCompliance's. What stays is what that suite leaves to the stores:
// the identity map, delete by id, IsOneOf, bulk insert and Polecat's own CheckExistsAsync query.
[Collection("integration")]
public class int_based_document_operations : IntegrationContext
{
    public int_based_document_operations(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "strong_int"; });
    }

    [Fact]
    public async Task use_within_identity_map()
    {
        await using var session = theStore.IdentitySession();
        var item = new OrderItem { Name = "Identity" };
        session.Store(item);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        var first = await session.LoadAsync<OrderItem>(item.Id.Value, TestContext.Current.CancellationToken);
        var second = await session.LoadAsync<OrderItem>(item.Id.Value, TestContext.Current.CancellationToken);

        first.ShouldNotBeNull();
        ReferenceEquals(first, second).ShouldBeTrue();
    }

    [Fact]
    public async Task delete_by_id()
    {
        await using var session = theStore.LightweightSession();
        var item = new OrderItem { Name = "Delete" };
        session.Store(item);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var session2 = theStore.LightweightSession();
        session2.Delete<OrderItem>(item.Id.Value);
        await session2.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<OrderItem>(item.Id.Value, TestContext.Current.CancellationToken);
        loaded.ShouldBeNull();
    }

    [Fact]
    public async Task use_in_LINQ_is_one_of()
    {
        await using var session = theStore.LightweightSession();
        var i1 = new OrderItem { Name = "One" };
        var i2 = new OrderItem { Name = "Two" };
        var i3 = new OrderItem { Name = "Three" };
        session.Store(i1);
        session.Store(i2);
        session.Store(i3);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var results = await query.Query<OrderItem>()
            .Where(x => x.Id.IsOneOf(i1.Id, i2.Id, i3.Id))
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);
    }

    [Fact]
    public async Task check_exists_with_wrapper_id()
    {
        await using var session = theStore.LightweightSession();
        var item = new OrderItem { Name = "Exists" };
        session.Store(item);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        (await query.CheckExistsAsync<OrderItem>(item.Id.Value, TestContext.Current.CancellationToken)).ShouldBeTrue();
        (await query.CheckExistsAsync<OrderItem>(999999, TestContext.Current.CancellationToken)).ShouldBeFalse();
    }
}
