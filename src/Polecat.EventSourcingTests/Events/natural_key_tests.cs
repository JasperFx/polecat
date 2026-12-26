using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

#region Guid stream identity + Inline lifecycle

public class natural_key_inline_guid_tests : OneOffConfigurationsContext
{
    private async Task ConfigureAndApply()
    {
        ConfigureStore(opts =>
        {
            opts.Projections.Add<SingleStreamProjection<OrderAggregate, Guid>>(ProjectionLifecycle.Inline);
        });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync();
    }

    [Fact]
    public async Task fetch_for_writing_new_stream_by_natural_key()
    {
        await ConfigureAndApply();

        var orderNumber = new OrderNumber("ORD-DOES-NOT-EXIST");

        // #1131 (marten#6150): a key no stream has is a new stream, as an unknown stream id is
        await using var session = theStore.LightweightSession();
        var stream = await session.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber,
            TestContext.Current.CancellationToken);
        stream.Aggregate.ShouldBeNull();
        stream.StartingVersion.ShouldBe(0);
        stream.Id.ShouldNotBe(Guid.Empty);

        // The stream claims the key with the first event that sets it
        stream.AppendOne(new NkOrderCreated(orderNumber, "Alice"));
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.LightweightSession();
        (await query.Events.FetchLatest<OrderAggregate, OrderNumber>(orderNumber,
            TestContext.Current.CancellationToken))!.Id.ShouldBe(stream.Id);
    }

    [Fact]
    public async Task fetch_for_writing_existing_stream_by_natural_key()
    {
        await ConfigureAndApply();

        var streamId = Guid.NewGuid();
        var orderNumber = new OrderNumber("ORD-001");

        await using var session1 = theStore.LightweightSession();
        session1.Events.StartStream(streamId,
            new NkOrderCreated(orderNumber, "Alice"),
            new NkOrderItemAdded("Widget", 9.99m));
        await session1.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var session2 = theStore.LightweightSession();
        #region sample_polecat_fetch_for_writing_by_natural_key
        // FetchForWriting by the business identifier instead of stream id
        var stream = await session2.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);

        stream.Aggregate.ShouldNotBeNull();
        stream.Aggregate!.OrderNum.ShouldBe(orderNumber);

        // Append new events through the stream
        stream.AppendOne(new NkOrderItemAdded("Gadget", 19.99m));
        await session2.SaveChangesAsync(TestContext.Current.CancellationToken);
        #endregion
    }

    [Fact]
    public async Task fetch_latest_by_natural_key()
    {
        await ConfigureAndApply();

        var streamId = Guid.NewGuid();
        var orderNumber = new OrderNumber("ORD-003");

        await using var session1 = theStore.LightweightSession();
        session1.Events.StartStream(streamId,
            new NkOrderCreated(orderNumber, "Charlie"),
            new NkOrderItemAdded("Doohickey", 5.50m));
        await session1.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var session2 = theStore.LightweightSession();
        #region sample_polecat_fetch_latest_by_natural_key
        // Read-only access by natural key
        var aggregate = await session2.Events.FetchLatest<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);
        #endregion

        aggregate.ShouldNotBeNull();
        aggregate!.OrderNum.ShouldBe(orderNumber);
        aggregate.CustomerName.ShouldBe("Charlie");
        aggregate.TotalAmount.ShouldBe(5.50m);
    }

}

#endregion

#region Live lifecycle (aggregate built from events each time)

public class natural_key_live_tests : OneOffConfigurationsContext
{
    private async Task ConfigureAndApply()
    {
        ConfigureStore(opts =>
        {
            // Register as Inline so the natural key projection is created,
            // but FetchForWriting always replays from events anyway
            opts.Projections.Add<SingleStreamProjection<OrderAggregate, Guid>>(ProjectionLifecycle.Inline);
        });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync();
    }

    [Fact]
    public async Task live_fetch_for_writing_by_natural_key()
    {
        await ConfigureAndApply();

        var streamId = Guid.NewGuid();
        var orderNumber = new OrderNumber("ORD-LIVE-001");

        await using var session1 = theStore.LightweightSession();
        session1.Events.StartStream(streamId,
            new NkOrderCreated(orderNumber, "Frank"),
            new NkOrderItemAdded("Live Widget", 15.00m),
            new NkOrderItemAdded("Live Gadget", 25.00m));
        await session1.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var session2 = theStore.LightweightSession();
        var stream = await session2.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);

        stream.Aggregate.ShouldNotBeNull();
        stream.Aggregate!.OrderNum.ShouldBe(orderNumber);
        stream.Aggregate.CustomerName.ShouldBe("Frank");
        stream.Aggregate.TotalAmount.ShouldBe(40.00m);
        stream.StartingVersion.ShouldBe(3);
    }
}

#endregion

/* Six facts were retired from this file when Polecat enrolled NaturalKeyCompliance (#556): the
 * append-after-fetch round trip, the FetchLatest miss, exclusive writing, key mutation, and the two
 * string-identity fetches. The shared suite carries all six under the same names, plus the archive,
 * clean, conjoined-tenancy and rebuild facts this file never had.
 *
 * Two more went in #1280: natural_key_with_primitive_string_type, which is
 * natural_key_with_a_primitive_string_key (it never asserted the lookup row, whatever this comment used to
 * say), and live_fetch_latest_by_natural_key, which is fetch_latest_by_natural_key. Both registered the
 * aggregate Inline, as the suite does.
 *
 * What stays, and why none of it is duplication for its own sake:
 *
 *   fetch_for_writing_existing_stream_by_natural_key
 *   fetch_latest_by_natural_key   -- both ARE in the suite, and both stay because they carry the
 *                                    docs snippets mdsnippets pulls into the natural-key docs. A
 *                                    compiling, executing sample earns its one duplicate copy.
 *
 *   fetch_for_writing_new_stream_by_natural_key
 *                                 -- the MISS case, which the suite deliberately excludes. Polecat
 *                                    used to throw here; since #1131 it answers as Marten does, with
 *                                    a new stream at version 0 that claims the key once an event
 *                                    sets it.
 *
 *   live_fetch_for_writing_by_natural_key
 *                                 -- registered Inline despite its name. It stays because it pins
 *                                    StartingVersion on the FetchForWriting-by-natural-key overload that
 *                                    takes no expected version; the suite reads the version only through
 *                                    the expected-version overload.
 */
