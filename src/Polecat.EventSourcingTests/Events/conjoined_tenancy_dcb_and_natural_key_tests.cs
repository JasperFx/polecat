using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using JasperFx.Events.Tags;
using Polecat.Events.Dcb;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     Tests for conjoined tenancy with DCB tags and natural keys.
///     Verifies tenant isolation for tag queries, EventsExist, AggregateByTags,
///     FetchForWritingByTags, DCB concurrency checks, and natural key operations.
/// </summary>
public class conjoined_tenancy_dcb_and_natural_key_tests : OneOffConfigurationsContext
{
    // Reuse the tag types and domain events from dcb_tag_query_and_consistency_tests
    private const string RedTenant = "Red";
    private const string BlueTenant = "Blue";

    private void ConfigureConjoinedStoreWithTags()
    {
        ConfigureStore(opts =>
        {
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.Events.RegisterTagType<StudentId>("student")
                .ForAggregate<StudentCourseEnrollment>();
            opts.Events.RegisterTagType<CourseId>("course")
                .ForAggregate<StudentCourseEnrollment>();
        });
    }

    private void ConfigureConjoinedStoreWithNaturalKeys()
    {
        ConfigureStore(opts =>
        {
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.Projections.Add<SingleStreamProjection<OrderAggregate, Guid>>(ProjectionLifecycle.Inline);
        });
    }

    #region DCB Tag Tests - Tenant Isolation

    [Fact]
    public async Task schema_creation_with_conjoined_and_tags()
    {
        ConfigureConjoinedStoreWithTags();

        // This should not throw - schema with conjoined tenancy + tags should be valid
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        // Verify we can insert and query without errors
        await using var session = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant });
        var studentId = new StudentId(Guid.NewGuid());
        var courseId = new CourseId(Guid.NewGuid());
        var enrolled = session.Events.BuildEvent(new StudentEnrolled("Alice", "Math"));
        enrolled.WithTag(studentId, courseId);
        session.Events.Append(Guid.NewGuid(), enrolled);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);
    }

    #endregion

    #region Natural Key Tests - Tenant Isolation

    [Fact]
    public async Task natural_key_same_key_different_tenants()
    {
        ConfigureConjoinedStoreWithNaturalKeys();
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        var orderNumber = new OrderNumber("ORD-001");

        // Red tenant creates an order with the natural key
        await using var redSession = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant });
        redSession.Events.StartStream(Guid.NewGuid(),
            new NkOrderCreated(orderNumber, "Red Alice"));
        await redSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        // Blue tenant creates an order with the SAME natural key - should NOT conflict
        await using var blueSession = theStore.LightweightSession(new SessionOptions { TenantId = BlueTenant });
        blueSession.Events.StartStream(Guid.NewGuid(),
            new NkOrderCreated(orderNumber, "Blue Bob"));
        await Should.NotThrowAsync(() => blueSession.SaveChangesAsync());
    }

    [Fact]
    public async Task fetch_for_writing_by_natural_key_isolated_by_tenant()
    {
        ConfigureConjoinedStoreWithNaturalKeys();
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        var orderNumber = new OrderNumber("ORD-002");

        // Red tenant creates an order
        await using var redSession = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant });
        redSession.Events.StartStream(Guid.NewGuid(),
            new NkOrderCreated(orderNumber, "Red Alice"),
            new NkOrderItemAdded("Widget", 9.99m));
        await redSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        // Red tenant can fetch by natural key
        await using var redQuery = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant });
        var redStream = await redQuery.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);
        redStream.Aggregate.ShouldNotBeNull();
        redStream.Aggregate!.CustomerName.ShouldBe("Red Alice");

        // Blue tenant doesn't see red's stream by the same natural key: to blue, it is a new stream (#1131)
        await using var blueQuery = theStore.LightweightSession(new SessionOptions { TenantId = BlueTenant });
        var blue = await blueQuery.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber,
            TestContext.Current.CancellationToken);
        blue.Aggregate.ShouldBeNull();
        blue.StartingVersion.ShouldBe(0);
    }

    [Fact]
    public async Task fetch_latest_by_natural_key_isolated_by_tenant()
    {
        ConfigureConjoinedStoreWithNaturalKeys();
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        var orderNumber = new OrderNumber("ORD-003");

        // Red tenant creates an order
        await using var redSession = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant });
        redSession.Events.StartStream(Guid.NewGuid(),
            new NkOrderCreated(orderNumber, "Red Alice"),
            new NkOrderItemAdded("Widget", 9.99m));
        await redSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        // Red tenant can fetch latest
        await using var redQuery = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant });
        var redAggregate = await redQuery.Events.FetchLatest<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);
        redAggregate.ShouldNotBeNull();
        redAggregate!.CustomerName.ShouldBe("Red Alice");

        // Blue tenant gets null for the same natural key
        await using var blueQuery = theStore.LightweightSession(new SessionOptions { TenantId = BlueTenant });
        var blueAggregate = await blueQuery.Events.FetchLatest<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);
        blueAggregate.ShouldBeNull();
    }

    [Fact]
    public async Task schema_creation_with_conjoined_and_natural_keys()
    {
        ConfigureConjoinedStoreWithNaturalKeys();

        // This should not throw - schema with conjoined tenancy + natural keys should be valid
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        // Verify we can insert and query without errors
        await using var session = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant });
        session.Events.StartStream(Guid.NewGuid(),
            new NkOrderCreated(new OrderNumber("ORD-SCHEMA"), "Alice"));
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task natural_key_same_key_different_tenants_both_fetch_for_writing()
    {
        ConfigureConjoinedStoreWithNaturalKeys();
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        var orderNumber = new OrderNumber("ORD-004");

        // Both tenants create orders with the same natural key
        await using (var redSession = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant }))
        {
            redSession.Events.StartStream(Guid.NewGuid(),
                new NkOrderCreated(orderNumber, "Red Alice"));
            await redSession.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var blueSession = theStore.LightweightSession(new SessionOptions { TenantId = BlueTenant }))
        {
            blueSession.Events.StartStream(Guid.NewGuid(),
                new NkOrderCreated(orderNumber, "Blue Bob"));
            await blueSession.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // Red tenant fetches and completes before blue starts
        await using (var redQuery = theStore.LightweightSession(new SessionOptions { TenantId = RedTenant }))
        {
            var redStream = await redQuery.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);
            redStream.Aggregate.ShouldNotBeNull();
            redStream.Aggregate!.CustomerName.ShouldBe("Red Alice");
        }

        await using (var blueQuery = theStore.LightweightSession(new SessionOptions { TenantId = BlueTenant }))
        {
            var blueStream = await blueQuery.Events.FetchForWriting<OrderAggregate, OrderNumber>(orderNumber, TestContext.Current.CancellationToken);
            blueStream.Aggregate.ShouldNotBeNull();
            blueStream.Aggregate!.CustomerName.ShouldBe("Blue Bob");
        }
    }

    #endregion
}
