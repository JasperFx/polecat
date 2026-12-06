#nullable enable
using JasperFx.Events;
using JasperFx.Events.Projections;
using JasperFx.Events.Tags;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

#region sample_polecat_dcb_discovered_tag_type_aggregate

// A strong-typed identifier that is never registered as a tag type
public readonly record struct RepairOrderId(Guid Value);

public record RepairOrderOpened(string Vehicle);

public record RepairOrderAssigned(string Mechanic);

// Snapshotted, so its projection is keyed by RepairOrderId
public partial class RepairOrder
{
    public RepairOrderId Id { get; set; }
    public string Vehicle { get; set; } = string.Empty;
    public string? Mechanic { get; set; }

    public static RepairOrder Create(IEvent<RepairOrderOpened> e) =>
        new() { Id = new RepairOrderId(e.StreamId), Vehicle = e.Data.Vehicle };

    public void Apply(RepairOrderAssigned e) => Mechanic = e.Mechanic;
}

#endregion

/// <summary>
///     #1183 (jasperfx#1349): the strong-typed identity of an aggregate projection is registered as a DCB tag type
///     when the store is built, through the shared <c>EventRegistry.DiscoverTagTypesFrom</c>. On by default, as in
///     Marten, and <c>RestoreV5Defaults()</c> turns it off. The store-neutral behaviour (querying and bounding by a
///     discovered tag) is pinned by the discovery facts of the shared <c>DcbTagQueryAndConsistencyCompliance</c>
///     suite; these are the Polecat-side edges and the executable source of the samples in
///     <c>docs/events/dcb.md</c>.
/// </summary>
[Collection("integration")]
public class dcb_tag_type_discovery_tests : IntegrationContext
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public dcb_tag_type_discovery_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static string defaultSuffixFor<TTag>() where TTag : notnull
        => new StoreOptions().Events.RegisterTagType<TTag>().TableSuffix;

    private static DocumentStore buildStore(Action<StoreOptions> configure)
    {
        var options = new StoreOptions { ConnectionString = ConnectionSource.ConnectionString };
        options.Events.AddEventType<RepairOrderOpened>();
        options.Events.AddEventType<RepairOrderAssigned>();
        configure(options);
        return new DocumentStore(options);
    }

    [Fact]
    public async Task a_projection_identity_is_queryable_by_tag_with_no_registration()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "dcb_discovered_tag_types";

            #region sample_polecat_dcb_discovered_tag_type

            opts.Events.AddEventType<RepairOrderOpened>();
            opts.Events.AddEventType<RepairOrderAssigned>();

            // No RegisterTagType<RepairOrderId>(): the projection's identity is registered as a
            // tag type, for RepairOrder, when the store is built
            opts.Projections.Snapshot<RepairOrder>(SnapshotLifecycle.Inline);

            #endregion
        });

        var registration = theStore.Options.EventGraph.TagTypes.Single(x => x.TagType == typeof(RepairOrderId));
        registration.AggregateType.ShouldBe(typeof(RepairOrder));
        registration.TableSuffix.ShouldBe(defaultSuffixFor<RepairOrderId>());

        var streamId = Guid.NewGuid();
        var orderId = new RepairOrderId(streamId);

        await using (var session = theStore.LightweightSession())
        {
            var opened = session.Events.BuildEvent(new RepairOrderOpened("Pickup"));
            opened.WithTag(orderId);
            session.Events.StartStream<RepairOrder>(streamId, opened);
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        var events = await query.Events.QueryByTagsAsync(new EventTagQuery().Or<RepairOrderId>(orderId), Token);
        events.Single().Data.ShouldBeOfType<RepairOrderOpened>().Vehicle.ShouldBe("Pickup");
    }

    [Fact]
    public void an_explicit_registration_wins_over_the_discovered_one()
    {
        using var store = buildStore(opts =>
        {
            opts.Events.RegisterTagType<RepairOrderId>("repair");
            opts.Projections.Snapshot<RepairOrder>(SnapshotLifecycle.Inline);
        });

        var registration = store.Options.EventGraph.TagTypes.Single(x => x.TagType == typeof(RepairOrderId));
        registration.TableSuffix.ShouldBe("repair");
    }

    [Fact]
    public void turning_discovery_off_registers_nothing()
    {
        using var store = buildStore(opts =>
        {
            #region sample_polecat_dcb_turn_off_tag_type_discovery

            // Strong-typed identifiers, but no DCB: keep the tag tables out of the schema
            opts.Events.AutoDiscoverTagTypes = false;

            #endregion

            opts.Projections.Snapshot<RepairOrder>(SnapshotLifecycle.Inline);
        });

        store.Options.EventGraph.TagTypes.ShouldBeEmpty();
    }

    [Fact]
    public void restoring_the_v5_defaults_registers_nothing()
    {
        using var store = buildStore(opts =>
        {
            opts.RestoreV5Defaults();
            opts.Projections.Snapshot<RepairOrder>(SnapshotLifecycle.Inline);
        });

        store.Options.EventGraph.TagTypes.ShouldBeEmpty();
    }

    [Fact]
    public void a_primitive_identity_is_never_a_tag_type()
    {
        // StudentCourseEnrollment is keyed by Guid
        using var store = buildStore(opts =>
            opts.Projections.Snapshot<StudentCourseEnrollment>(SnapshotLifecycle.Inline));

        store.Options.EventGraph.TagTypes.ShouldBeEmpty();
    }
}
