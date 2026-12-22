using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Tags;
using Polecat.Events;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public record TheaterSeatHolderId(Guid Value);

public record TheaterSeatReserved(string Section);

public record TheaterSeatReleased(string Section);

#region sample_polecat_dcb_inferred_boundary_aggregate

// A boundary aggregate with no [BoundaryAggregate] marker and no identity. The
// FetchForWritingByTags<TheaterSeatCount>() and AggregateByTagsAsync<TheaterSeatCount>() calls
// below, in this same assembly, are what make the source generator treat it as one
// (jasperfx#1454, polecat#1248).
public partial class TheaterSeatCount
{
    public int Reserved { get; set; }

    public void Apply(TheaterSeatReserved _) => Reserved++;
    public void Apply(TheaterSeatReleased _) => Reserved--;
}

#endregion

/// <summary>
///     #1248 (port of marten#6362): an identity-less aggregate the source generator inferred as a boundary aggregate
///     from its use, with no <see cref="BoundaryAggregateAttribute" />, is fetched like a marked one. Before, Polecat
///     read the attribute alone, so the inferred type was resolved as an ordinary aggregate that needs an id.
/// </summary>
public class dcb_inferred_boundary_aggregate_tests : IntegrationContext
{
    public dcb_inferred_boundary_aggregate_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.Events.AddEventType<TheaterSeatReserved>();
            opts.Events.AddEventType<TheaterSeatReleased>();
            opts.Events.RegisterTagType<TheaterSeatHolderId>("theater_seat_holder");
        });
    }

    [Fact]
    public void the_inferred_aggregate_is_a_boundary_aggregate()
    {
        typeof(TheaterSeatCount).IsDefined(typeof(BoundaryAggregateAttribute), false).ShouldBeFalse();
        BoundaryAggregates.IsBoundaryAggregate(typeof(TheaterSeatCount)).ShouldBeTrue();
    }

    [Fact]
    public void the_aggregation_source_can_be_built()
    {
        var factory = (IAggregationSourceFactory<IQuerySession>)theStore.Options.EventGraph;
        factory.Build<TheaterSeatCount>().ShouldNotBeNull();
    }

    [Fact]
    public async Task fetch_for_writing_and_aggregate_by_tags_with_an_inferred_boundary_aggregate()
    {
        var token = TestContext.Current.CancellationToken;
        var holder = new TheaterSeatHolderId(Guid.NewGuid());

        await using (var session = theStore.LightweightSession())
        {
            var reserved = session.Events.BuildEvent(new TheaterSeatReserved("A"));
            reserved.WithTag(holder);
            session.Events.Append(Guid.NewGuid(), reserved);
            await session.SaveChangesAsync(token);
        }

        var query = new EventTagQuery().Or<TheaterSeatHolderId>(holder);

        await using (var session = theStore.LightweightSession())
        {
            var boundary = await session.Events.FetchForWritingByTags<TheaterSeatCount>(query, token);
            boundary.Aggregate.ShouldNotBeNull().Reserved.ShouldBe(1);

            var another = session.Events.BuildEvent(new TheaterSeatReserved("B"));
            another.WithTag(holder);
            boundary.AppendOne(another);
            await session.SaveChangesAsync(token);
        }

        await using var querySession = theStore.QuerySession();
        var after = await querySession.Events.AggregateByTagsAsync<TheaterSeatCount>(query, token);
        after.ShouldNotBeNull().Reserved.ShouldBe(2);
    }
}
