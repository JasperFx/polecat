using JasperFx.Core.Reflection;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.TestUtils;

namespace Polecat.Tests.Daemon;

/// <summary>
///     #1153 (port of marten#6186): a new Version of an aggregate projection writes to a new, empty table (#1089), and
///     Polecat runs no projection backfills (polecat#1055). Started from the prior version's mark, it built every
///     document from the events after the mark only: three events projected by version 1, then one more, left version
///     2's document with a count of 1 instead of 4. That combination is refused when the store is built. Everything
///     around it is left alone.
/// </summary>
public class refusing_subscribe_from_prior_version_mark
{
    private static InvalidProjectionException refused(Action<StoreOptions> configure) =>
        Should.Throw<InvalidProjectionException>(() => buildStore(configure));

    private static void accepted(Action<StoreOptions> configure)
    {
        using var store = buildStore(configure);
    }

    private static DocumentStore buildStore(Action<StoreOptions> configure) => DocumentStore.For(opts =>
    {
        opts.ConnectionString = ConnectionSource.ConnectionString;
        opts.DatabaseSchemaName = nameof(refusing_subscribe_from_prior_version_mark);
        configure(opts);
    });

    [Fact]
    public void a_version_bumped_single_stream_projection_is_refused()
    {
        var ex = refused(opts =>
            opts.Projections.Add(new PriorMarkTallyProjection(2, true), ProjectionLifecycle.Async));

        ex.Message.ShouldContain(typeof(PriorMarkTally).FullNameInCode());
        ex.Message.ShouldContain("Version 2");
        ex.Message.ShouldContain("SubscribeFromPriorVersionMark()");
        ex.Message.ShouldContain("https://github.com/JasperFx/polecat/issues/1055");
    }

    [Fact]
    public void a_version_bumped_multi_stream_projection_is_refused()
    {
        var ex = refused(opts =>
            opts.Projections.Add(new PriorMarkTotalProjection(), ProjectionLifecycle.Async));

        ex.Message.ShouldContain(typeof(PriorMarkTotal).FullNameInCode());
        ex.Message.ShouldContain("Version 3");
    }

    [Fact]
    public void a_version_bumped_composite_projecting_an_aggregate_is_refused()
    {
        var ex = refused(opts => opts.Projections.CompositeProjectionFor("PriorMarkComposite", c =>
        {
            c.Version = 2;
            c.Options.SubscribeFromPriorVersionMark("tallies-v2");
            c.Add(new PriorMarkTallyProjection(1, false));
        }));

        ex.Message.ShouldContain("Composite projection 'PriorMarkComposite'");
        ex.Message.ShouldContain(typeof(PriorMarkTally).FullNameInCode());
    }

    [Fact]
    public void a_composite_keeping_a_bumped_aggregate_member_is_refused()
    {
        // #1147: the member bumped with the composite writes to a new, empty table of its own
        var ex = refused(opts => opts.Projections.CompositeProjectionFor("PriorMarkKeptComposite", c =>
        {
            c.Version = 2;
            c.KeepUnchangedMembers = true;
            c.Options.SubscribeFromPriorVersionMark("tallies-v2");
            c.Add(new PriorMarkTallyProjection(2, false));
        }));

        ex.Message.ShouldContain(typeof(PriorMarkTally).FullNameInCode());
    }

    [Fact]
    public void a_composite_keeping_an_unchanged_aggregate_member_is_accepted()
    {
        // #1147: a member left at version 1 keeps its table and its own progress, so it loses no history
        accepted(opts => opts.Projections.CompositeProjectionFor("PriorMarkKeptComposite", c =>
        {
            c.Version = 2;
            c.KeepUnchangedMembers = true;
            c.Options.SubscribeFromPriorVersionMark("tallies-v2");
            c.Add(new PriorMarkTallyProjection(1, false));
        }));
    }

    [Fact]
    public void a_version_bumped_composite_of_event_projections_is_accepted()
    {
        accepted(opts => opts.Projections.CompositeProjectionFor("PriorMarkEventComposite", c =>
        {
            c.Version = 2;
            c.Options.SubscribeFromPriorVersionMark("counts-v2");
            c.Add(new PriorMarkEventProjection());
        }));
    }

    [Fact]
    public void a_version_bumped_aggregate_without_the_mark_is_accepted()
    {
        accepted(opts => opts.Projections.Add(new PriorMarkTallyProjection(2, false), ProjectionLifecycle.Async));
    }

    [Fact]
    public void the_first_version_of_an_aggregate_with_the_mark_is_accepted()
    {
        // With no prior version, the mark is the projection's own progress: an ordinary resume
        accepted(opts => opts.Projections.Add(new PriorMarkTallyProjection(1, true), ProjectionLifecycle.Async));
    }

    [Fact]
    public void an_inline_aggregate_with_the_mark_is_accepted()
    {
        // The daemon never starts an inline projection, so the starting position is never read
        accepted(opts => opts.Projections.Add(new PriorMarkTallyProjection(2, true), ProjectionLifecycle.Inline));
    }

    [Fact]
    public void a_version_bumped_event_projection_with_the_mark_is_accepted()
    {
        // The documented use: a new version that works on the documents the prior version wrote
        var projection = new PriorMarkEventProjection { Version = 2 };
        projection.Options.SubscribeFromPriorVersionMark("counts-v2");

        accepted(opts => opts.Projections.Add(projection, ProjectionLifecycle.Async));
    }
}

public record PriorMarkCounted(Guid TotalId);

public class PriorMarkTally
{
    public Guid Id { get; set; }
    public int Count { get; set; }
}

public partial class PriorMarkTallyProjection : SingleStreamProjection<PriorMarkTally, Guid>
{
    public PriorMarkTallyProjection(uint version, bool subscribeFromPriorVersionMark)
    {
        Version = version;
        if (subscribeFromPriorVersionMark) Options.SubscribeFromPriorVersionMark("tallies-v2");
    }

    public void Apply(PriorMarkCounted _, PriorMarkTally tally) => tally.Count++;
}

public class PriorMarkTotal
{
    public Guid Id { get; set; }
    public int Count { get; set; }
}

public partial class PriorMarkTotalProjection : MultiStreamProjection<PriorMarkTotal, Guid>
{
    public PriorMarkTotalProjection()
    {
        Version = 3;
        Options.SubscribeFromPriorVersionMark("totals-v3");
        Identity<PriorMarkCounted>(x => x.TotalId);
    }

    public void Apply(PriorMarkCounted _, PriorMarkTotal total) => total.Count++;
}

public partial class PriorMarkEventProjection : EventProjection
{
    public void Project(IEvent<PriorMarkCounted> e, IDocumentSession ops) =>
        ops.Store(new PriorMarkTally { Id = e.Data.TotalId, Count = 1 });
}
