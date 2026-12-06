#nullable enable
using JasperFx.Events;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public record ProbeTag(Guid Value);
public record ProbeHappened(Guid Who);

public class ProbeTagDoc
{
    public ProbeTag Id { get; set; } = null!;
    public int Count { get; set; }
}

public partial class ProbeByTagTypeProjection : MultiStreamProjection<ProbeTagDoc, ProbeTag>
{
    public ProbeByTagTypeProjection() => IdentityFromTag<ProbeTag>();

    public void Apply(ProbeHappened e, ProbeTagDoc d) => d.Count++;
}

/// <summary>
///     #1179, Polecat's check for marten#6227: a multi-stream projection whose identity is a <c>record</c> class tag
///     type. Marten threw an <c>ArgumentNullException</c> formatting the missing id type. Polecat refuses the document
///     with an <c>InvalidOperationException</c> when the schema is built, and the message says why the class can't be
///     the id and what to use instead. Nothing new is supported.
/// </summary>
[Collection("integration")]
public class projection_identity_polecat_cannot_use : IntegrationContext
{
    public projection_identity_polecat_cannot_use(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    [Fact]
    public async Task a_record_class_tag_as_the_projection_identity_is_refused_with_a_clear_message()
    {
        var ex = await Should.ThrowAsync<InvalidOperationException>(async () =>
        {
            await StoreOptions(opts =>
            {
                opts.DatabaseSchemaName = "probe_tag_identity";
                opts.Events.RegisterTagType<ProbeTag>("probe");
                opts.Projections.Add(new ProbeByTagTypeProjection(), ProjectionLifecycle.Inline);
            });

            await using var session = theStore.LightweightSession();
            var e = session.Events.BuildEvent(new ProbeHappened(Guid.NewGuid()));
            e.WithTag(new ProbeTag(Guid.NewGuid()));
            session.Events.StartStream(Guid.NewGuid(), e);
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        });

        ex.Message.ShouldContain(nameof(ProbeTagDoc));
        ex.Message.ShouldContain(typeof(ProbeTag).FullName!);
        ex.Message.ShouldContain("has to be a struct");
        ex.Message.ShouldContain("IdentityFromTag<TTag>()");
    }
}
