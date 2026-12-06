#nullable enable
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

#region sample_polecat_dcb_tag_rule_events

// Tag types: strong-typed identifiers wrapping one value
public record InvoiceId(Guid Value);
public record LineId(Guid Value);

// The events name their identifiers as plain Guids, so tag inference can't find them
public interface IInvoiceEvent
{
    Guid Invoice { get; }
}

public record InvoiceOpened(Guid Invoice, string Customer) : IInvoiceEvent;
public record LineInvoiced(Guid Invoice, Guid Line, decimal Amount) : IInvoiceEvent;

#endregion

#region sample_polecat_dcb_tag_members

// The identifiers are members of the event, of the tag types themselves
public record SeatReserved(
    [property: DcbTag] InvoiceId Invoice,
    [property: DcbTag] LineId Line,
    string Seat);

#endregion

/// <summary>
///     #1179: the executable source of the tag rule and <c>[DcbTag]</c> samples in <c>docs/events/dcb.md</c>. The
///     behaviour is pinned by the shared <c>DcbTagRuleCompliance</c> and <c>DcbTagAttributeCompliance</c> suites; these
///     facts keep the Polecat-flavoured samples compiling and true.
/// </summary>
[Collection("integration")]
public class dcb_tag_sources_documentation_samples : IntegrationContext
{
    private const string Schema = "dcb_tag_sources_samples";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public dcb_tag_sources_documentation_samples(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static void tagRules(StoreOptions opts)
    {
        #region sample_polecat_dcb_tag_rules

        opts.Events.RegisterTagType<InvoiceId>("invoice");
        opts.Events.RegisterTagType<LineId>("line");

        // Declared on an interface, so it reaches every event that belongs to an invoice
        opts.Events.TagWith<IInvoiceEvent>(e => new InvoiceId(e.Invoice));
        opts.Events.TagWith<LineInvoiced>(e => new LineId(e.Line));

        #endregion
    }

    public record struct InvoiceTermId(Guid Value);

    private static void typedTagRules(StoreOptions opts)
    {
        opts.Events.RegisterTagType<InvoiceId>("invoice");
        opts.Events.RegisterTagType<LineId>("line");
        opts.Events.RegisterTagType<InvoiceTermId>("invoice_term");

        #region sample_polecat_dcb_typed_tag_rules

        // The second type argument is the tag type the rule produces
        opts.Events.TagWith<IInvoiceEvent, InvoiceId>(e => new InvoiceId(e.Invoice));
        opts.Events.TagWith<LineInvoiced, LineId>(e => new LineId(e.Line));

        // A struct tag type works too, and null still leaves the event untagged
        opts.Events.TagWith<InvoiceOpened, InvoiceTermId>(e =>
            e.Customer == "" ? null : new InvoiceTermId(e.Invoice));

        #endregion
    }

    private static void tagEventsBy(StoreOptions opts)
    {
        opts.Events.RegisterTagType<InvoiceId>("invoice");
        opts.Events.RegisterTagType<LineId>("line");

        #region sample_polecat_dcb_tag_events_by

        opts.Events.TagEventsBy(data => data switch
        {
            LineInvoiced e => [new InvoiceId(e.Invoice), new LineId(e.Line)],
            IInvoiceEvent e => [new InvoiceId(e.Invoice)],
            _ => Array.Empty<object>()
        });

        #endregion
    }

    private async Task configureAsync(Action<StoreOptions> tagging)
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = Schema;
            tagging(opts);
        });

        await theStore.Advanced.Clean.DeleteAllEventDataAsync(Token);
    }

    private async Task appendInvoiceAsync(Guid invoice, Guid line)
    {
        await using var session = theStore.LightweightSession();

        // No WithTag() anywhere: the rules tag the events when they are built
        session.Events.StartStream(Guid.NewGuid(), new InvoiceOpened(invoice, "Acme"));
        session.Events.StartStream(Guid.NewGuid(), new LineInvoiced(invoice, line, 12m));
        await session.SaveChangesAsync(Token);
    }

    private async Task theTagsShouldBeStoredAsync(Guid invoice, Guid line)
    {
        await using var query = theStore.QuerySession();

        var byInvoice = await query.Events.QueryByTagsAsync(new EventTagQuery().Or(new InvoiceId(invoice)), Token);
        byInvoice.Select(x => x.Data.GetType()).ShouldBe([typeof(InvoiceOpened), typeof(LineInvoiced)]);

        var byLine = await query.Events.QueryByTagsAsync(new EventTagQuery().Or(new LineId(line)), Token);
        byLine.Single().Data.ShouldBeOfType<LineInvoiced>();
    }

    [Fact]
    public async Task tag_rules_tag_every_event_they_reach()
    {
        await configureAsync(tagRules);

        var invoice = Guid.NewGuid();
        var line = Guid.NewGuid();
        await appendInvoiceAsync(invoice, line);

        await theTagsShouldBeStoredAsync(invoice, line);
    }

    [Fact]
    public async Task one_store_wide_rule_tags_the_same_events()
    {
        await configureAsync(tagEventsBy);

        var invoice = Guid.NewGuid();
        var line = Guid.NewGuid();
        await appendInvoiceAsync(invoice, line);

        await theTagsShouldBeStoredAsync(invoice, line);
    }

    /// <summary>
    ///     #1187 (jasperfx#1356): typed rules through the public <c>opts.Events</c> tag exactly like the untyped ones,
    ///     and the store's registry reports the tag types they produce, which is what an Event Model reads.
    /// </summary>
    [Fact]
    public async Task typed_tag_rules_tag_the_events_and_report_their_tag_types()
    {
        await configureAsync(typedTagRules);

        var invoice = Guid.NewGuid();
        var line = Guid.NewGuid();
        await appendInvoiceAsync(invoice, line);

        await theTagsShouldBeStoredAsync(invoice, line);

        var untagged = Guid.NewGuid();
        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream(Guid.NewGuid(), new InvoiceOpened(untagged, ""));
            await session.SaveChangesAsync(Token);
        }

        await using (var query = theStore.QuerySession())
        {
            var byTerm = await query.Events.QueryByTagsAsync(new EventTagQuery().Or(new InvoiceTermId(invoice)), Token);
            byTerm.Single().Data.ShouldBeOfType<InvoiceOpened>();

            (await query.Events.QueryByTagsAsync(new EventTagQuery().Or(new InvoiceTermId(untagged)), Token))
                .ShouldBeEmpty();
        }

        // The rule declared on the interface counts for every event that implements it
        var events = theStore.Options.EventGraph;
        events.TagTypesFromRules(typeof(InvoiceOpened)).ShouldBe([typeof(InvoiceId), typeof(InvoiceTermId)]);
        events.TagTypesFromRules(typeof(LineInvoiced)).ShouldBe([typeof(InvoiceId), typeof(LineId)]);
        events.TagTypesFromRules(typeof(SeatReserved)).ShouldBeEmpty();
    }

    [Fact]
    public void an_untyped_rule_does_not_report_a_tag_type()
    {
        var opts = new StoreOptions();
        opts.Events.TagWith<LineInvoiced>(e => new LineId(e.Line));
        opts.Events.TagWith<LineInvoiced, InvoiceId>(e => new InvoiceId(e.Invoice));

        opts.EventGraph.TagTypesFromRules(typeof(LineInvoiced)).ShouldBe([typeof(InvoiceId)]);
    }

    [Fact]
    public async Task dcb_tag_members_are_stored_as_tags()
    {
        await configureAsync(opts =>
        {
            #region sample_polecat_dcb_tag_members_registration

            // [DcbTag] never registers a tag type; register it as usual
            opts.Events.RegisterTagType<InvoiceId>("invoice");
            opts.Events.RegisterTagType<LineId>("line");

            #endregion
        });

        var invoice = Guid.NewGuid();
        var line = Guid.NewGuid();

        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream(Guid.NewGuid(), new SeatReserved(new InvoiceId(invoice), new LineId(line), "12C"));
            await session.SaveChangesAsync(Token);
        }

        await using var query = theStore.QuerySession();
        var events = await query.Events.QueryByTagsAsync(new EventTagQuery().Or(new LineId(line)), true, Token);

        var reserved = events.ShouldHaveSingleItem();
        reserved.Data.ShouldBeOfType<SeatReserved>();
        reserved.Tags!.Select(x => x.Value).ShouldBe([new InvoiceId(invoice), new LineId(line)], ignoreOrder: true);
    }

    [Fact]
    public async Task an_explicit_tag_of_an_unregistered_type_is_refused()
    {
        // marten#6226: only InvoiceId is registered, so a LineId tag has nowhere to be stored
        await configureAsync(opts => opts.Events.RegisterTagType<InvoiceId>("invoice"));

        await using var session = theStore.LightweightSession();

        var ex = Should.Throw<InvalidOperationException>(() =>
        {
            var opened = session.Events.BuildEvent(new InvoiceOpened(Guid.NewGuid(), "Acme"));
            opened.WithTag(new LineId(Guid.NewGuid()));
            session.Events.StartStream(Guid.NewGuid(), opened);
        });

        ex.Message.ShouldContain(nameof(LineId));
    }
}
