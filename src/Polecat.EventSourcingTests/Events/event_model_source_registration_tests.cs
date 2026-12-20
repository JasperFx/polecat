using JasperFx;
using JasperFx.Events;
using JasperFx.Events.EventModeling;
using JasperFx.Events.Projections;
using Microsoft.Extensions.DependencyInjection;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.Events;

#region The registered projection under test

public record LedgerOpened(string Owner);

public record LedgerCredited(decimal Amount);

public record LedgerClosed;

/// <summary>
///     A self-aggregating snapshot — one document, three applied event types, which is the whole role
///     set of a State View slice.
/// </summary>
public partial class LedgerBalance
{
    public Guid Id { get; set; }
    public string Owner { get; set; } = string.Empty;
    public decimal Balance { get; set; }
    public bool Closed { get; set; }

    public static LedgerBalance Create(LedgerOpened e) => new() { Owner = e.Owner };

    public void Apply(LedgerCredited e) => Balance += e.Amount;

    public void Apply(LedgerClosed _) => Closed = true;
}

/// <summary>The ancillary store's marker — its own document type, so its slice is distinguishable.</summary>
public interface IEventModelAncillaryStore : IDocumentStore;

public record ManifestLogged(string Reference);

public partial class ManifestLog
{
    public Guid Id { get; set; }
    public string Reference { get; set; } = string.Empty;

    public static ManifestLog Create(ManifestLogged e) => new() { Reference = e.Reference };
}

#endregion

/// <summary>
///     #594 / jasperfx#825 — <c>AddPolecat</c> and <c>AddPolecatStore&lt;T&gt;</c> each register the
///     store-derived Event Model rung, so every registered projection becomes a
///     <see cref="SlicePattern.View" /> slice with no Bobcat reference and nobody having written one
///     down.
/// </summary>
/// <remarks>
///     <para>
///         Asserted through <see cref="EventModelDiscovery" />, the path a tool actually takes, rather
///         than by resolving <see cref="ProjectionEventModelSource" /> out of the container and calling
///         it. A source that is constructed and never registered under
///         <see cref="IEventModelDefinitionSource" /> would satisfy the second and contribute nothing
///         to the first, which is precisely the failure this issue exists to prevent.
///     </para>
///     <para>
///         The ancillary arm is not a formality. <c>AddPolecatStore&lt;T&gt;</c> registers its store
///         under the marker type <c>T</c> and deliberately does NOT add it to the
///         <c>GetServices&lt;IEventStore&gt;()</c> list the parameterless source would read, so an
///         ancillary store's projections are invisible unless its own registration names it.
///     </para>
/// </remarks>
public class event_model_source_registration_tests
{
    private static void ConfigureMain(StoreOptions opts)
    {
        opts.ConnectionString = ConnectionSource.ConnectionString;
        opts.DatabaseSchemaName = "event_model_main";
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
        opts.Projections.Snapshot<LedgerBalance>(SnapshotLifecycle.Inline);
    }

    private static void ConfigureAncillary(StoreOptions opts)
    {
        opts.ConnectionString = ConnectionSource.ConnectionString;
        opts.DatabaseSchemaName = "event_model_ancillary";
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
        opts.Projections.Snapshot<ManifestLog>(SnapshotLifecycle.Inline);
    }

    private static async Task<IReadOnlyList<EventModelSliceDescriptor>> SlicesFrom(
        IServiceProvider provider, CancellationToken token)
    {
        var models = await EventModelDiscovery.AssembleAsync(provider, token);
        return models.SelectMany(x => x.Slices).ToList();
    }

    [Fact]
    public async Task the_store_contributes_to_the_model_the_host_names()
    {
        // gh-615: EventModelDiscovery groups descriptors by model NAME before merging slices, so a
        // store left on the default while the host calls its model something else assembles a second
        // canvas — the host's declarations on one, the store's derived View slices on the other, and
        // neither carrying both halves. Nothing in the resulting error names the store registration,
        // which is what made the sibling store's instance hard to trace.
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(opts => { ConfigureMain(opts); opts.EventModelName = "Stoat"; });

        await using var provider = services.BuildServiceProvider();

        var models = await EventModelDiscovery.AssembleAsync(provider, token);

        models.ShouldHaveSingleItem().Name.ShouldBe("Stoat");
    }

    [Fact]
    public async Task the_name_is_read_when_the_model_is_assembled_not_at_registration()
    {
        // gh-618's reason for moving this onto the options: a name captured at registration time
        // cannot see a later configuration pass. Here the name is set by an IConfigurePolecat that
        // runs after AddPolecat has already returned.
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(ConfigureMain);
        services.ConfigurePolecat(opts => opts.EventModelName = "Stoat");

        await using var provider = services.BuildServiceProvider();

        var models = await EventModelDiscovery.AssembleAsync(provider, token);

        models.ShouldHaveSingleItem().Name.ShouldBe("Stoat");
    }

    [Fact]
    public async Task an_unnamed_store_defaults_to_the_service_name()
    {
        // gh-623: "EventModel" is the one default guaranteed to be wrong for every host, and it was
        // the whole cause of gh-615. Every other contributor already defaults to something
        // meaningful — Wolverine's chains and HTTP use the service name — so a store that does not
        // makes the commonest host of all assemble two models out of the box.
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddJasperFx(opts => opts.ServiceName = "Ledgers");
        services.AddPolecat(ConfigureMain);

        await using var provider = services.BuildServiceProvider();

        var models = await EventModelDiscovery.AssembleAsync(provider, token);

        models.ShouldHaveSingleItem().Name.ShouldBe("Ledgers");
    }

    [Fact]
    public async Task an_explicit_name_still_beats_the_service_name()
    {
        // What a modular monolith needs: a module's store really is its own bounded context, so an
        // explicit name has to win over the service it happens to be hosted in.
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddJasperFx(opts => opts.ServiceName = "Ledgers");
        services.AddPolecat(opts => { ConfigureMain(opts); opts.EventModelName = "Stoat"; });

        await using var provider = services.BuildServiceProvider();

        var models = await EventModelDiscovery.AssembleAsync(provider, token);

        models.ShouldHaveSingleItem().Name.ShouldBe("Stoat");
    }

    [Fact]
    public async Task with_no_jasperfx_options_at_all_the_literal_survives()
    {
        // The last resort, and only that: a host with no JasperFxOptions registered has no service
        // name to borrow, so the shared literal is all that is left.
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(ConfigureMain);

        await using var provider = services.BuildServiceProvider();

        var models = await EventModelDiscovery.AssembleAsync(provider, token);

        models.ShouldHaveSingleItem().Name.ShouldBe(ProjectionEventModelSource.DefaultModelName);
    }

    [Fact]
    public async Task a_named_primary_and_a_named_ancillary_assemble_as_one_model()
    {
        // The comment on the ancillary registration promises the two stores' slices merge rather than
        // duplicating. That promise is silently conditional on both naming the same model, which is
        // exactly the condition gh-615 broke.
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(opts => { ConfigureMain(opts); opts.EventModelName = "Stoat"; });
        services.AddPolecatStore<IEventModelAncillaryStore>(opts =>
        {
            ConfigureAncillary(opts);
            opts.EventModelName = "Stoat";
        });

        await using var provider = services.BuildServiceProvider();

        var models = await EventModelDiscovery.AssembleAsync(provider, token);

        var model = models.ShouldHaveSingleItem();
        model.Name.ShouldBe("Stoat");
        model.Slices.Count.ShouldBe(2);
    }

    private static void ConfigureSignalBoard(StoreOptions opts)
    {
        opts.ConnectionString = ConnectionSource.ConnectionString;
        opts.DatabaseSchemaName = "event_model_signal_board";
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
    }

    /// <summary>
    ///     marten#6334 (wolverine#6713). A batch IProjection writes its documents in its own code, so registered bare it
    ///     names nothing and the store derives no slice for it. Named as a teardown target at registration, the
    ///     document is among its published types, and the store derives the View slice, handled by the projection.
    /// </summary>
    [Fact]
    public async Task a_batch_projection_naming_its_document_at_registration_derives_a_view_slice()
    {
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(opts =>
        {
            ConfigureSignalBoard(opts);
            opts.Projections.Add(new SignalBoardProjection(), ProjectionLifecycle.Async, "SignalBoard",
                asyncConfiguration: x => x.DeleteViewTypeOnTeardown<SignalBoard>());
        });

        await using var provider = services.BuildServiceProvider();

        var slice = (await SlicesFrom(provider, token)).ShouldHaveSingleItem();

        slice.Name.ShouldBe(nameof(SignalBoard));
        slice.Pattern.ShouldBe(SlicePattern.View);
        slice.ProjectionTypes.Select(x => x.Name).ShouldBe([nameof(SignalBoardProjection)]);
        slice.ReadModelTypes.Select(x => x.Name).ShouldBe([nameof(SignalBoard)]);
    }

    [Fact]
    public async Task a_batch_projection_that_names_nothing_derives_no_slice()
    {
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(opts =>
        {
            ConfigureSignalBoard(opts);
            opts.Projections.Add(new SignalBoardProjection(), ProjectionLifecycle.Async, "SignalBoard");
        });

        await using var provider = services.BuildServiceProvider();

        (await SlicesFrom(provider, token)).ShouldBeEmpty();
    }

    [Fact]
    public async Task add_polecat_registers_the_store_derived_source()
    {
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(ConfigureMain);

        await using var provider = services.BuildServiceProvider();

        var slices = await SlicesFrom(provider, token);

        var ledger = slices.ShouldHaveSingleItem();

        // Named after the DOCUMENT, not the projection class — that is what makes a store-derived
        // slice merge with a spec-declared one of the same name rather than sitting beside it.
        ledger.Name.ShouldBe(nameof(LedgerBalance));
        ledger.Pattern.ShouldBe(SlicePattern.View);

        ledger.ReadModelTypes.Select(x => x.Name).ShouldContain(nameof(LedgerBalance));
        ledger.ProjectionTypes.ShouldNotBeEmpty();

        // Every event the projection's Create / Apply methods take.
        var consumed = ledger.ConsumedEvents.Select(x => x.Name).ToList();
        consumed.ShouldContain(nameof(LedgerOpened));
        consumed.ShouldContain(nameof(LedgerCredited));
        consumed.ShouldContain(nameof(LedgerClosed));

        // And NOT the two stream lifecycle markers -- inverted from #594, which asserted the
        // pre-fix set against 2.69.0. jasperfx#829/#830 filters them in
        // ProjectionEventModelSource.ToSlice.
        //
        // JasperFxSingleStreamProjectionBase.determineEventTypes still appends Archived and
        // Compacted<TDoc> to every non-empty apply set (jasperfx#778 / #796), so this projection's
        // AllEventTypes genuinely carries five types -- correct about what the projection HANDLES.
        // A View slice is a narrower question: these render as stickies for events the application
        // never wrote and no command slice emits, so they link to nothing on a canvas. Filtered in
        // the source rather than in the reader that fills AppliedEvents, because the same reader
        // feeds AggregateDescriptor.AppliedEvents and a monitoring console asking "what does this
        // projection handle" wants both.
        //
        // Still asserted rather than dropped, and now in the other direction: the whole content of
        // this pair of lines is which of the two questions the slice answers, and a test that simply
        // stopped mentioning the markers would go quiet if the filter were ever lost.
        consumed.ShouldNotContain(typeof(JasperFx.Events.Archived).Name);
        consumed.ShouldNotContain(typeof(JasperFx.Events.Compacted<LedgerBalance>).Name);

        // The consequence, stated plainly: exactly the events the aggregate declares an Apply or
        // Create for.
        consumed.OrderBy(x => x)
            .ShouldBe([nameof(LedgerClosed), nameof(LedgerCredited), nameof(LedgerOpened)]);
    }

    [Fact]
    public async Task an_ancillary_store_contributes_its_own_slices()
    {
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(ConfigureMain);
        services.AddPolecatStore<IEventModelAncillaryStore>(ConfigureAncillary);

        await using var provider = services.BuildServiceProvider();

        var names = (await SlicesFrom(provider, token)).Select(x => x.Name).ToList();

        names.ShouldContain(nameof(LedgerBalance));
        names.ShouldContain(nameof(ManifestLog),
            "AddPolecatStore<T> registers its store under the marker type only, so an ancillary store's "
            + "projections reach the Event Model only if its own registration names it.");
    }

    [Fact]
    public async Task an_ancillary_store_on_its_own_still_contributes()
    {
        // No AddPolecat at all -- the ancillary registration has to stand by itself, because there is
        // no primary store's GetServices<IEventStore>() list for it to ride in on.
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecatStore<IEventModelAncillaryStore>(ConfigureAncillary);

        await using var provider = services.BuildServiceProvider();

        var slices = await SlicesFrom(provider, token);

        slices.Select(x => x.Name).ShouldContain(nameof(ManifestLog));
    }

    [Fact]
    public async Task the_derived_slice_merges_with_a_declared_slice_of_the_same_name()
    {
        var token = TestContext.Current.CancellationToken;

        var services = new ServiceCollection();
        services.AddPolecat(ConfigureMain);

        // A Bobcat-style declaration of the SAME slice, naming the document the way the curated model
        // file and Bobcat's {readmodel} capture do. One slice must come back carrying both claims,
        // not two stickies saying the same thing.
        services.AddEventModelSource(new DeclaredLedgerSource());

        await using var provider = services.BuildServiceProvider();

        var slices = await SlicesFrom(provider, token);

        var ledger = slices.Single(x => x.Name == nameof(LedgerBalance));

        // The declared half survives the merge...
        ledger.CommandType.ShouldNotBeNull();
        ledger.CommandType!.Name.ShouldBe(nameof(CreditLedger));

        // ...and so does the derived half, which nobody wrote down.
        ledger.ReadModelTypes.Select(x => x.Name).ShouldContain(nameof(LedgerBalance));
        ledger.ConsumedEvents.Select(x => x.Name).ShouldContain(nameof(LedgerCredited));
    }

    public record CreditLedger(Guid Id, decimal Amount);

    /// <summary>A stand-in for the Declared rung — the shape a Bobcat spec contributes.</summary>
    private sealed class DeclaredLedgerSource : IEventModelDefinitionSource
    {
        public Uri Subject { get; } = new("event-model://declared-test");

        public EventModelProvenance Provenance => EventModelProvenance.Declared;

        public Task<EventModelDescriptor?> TryCreateAsync(IServiceProvider services, CancellationToken token)
        {
            var slice = EventModelSliceDescriptor.Named(nameof(LedgerBalance)) with
            {
                Pattern = SlicePattern.View,
                CommandType = JasperFx.Descriptors.TypeDescriptor.For(typeof(CreditLedger))
            };

            return Task.FromResult<EventModelDescriptor?>(
                new EventModelDescriptor(ProjectionEventModelSource.DefaultModelName, [slice]));
        }
    }
}

public record SignalRaised(string Flag);

public class SignalBoard
{
    public Guid Id { get; set; }
    public string Flag { get; set; } = string.Empty;
}

/// <summary>A batch projection that writes its documents in its own code (marten#6334, wolverine#6713).</summary>
public class SignalBoardProjection : Polecat.Projections.IProjection
{
    public Task ApplyAsync(IDocumentSession operations, IReadOnlyList<IEvent> events, CancellationToken cancellation)
    {
        foreach (var raised in events.Select(x => x.Data).OfType<SignalRaised>())
        {
            operations.Store(new SignalBoard { Id = Guid.NewGuid(), Flag = raised.Flag });
        }

        return Task.CompletedTask;
    }
}
