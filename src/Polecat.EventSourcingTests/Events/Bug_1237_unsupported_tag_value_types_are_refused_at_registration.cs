using System.Collections.Concurrent;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Microsoft.Extensions.Logging;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public record struct Bug1237Day(DateOnly Value);

public record struct Bug1237Moment(DateTime Value);

public record struct Bug1237Week(string Value);

public record struct Bug1237Ticket(Guid Value);

public record Bug1237MomentBooked(Bug1237Moment Moment);

public record Bug1237TicketOpened(Bug1237Ticket Ticket);

public class Bug1237MomentTally
{
    public Bug1237Moment Id { get; set; }
    public int Count { get; set; }
    public void Apply(Bug1237MomentBooked _) => Count++;
}

public partial class Bug1237MomentTallyProjection : MultiStreamProjection<Bug1237MomentTally, Bug1237Moment>
{
    public Bug1237MomentTallyProjection()
    {
        Identity<Bug1237MomentBooked>(x => x.Moment);
    }
}

public class Bug1237TicketTally
{
    public Bug1237Ticket Id { get; set; }
    public int Count { get; set; }
    public void Apply(Bug1237TicketOpened _) => Count++;
}

public partial class Bug1237TicketTallyProjection : MultiStreamProjection<Bug1237TicketTally, Bug1237Ticket>
{
    public Bug1237TicketTallyProjection()
    {
        Identity<Bug1237TicketOpened>(x => x.Ticket);
    }
}

/// <summary>
///     #1237 (marten#6331/#6333). A tag type wrapping a value no tag table can hold registered without complaint, and
///     the store only refused it when it built the tag table at host start. Since #1239 a DateOnly is one of the
///     supported values (a <c>date</c> column), so a DateTime is the unsupported one here.
/// </summary>
public class Bug_1237_unsupported_tag_value_types_are_refused_at_registration : OneOffConfigurationsContext
{
    [Fact]
    public void register_tag_type_refuses_a_date_time_tag()
    {
        var events = new StoreOptions().Events;

        var ex = Should.Throw<InvalidOperationException>(() => events.RegisterTagType<Bug1237Moment>());

        ex.Message.ShouldContain("Unsupported tag value type 'DateTime'");
        ex.Message.ShouldContain(nameof(Bug1237Moment));
        ex.Message.ShouldContain("Supported types: String, Guid, Int32, Int64, Int16, DateOnly");
    }

    [Fact]
    public void register_tag_type_with_a_table_suffix_refuses_a_date_time_tag()
    {
        var events = new StoreOptions().Events;

        Should.Throw<InvalidOperationException>(() => events.RegisterTagType<Bug1237Moment>("moment"))
            .Message.ShouldContain("Unsupported tag value type 'DateTime'");
    }

    [Fact]
    public void register_tag_type_accepts_a_date_only_tag()
    {
        // #1239
        new StoreOptions().Events.RegisterTagType<Bug1237Day>().SimpleType.ShouldBe(typeof(DateOnly));
    }

    [Fact]
    public void a_refused_registration_leaves_nothing_registered()
    {
        var options = new StoreOptions();

        Should.Throw<InvalidOperationException>(() => options.Events.RegisterTagType<Bug1237Moment>());

        options.EventGraph.FindTagType(typeof(Bug1237Moment)).ShouldBeNull();
    }

    [Fact]
    public void the_explicit_unwrapper_overload_refuses_an_unsupported_inner_type()
    {
        var options = new StoreOptions();

        var ex = Should.Throw<InvalidOperationException>(() =>
            options.Events.RegisterTagType<Bug1237Moment, DateTime>(x => x.Value, "moment"));

        ex.Message.ShouldContain("Unsupported tag value type 'DateTime'");
        options.EventGraph.FindTagType(typeof(Bug1237Moment)).ShouldBeNull();
    }

    [Fact]
    public void supported_inner_types_still_register()
    {
        var events = new StoreOptions().Events;

        events.RegisterTagType<Bug1237Week>().SimpleType.ShouldBe(typeof(string));
        events.RegisterTagType<Bug1237Ticket>().SimpleType.ShouldBe(typeof(Guid));
        events.RegisterTagType<Bug1237Day, DateOnly>(x => x.Value, "day").SimpleType.ShouldBe(typeof(DateOnly));
    }

    [Fact]
    public void a_registration_made_around_the_store_options_is_refused_when_the_store_is_built()
    {
        // EventRegistry's own member, which Polecat's checked one hides: the store refuses it when it is built, not
        // later when the tag table is
        var ex = Should.Throw<InvalidOperationException>(() =>
        {
            ConfigureStore(opts => ((EventRegistry)opts.EventGraph).RegisterTagType<Bug1237Moment>());
            _ = theStore;
        });

        ex.Message.ShouldContain("Unsupported tag value type 'DateTime'");
    }

    [Fact]
    public void discovery_passes_over_an_identity_wrapping_an_unsupported_type_and_says_why()
    {
        // An application must not fail to start over a tag it never asked for
        var logger = new RecordingLogger();
        var graph = new StoreOptions().EventGraph;
        var projection = new Bug1237MomentTallyProjection();

        graph.ProjectionsForTagDiscovery([projection], logger).ShouldBeEmpty();

        logger.Warnings.ShouldHaveSingleItem().ShouldContain("Unsupported tag value type 'DateTime'");
    }

    [Fact]
    public void discovery_keeps_an_identity_it_can_store()
    {
        var logger = new RecordingLogger();
        var graph = new StoreOptions().EventGraph;
        var projection = new Bug1237TicketTallyProjection();

        graph.ProjectionsForTagDiscovery([projection], logger).ShouldHaveSingleItem().ShouldBeSameAs(projection);

        logger.Warnings.ShouldBeEmpty();
    }

    private class RecordingLogger : ILogger
    {
        private readonly ConcurrentQueue<string> _warnings = new();

        public string[] Warnings => _warnings.ToArray();

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
            {
                _warnings.Enqueue(formatter(state, exception));
            }
        }

        private class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }
}
