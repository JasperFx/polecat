using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public record struct Bug1237Day(DateOnly Value);

public record struct Bug1237Moment(DateTime Value);

public record struct Bug1237Week(string Value);

public record struct Bug1237Ticket(Guid Value);

/// <summary>
///     #1237 (marten#6331/#6333). A tag type wrapping a value no tag table can hold registered without complaint, and
///     the store only refused it when it built the tag table at host start. Since #1239 a DateOnly is one of the
///     supported values (a <c>date</c> column), so a DateTime is the unsupported one here.
/// </summary>
/// <remarks>
///     #1283 (jasperfx#1526): the check is <c>EventRegistry</c>'s now, and its facts on the registry (every overload, a
///     store that never builds, tag type discovery) are <c>DcbTagLifecycleCompliance</c>'s. What stays here goes through
///     Polecat's own <c>opts.Events</c> surface, as Marten keeps its <c>IEventStoreOptions</c> copy.
/// </remarks>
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
}
