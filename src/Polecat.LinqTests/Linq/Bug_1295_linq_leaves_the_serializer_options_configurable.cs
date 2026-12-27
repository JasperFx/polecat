using System.Text.Json.Serialization;
using Polecat.Linq;
using Polecat.Serialization;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

// No converter, so System.Text.Json writes it as {"value": ...} and LINQ looks up its inner key
public readonly record struct Bug1295PlainId(Guid Value);

public class Bug1295Doc
{
    public Guid Id { get; set; }
    public Bug1295PlainId Plain { get; set; }
    public string Name { get; set; } = "";
}

/// <summary>
///     #1295: reading the JSON shape of a value wrapper for a LINQ query (<c>MemberFactory.innerKeyFor</c>) made the
///     store's own <c>JsonSerializerOptions</c> read-only as a side effect, so a later
///     <see cref="Weasel.Core.SystemTextJsonSerializer.Configure" /> call threw. Each fact queries an empty table, so
///     nothing is serialized for the documents themselves, and then configures the serializer again.
/// </summary>
public class Bug_1295_linq_leaves_the_serializer_options_configurable : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly Serializer _serializer = new();

    private async Task<IQuerySession> queryAsync()
    {
        ConfigureStore(opts =>
        {
            opts.Serializer = _serializer;
            opts.Schema.For<Bug1295Doc>();
        });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        return theStore.QuerySession();
    }

    private void configureAgain()
        => Should.NotThrow(() => _serializer.Configure(o => o.NumberHandling = JsonNumberHandling.AllowReadingFromString));

    [Fact]
    public async Task the_control_a_plain_member_query_leaves_the_options_configurable()
    {
        await using var query = await queryAsync();
        (await query.Query<Bug1295Doc>().Where(x => x.Name == "nobody").ToListAsync(Ct)).ShouldBeEmpty();

        configureAgain();
    }

    [Fact]
    public async Task a_query_through_an_unregistered_value_wrapper_leaves_the_options_configurable()
    {
        var plain = new Bug1295PlainId(Guid.NewGuid());

        await using var query = await queryAsync();
        (await query.Query<Bug1295Doc>().Where(x => x.Plain == plain).ToListAsync(Ct)).ShouldBeEmpty();

        configureAgain();
    }
}
