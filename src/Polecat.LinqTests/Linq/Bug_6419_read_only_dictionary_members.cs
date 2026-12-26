using JasperFx;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

public class Bug6419ReadOnlyTags
{
    public Guid Id { get; set; }
    public IReadOnlyDictionary<string, string> Tags { get; set; } = new Dictionary<string, string>();
}

public class Bug6419Tags
{
    public Guid Id { get; set; }
    public Dictionary<string, string> Tags { get; set; } = new();
}

/// <summary>
///     marten#6419: a member declared as <c>IReadOnlyDictionary&lt;,&gt;</c> is stored like any other dictionary, but
///     Marten did not translate it as one, and its indexer compiled to <c>where data is null</c>: no rows, no error.
///     Polecat decides "dictionary" from <c>IReadOnlyDictionary&lt;,&gt;</c> too, so the indexer, <c>Count</c> and an
///     ordering by a key read the key. What Polecat has no translation for over any dictionary is refused with the
///     same exception for this one, and <c>Contains(entry)</c> -- which binds to <c>Enumerable.Contains</c> for a
///     member with no instance <c>Contains</c>, as both of these are -- is refused rather than reaching SqlClient
///     as a <c>KeyValuePair</c> parameter it cannot bind.
/// </summary>
public class Bug_6419_read_only_dictionary_members : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly Bug6419ReadOnlyTags _match = new() { Tags = new Dictionary<string, string> { ["a"] = "b" } };

    private async Task<IQuerySession> seedAsync()
    {
        await using (var session = theStore.LightweightSession())
        {
            session.Store(_match,
                new Bug6419ReadOnlyTags { Tags = new Dictionary<string, string> { ["c"] = "d", ["e"] = "f" } },
                new Bug6419ReadOnlyTags { Tags = new Dictionary<string, string> { ["a"] = "z" } });
            session.Store(new Bug6419Tags { Tags = new Dictionary<string, string> { ["a"] = "b" } });
            await session.SaveChangesAsync(Ct);
        }

        return theStore.QuerySession();
    }

    [Fact]
    public async Task the_indexer_reads_the_key()
    {
        await using var session = await seedAsync();

        var found = await session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags["a"] == "b").ToListAsync(Ct);

        found.Select(x => x.Id).ShouldBe([_match.Id]);
    }

    [Fact]
    public async Task count_counts_the_keys()
    {
        await using var session = await seedAsync();

        var found = await session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags.Count == 2).ToListAsync(Ct);

        found.Select(x => x.Tags.Keys.First()).ShouldBe(["c"]);
    }

    [Fact]
    public async Task an_ordering_by_a_key()
    {
        await using var session = await seedAsync();

        var found = await session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags["a"] != null)
            .OrderByDescending(x => x.Tags["a"]).ToListAsync(Ct);

        found.Select(x => x.Tags["a"]).ShouldBe(["z", "b"]);
    }

    public static TheoryData<string> Untranslated => ["contains_key", "keys", "values", "any", "entry"];

    [Theory]
    [MemberData(nameof(Untranslated))]
    public async Task what_no_dictionary_translates_is_refused_rather_than_answered(string shape)
    {
        await using var session = await seedAsync();
        var pair = new KeyValuePair<string, string>("a", "b");

        await Should.ThrowAsync<BadLinqExpressionException>(() => (shape switch
        {
            "contains_key" => session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags.ContainsKey("a")),
            "keys" => session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags.Keys.Contains("a")),
            "values" => session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags.Values.Contains("b")),
            "any" => session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags.Any(p => p.Key == "a")),
            "entry" => session.Query<Bug6419ReadOnlyTags>().Where(x => x.Tags.Contains(pair)),
            _ => throw new ArgumentOutOfRangeException(nameof(shape))
        }).ToListAsync(Ct));
    }

    [Fact]
    public async Task an_entry_of_a_concrete_dictionary_is_refused_too()
    {
        await using var session = await seedAsync();
        var pair = new KeyValuePair<string, string>("a", "b");

        await Should.ThrowAsync<BadLinqExpressionException>(() =>
            session.Query<Bug6419Tags>().Where(x => x.Tags.Contains(pair)).ToListAsync(Ct));
    }
}
