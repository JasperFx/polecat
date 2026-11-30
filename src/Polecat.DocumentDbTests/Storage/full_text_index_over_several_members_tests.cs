using Microsoft.Data.SqlClient;
using Polecat.Linq;
using Polecat.Storage;
using Polecat.Storage.FullText;
using Polecat.Tests.Harness;
using Shouldly;
using Xunit;

namespace Polecat.Tests.Storage;

/// <summary>
///     #1163: Marten's full-text index shapes on Polecat. One index over several members, or over the
///     whole document, searched and ranked as one; per-member weights; and collection members.
/// </summary>
public class full_text_index_over_several_members_tests: OneOffConfigurationsContext
{
    public class Memory
    {
        public Guid Id { get; set; }
        public string Title { get; set; } = string.Empty;
        public string Body { get; set; } = string.Empty;
        public string[] Tags { get; set; } = [];
        public Detail? Detail { get; set; }
        public int Rating { get; set; }
    }

    public class Detail
    {
        public Guid Id { get; set; }
        public string Note { get; set; } = string.Empty;
        public List<string> Aliases { get; set; } = [];
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private void configure(Action<DocumentMappingExpression<Memory>> index, bool nativeJson = false)
    {
        if (nativeJson)
        {
            Assert.SkipUnless(ConnectionSource.SupportsNativeJson, "This server has no native json type.");
        }

        ConfigureStore(opts =>
        {
            opts.UseNativeJsonType = nativeJson;
            index(opts.Schema.For<Memory>());
        });
    }

    private async Task storeAsync(params Memory[] memories)
    {
        await using var session = theStore.LightweightSession();
        session.Store(memories);
        await session.SaveChangesAsync(Ct);
    }

    private async Task<Guid[]> plainTextSearchAsync(string text)
    {
        await using var session = theStore.QuerySession();
        var found = await session.Query<Memory>().Where(x => x.PlainTextSearch(text)).ToListAsync(Ct);
        return found.Select(x => x.Id).OrderBy(x => x).ToArray();
    }

    private static Guid[] sorted(params Guid[] ids) => ids.OrderBy(x => x).ToArray();

    // ---- one index over several members -----------------------------------------------------------

    [Fact]
    public async Task a_document_level_search_matches_a_term_in_any_member_of_the_index()
    {
        configure(x => x.FullTextIndex(m => m.Title, m => m.Body));

        var inTitle = Guid.NewGuid();
        var inBody = Guid.NewGuid();
        var neither = Guid.NewGuid();
        await storeAsync(
            new Memory { Id = inTitle, Title = "retry policy", Body = "nothing" },
            new Memory { Id = inBody, Title = "nothing", Body = "configure the retry" },
            new Memory { Id = neither, Title = "turtle", Body = "naps" });

        (await plainTextSearchAsync("retry")).ShouldBe(sorted(inTitle, inBody));

        // Every term is required, but they may sit in different members.
        (await plainTextSearchAsync("policy nothing")).ShouldBe([inTitle]);

        // Each member is still searchable on its own, exactly as before #1163.
        await using var session = theStore.QuerySession();
        var titleOnly = await session.Query<Memory>().Where(x => x.Title.PlainTextSearch("retry")).ToListAsync(Ct);
        titleOnly.Select(x => x.Id).ShouldBe([inTitle]);
    }

    [Fact]
    public async Task the_other_document_level_operators_cover_the_index_too()
    {
        configure(x => x.FullTextIndex(m => m.Title, m => m.Body));

        var a = Guid.NewGuid();
        var b = Guid.NewGuid();
        await storeAsync(
            new Memory { Id = a, Title = "quick brown fox", Body = "jumps" },
            new Memory { Id = b, Title = "lazy", Body = "the quick dog" });

        await using var session = theStore.QuerySession();

        var phrase = await session.Query<Memory>().Where(x => x.PhraseSearch("quick brown")).ToListAsync(Ct);
        phrase.Select(x => x.Id).ShouldBe([a]);

        var prefix = await session.Query<Memory>().Where(x => x.PrefixSearch("qui")).ToListAsync(Ct);
        prefix.Select(x => x.Id).OrderBy(x => x).ShouldBe(sorted(a, b));

        var web = await session.Query<Memory>().Where(x => x.WebStyleSearch("quick -fox")).ToListAsync(Ct);
        web.Select(x => x.Id).ShouldBe([b]);
    }

    [Fact]
    public async Task a_phrase_does_not_run_from_one_member_into_the_next()
    {
        configure(x => x.FullTextIndex(m => m.Title, m => m.Body));

        var id = Guid.NewGuid();
        await storeAsync(new Memory { Id = id, Title = "ends with brown", Body = "fox starts here" });

        await using var session = theStore.QuerySession();
        var phrase = await session.Query<Memory>().Where(x => x.PhraseSearch("brown fox")).ToListAsync(Ct);
        phrase.ShouldBeEmpty();
    }

    [Fact]
    public async Task ranking_the_index_counts_a_term_in_every_member()
    {
        configure(x => x.FullTextIndex(m => m.Title, m => m.Body));

        var both = Guid.NewGuid();
        var one = Guid.NewGuid();
        await storeAsync(
            new Memory { Id = both, Title = "fox", Body = "fox" },
            new Memory { Id = one, Title = "fox", Body = "dog" });

        await using var session = theStore.QuerySession();
        var ranked = await session.FullTextSearchWithScoresAsync<Memory>("fox", token: Ct);

        ranked.Select(x => x.Document.Id).ShouldBe([both, one]);
        ranked[0].Score.ShouldBeGreaterThan(ranked[1].Score);
    }

    [Fact]
    public async Task declared_weights_decide_which_member_counts_for_more()
    {
        configure(x => x.WeightedFullTextIndex(idx => idx
            .Weighted(m => m.Title, 5)
            .Weighted(m => m.Body)));

        var inTitle = Guid.NewGuid();
        var inBody = Guid.NewGuid();
        await storeAsync(
            new Memory { Id = inTitle, Title = "fox", Body = "dog" },
            new Memory { Id = inBody, Title = "dog", Body = "fox" });

        await using var session = theStore.QuerySession();
        var ranked = await session.FullTextSearchWithScoresAsync<Memory>("fox", token: Ct);
        ranked.Select(x => x.Document.Id).ShouldBe([inTitle, inBody]);

        // Naming a member ranks that member alone, whatever its weight in the index.
        var bodyOnly = await session.FullTextSearchAsync<Memory>(x => x.Body, "fox", token: Ct);
        bodyOnly.Select(x => x.Id).ShouldBe([inBody]);
    }

    [Fact]
    public async Task the_index_ranking_of_one_member_is_the_member_ranking()
    {
        // One member of weight 1 renders the same statement gh-611 shipped, so the two scores agree.
        configure(x => x.FullTextIndex(m => m.Body));

        await storeAsync(
            new Memory { Id = Guid.NewGuid(), Body = "the fox and the fox" },
            new Memory { Id = Guid.NewGuid(), Body = "a fox among many other words here" });

        await using var session = theStore.QuerySession();
        var byIndex = await session.FullTextSearchWithScoresAsync<Memory>("fox", token: Ct);
        var byMember = await session.FullTextSearchWithScoresAsync<Memory>(x => x.Body, "fox", token: Ct);

        byIndex.Select(x => (x.Document.Id, x.Score)).ShouldBe(byMember.Select(x => (x.Document.Id, x.Score)));
    }

    [Fact]
    public async Task a_zero_weight_member_still_matches_without_counting()
    {
        configure(x => x.WeightedFullTextIndex(idx => idx
            .Weighted(m => m.Title)
            .Weighted(m => m.Body, 0)));

        var inBody = Guid.NewGuid();
        await storeAsync(new Memory { Id = inBody, Title = "dog", Body = "fox" });

        await using var session = theStore.QuerySession();
        var ranked = await session.FullTextSearchWithScoresAsync<Memory>("fox", token: Ct);
        ranked.Single().Score.ShouldBe(0);
    }

    // ---- the whole document, collections and objects ------------------------------------------------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task a_whole_document_index_finds_every_string_and_nothing_else(bool nativeJson)
    {
        configure(x => x.FullTextIndex(), nativeJson);

        var id = Guid.NewGuid();
        await storeAsync(new Memory
        {
            Id = id,
            Title = "retry",
            Body = "body words",
            Tags = ["alpha", "beta"],
            Detail = new Detail { Note = "deeply nested", Aliases = ["gamma"] },
            Rating = 4242
        });

        (await plainTextSearchAsync("retry")).ShouldBe([id]);
        (await plainTextSearchAsync("beta")).ShouldBe([id]);
        (await plainTextSearchAsync("nested")).ShouldBe([id]);
        (await plainTextSearchAsync("gamma")).ShouldBe([id]);

        // Property names, numbers and the like are not the document's text.
        (await plainTextSearchAsync("title")).ShouldBeEmpty();
        (await plainTextSearchAsync("aliases")).ShouldBeEmpty();
        (await plainTextSearchAsync("4242")).ShouldBeEmpty();

        await using var session = theStore.QuerySession();
        var ranked = await session.FullTextSearchWithScoresAsync<Memory>("gamma", token: Ct);
        ranked.Single().Document.Id.ShouldBe(id);
    }

    [Fact]
    public async Task a_collection_member_indexes_each_of_its_strings()
    {
        configure(x => x.FullTextIndex(m => m.Title, m => m.Tags, m => m.Detail));

        var id = Guid.NewGuid();
        var other = Guid.NewGuid();
        await storeAsync(
            new Memory { Id = id, Title = "a memory", Tags = ["deploy", "postmortem"], Detail = new Detail { Aliases = ["incident"] } },
            new Memory { Id = other, Title = "another", Body = "postmortem in the body, which is not indexed" });

        (await plainTextSearchAsync("postmortem")).ShouldBe([id]);
        (await plainTextSearchAsync("incident")).ShouldBe([id]);
        (await plainTextSearchAsync("deploy")).ShouldBe([id]);
    }

    [Fact]
    public async Task a_later_write_retokenizes_a_whole_document()
    {
        configure(x => x.FullTextIndex());

        var id = Guid.NewGuid();
        await storeAsync(new Memory { Id = id, Tags = ["before"] });
        await storeAsync(new Memory { Id = id, Tags = ["after"] });

        (await plainTextSearchAsync("before")).ShouldBeEmpty();
        (await plainTextSearchAsync("after")).ShouldBe([id]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task declaring_a_whole_document_index_backfills_what_is_already_stored(bool nativeJson)
    {
        configure(_ => { }, nativeJson);
        await theStore.Advanced.CleanAsync<Memory>(Ct);

        var id = Guid.NewGuid();
        await storeAsync(new Memory { Id = id, Tags = ["preexisting"], Detail = new Detail { Note = "older" } });

        configure(x => x.FullTextIndex(), nativeJson);

        (await plainTextSearchAsync("preexisting")).ShouldBe([id]);
        (await plainTextSearchAsync("older")).ShouldBe([id]);
    }

    [Fact]
    public async Task the_schema_converges_with_a_whole_document_and_a_collection_index()
    {
        // pc_json_text and a trigger that cross-applies it are compared against sys.sql_modules like
        // every other modeled object, so a body SQL Server stored differently would drift on every pass.
        ConfigureStore(opts =>
        {
            opts.Schema.For<Memory>().FullTextIndex(x => x.Title, x => x.Tags);
            opts.Schema.For<Detail>().FullTextIndex(FullTextTokenizer.Porter);
        });

        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync();
        await theStore.Database.AssertDatabaseMatchesConfigurationAsync();

        // A whole-document Porter index stems what it reads, like any other.
        await using (var session = theStore.LightweightSession())
        {
            session.Store(new Detail { Note = "configuring retries" });
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.Query<Detail>().Where(x => x.PlainTextSearch("configure retry")).ToListAsync(Ct))
            .Count.ShouldBe(1);
    }

    // ---- refusals -------------------------------------------------------------------------------------

    [Fact]
    public async Task a_document_level_search_refuses_a_type_with_several_indexes()
    {
        configure(x => x.FullTextIndex(m => m.Title).FullTextIndex(m => m.Body));

        await using var session = theStore.QuerySession();

        var linq = await Should.ThrowAsync<Exception>(() =>
            session.Query<Memory>().Where(x => x.PlainTextSearch("fox")).ToListAsync(Ct));
        linq.Message.ShouldContain("2 full-text indexes");

        var ranked = await Should.ThrowAsync<InvalidOperationException>(() =>
            session.FullTextSearchAsync<Memory>("fox", token: Ct));
        ranked.Message.ShouldContain("(Title); (Body)");
    }

    [Fact]
    public void a_member_cannot_be_in_two_indexes_or_twice_in_one()
    {
        Should.Throw<InvalidOperationException>(() =>
                new DocumentMappingExpression<Memory>().FullTextIndex(x => x.Title).FullTextIndex(x => x.Title, x => x.Body))
            .Message.ShouldContain("already carries a full-text index on Title");

        Should.Throw<InvalidOperationException>(() =>
            new DocumentMappingExpression<Memory>().FullTextIndex(x => x.Title, x => x.Title));

        Should.Throw<InvalidOperationException>(() =>
                new DocumentMappingExpression<Memory>().FullTextIndex().FullTextIndex())
            .Message.ShouldContain("the whole document");
    }

    [Fact]
    public void a_member_with_no_text_and_a_weight_that_cannot_rank_are_refused()
    {
        Should.Throw<InvalidOperationException>(() =>
                new DocumentMappingExpression<Memory>().FullTextIndex(x => x.Rating))
            .Message.ShouldContain("has no text to index");

        Should.Throw<ArgumentOutOfRangeException>(() =>
            new DocumentMappingExpression<Memory>().WeightedFullTextIndex(idx => idx.Weighted(x => x.Title, double.NaN)));

        Should.Throw<ArgumentException>(() =>
            new DocumentMappingExpression<Memory>().WeightedFullTextIndex(_ => { }));
    }

    [Fact]
    public void one_call_is_one_index_in_declaration_order()
    {
        var expression = new DocumentMappingExpression<Memory>()
            .WeightedFullTextIndex(idx => idx.Weighted(x => x.Title, 3).Weighted(x => x.Tags))
            .FullTextIndex(FullTextTokenizer.Porter, x => x.Body);

        var indexes = expression.FullTextIndexes;
        indexes.Select(x => x.MemberName).ShouldBe(["Title", "Tags", "Body"]);
        indexes.Select(x => x.Weight).ShouldBe([3.0, 1.0, 1.0]);

        indexes[0].Group.ShouldBeSameAs(indexes[1].Group);
        indexes[2].Group.ShouldNotBeSameAs(indexes[0].Group);
        indexes[2].Group.Tokenizer.ShouldBe(FullTextTokenizer.Porter);

        // A string member is read exactly as before #1163, so its trigger text does not move.
        indexes[0].ReadsLeafText.ShouldBeFalse();
        indexes[1].ReadsLeafText.ShouldBeTrue();
    }
}
