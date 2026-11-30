using JasperFx.Events.Vectors;
using Polecat.Storage;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Storage;

/// <summary>
///     Vector search over a member declared with <c>Schema.For&lt;T&gt;().VectorIndex(...)</c>.
/// </summary>
/// <remarks>
///     <para>
///         The embedding is a persisted computed <c>VECTOR(n)</c> column over the JSON, so the write
///         path is untouched and the column cannot drift from the document. The tests that matter are
///         the ones proving that: a row written before the declaration existed is still searchable,
///         and a row updated by raw SQL past Polecat ranks by its new vector.
///     </para>
/// </remarks>
public class vector_search_tests: OneOffConfigurationsContext
{
    public class Passage
    {
        public Guid Id { get; set; }
        public string Text { get; set; } = string.Empty;
        public float[]? Embedding { get; set; }
    }

    public class Unindexed
    {
        public Guid Id { get; set; }
        public float[]? Embedding { get; set; }
    }

    private static readonly Guid East = Guid.NewGuid();
    private static readonly Guid North = Guid.NewGuid();
    private static readonly Guid Between = Guid.NewGuid();
    private static readonly Guid FarEast = Guid.NewGuid();
    private static readonly Guid Blank = Guid.NewGuid();

    /// <summary>
    ///     The CI matrix runs an `edge` lane against Azure SQL Edge, which has neither the native
    ///     json type nor VECTOR — so every fact that reaches the database has to say so rather than
    ///     fail with "Type VECTOR is not a defined system type". The same shape
    ///     <c>ConnectionSource.SupportsNativeJson</c> already has.
    /// </summary>
    private static void requiresVectorSupport()
        => Assert.SkipUnless(ConnectionSource.SupportsVector,
            "This SQL Server build has no VECTOR type (Azure SQL Edge, or pre-2025).");

    private async Task<IDocumentStore> aStoreWithPassages()
    {
        requiresVectorSupport();

        ConfigureStore(opts =>
        {
            opts.Schema.For<Passage>().VectorIndex(x => x.Embedding, 3);
            opts.Schema.For<Unindexed>();
        });

        await using var session = theStore.LightweightSession();
        session.Store(
            new Passage { Id = East, Text = "points east", Embedding = [1, 0, 0] },
            new Passage { Id = North, Text = "points north", Embedding = [0, 1, 0] },
            new Passage { Id = Between, Text = "between", Embedding = [0.7f, 0.7f, 0] },
            new Passage { Id = FarEast, Text = "further, same direction", Embedding = [5, 0, 0] },
            new Passage { Id = Blank, Text = "no embedding", Embedding = null });
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        return theStore;
    }

    // ---- the declaration -------------------------------------------------------------------------

    [Fact]
    public void the_column_expression_uses_json_query_not_json_value()
    {
        // JSON_VALUE answers NULL for an array, of any size, so the scalar form every other computed
        // column here uses cannot carry an embedding at all.
        var index = new VectorIndex("$.embedding", null, 768, DistanceFunction.Cosine);

        index.ColumnExpression().ShouldBe("CAST(JSON_QUERY(data, '$.embedding') AS VECTOR(768))");
        index.ColumnName.ShouldBe("vec_embedding");
    }

    [Fact]
    public void every_metric_is_a_distance_on_sql_server()
    {
        // Including dot, which the engine returns negated — so one ORDER BY serves all three and the
        // promise DistanceFunction makes on every store holds here with nothing to correct.
        VectorIndex.MetricName(DistanceFunction.Cosine).ShouldBe("cosine");
        VectorIndex.MetricName(DistanceFunction.L2).ShouldBe("euclidean");
        VectorIndex.MetricName(DistanceFunction.InnerProduct).ShouldBe("dot");
    }

    [Fact]
    public void declaring_is_refused_by_name_for_the_wrong_member_type_dimensions_or_twice()
    {
        Should.Throw<InvalidOperationException>(() =>
                new DocumentMappingExpression<Passage>().VectorIndex(x => x.Text, 3))
            .Message.ShouldContain("which cannot hold an embedding");

        Should.Throw<ArgumentOutOfRangeException>(() =>
            new DocumentMappingExpression<Passage>().VectorIndex(x => x.Embedding, 0));

        Should.Throw<InvalidOperationException>(() =>
                new DocumentMappingExpression<Passage>()
                    .VectorIndex(x => x.Embedding, 3)
                    .VectorIndex(x => x.Embedding, 4))
            .Message.ShouldContain("already carries a vector index");
    }

    [Fact]
    public void a_dimension_count_above_sql_servers_vector_maximum_is_refused_at_declaration()
    {
        // #1164: VECTOR(1999) is Msg 2717 on SQL Server 2025, so a 3072-dimension model used to be
        // accepted here and refused by the computed column's DDL, far from the line that chose it.
        VectorIndex.MaxDimensions.ShouldBe(1998);

        var refused = Should.Throw<ArgumentOutOfRangeException>(() =>
            new DocumentMappingExpression<Passage>().VectorIndex(x => x.Embedding, 3072));
        refused.Message.ShouldContain("3072-dimension");
        refused.Message.ShouldContain("at most 1998");

        // The maximum itself is fine.
        new DocumentMappingExpression<Passage>().VectorIndex(x => x.Embedding, VectorIndex.MaxDimensions)
            .VectorIndexes.Single().Dimensions.ShouldBe(1998);
    }

    [Fact]
    public async Task the_maximum_is_what_the_engine_accepts()
    {
        // Pins the constant to the engine rather than to the documentation: 1998 builds, 1999 does not.
        requiresVectorSupport();

        await using var conn = new Microsoft.Data.SqlClient.SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(TestContext.Current.CancellationToken);

        await using (var ok = conn.CreateCommand())
        {
            ok.CommandText = $"DECLARE @v VECTOR({VectorIndex.MaxDimensions}); SELECT 1;";
            (await ok.ExecuteScalarAsync(TestContext.Current.CancellationToken)).ShouldBe(1);
        }

        await using var tooBig = conn.CreateCommand();
        tooBig.CommandText = $"DECLARE @v VECTOR({VectorIndex.MaxDimensions + 1}); SELECT 1;";
        var ex = await Should.ThrowAsync<Microsoft.Data.SqlClient.SqlException>(() =>
            tooBig.ExecuteScalarAsync(TestContext.Current.CancellationToken));
        ex.Number.ShouldBe(2717);
    }

    // ---- searching -------------------------------------------------------------------------------

    [Fact]
    public async Task nearest_first_by_cosine_and_the_limit_holds()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();

        var nearest = await session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 1, 0, 0 },
            3, token: TestContext.Current.CancellationToken);

        // Cosine ignores magnitude, so east and far-east tie at 0, then between, then north.
        nearest.Select(x => x.Id).Take(2).ShouldBe([East, FarEast], true);
        nearest[2].Id.ShouldBe(Between);
        nearest.Count.ShouldBe(3);
    }

    [Fact]
    public async Task scores_are_distances_smaller_is_closer_under_every_metric()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();
        var query = new float[] { 1, 0, 0 };
        var token = TestContext.Current.CancellationToken;

        var cosine = await session.VectorSearchWithScoresAsync<Passage>(x => x.Embedding, query, 4, token: token);
        cosine.Select(m => m.Distance).ShouldBeInOrder();
        cosine[0].Distance.ShouldBe(0, 1e-5);
        cosine.Single(m => m.Document.Id == North).Distance.ShouldBe(1, 1e-5);

        // Euclidean does not ignore magnitude: far-east is now far.
        var l2 = await session.VectorSearchWithScoresAsync<Passage>(x => x.Embedding, query, 4,
            DistanceFunction.L2, token: token);
        l2[0].Document.Id.ShouldBe(East);
        l2.Single(m => m.Document.Id == FarEast).Distance.ShouldBe(4, 1e-5);

        // Dot comes back negated, so it is still a distance: far-east is the best match.
        var dot = await session.VectorSearchWithScoresAsync<Passage>(x => x.Embedding, query, 4,
            DistanceFunction.InnerProduct, token: token);
        dot[0].Document.Id.ShouldBe(FarEast);
        dot[0].Distance.ShouldBe(-5, 1e-5);
    }

    [Fact]
    public async Task a_document_with_no_embedding_is_skipped_not_scored()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();

        var all = await session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 0, 0, 1 },
            10, token: TestContext.Current.CancellationToken);

        all.Select(x => x.Id).ShouldNotContain(Blank);
        all.Count.ShouldBe(4);
    }

    [Fact]
    public async Task a_write_that_bypassed_polecat_still_ranks_by_the_new_vector()
    {
        // The reason the column is computed rather than written: it cannot drift from the document.
        var store = await aStoreWithPassages();

        await using (var conn = await OpenConnectionAsync())
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText =
                $"UPDATE {GetType().Name.ToLowerInvariant()}.pc_doc_passage SET data = JSON_MODIFY(CAST(data AS nvarchar(max)), "
                + "'$.embedding', JSON_QUERY('[0,0,1]')) WHERE id = @id";
            cmd.Parameters.AddWithValue("@id", North);
            (await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken)).ShouldBe(1);
        }

        await using var session = store.QuerySession();
        var nearest = await session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 0, 0, 1 },
            1, token: TestContext.Current.CancellationToken);

        nearest.Single().Id.ShouldBe(North);
    }

    [Fact]
    public async Task declaring_a_vector_on_a_type_that_already_has_rows_needs_no_backfill()
    {
        requiresVectorSupport();

        // The payoff of a computed column over a written one. The rows below are stored by a store
        // that has never heard of a vector index; adding the declaration runs one ALTER TABLE and
        // every existing row is searchable at once, because SQL Server computes a PERSISTED column
        // for the rows already there.
        var token = TestContext.Current.CancellationToken;
        var before = Guid.NewGuid();

        ConfigureStore(_ => { });
        await using (var session = theStore.LightweightSession())
        {
            session.Store(new Passage { Id = before, Text = "written first", Embedding = [0, 0, 1] });
            await session.SaveChangesAsync(token);
        }

        ConfigureStore(opts => opts.Schema.For<Passage>().VectorIndex(x => x.Embedding, 3));

        await using var query = theStore.QuerySession();
        var nearest = await query.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 0, 0, 1 },
            1, token: token);

        nearest.Single().Id.ShouldBe(before);
    }

    // ---- the filter (#633 / jasperfx#843) -------------------------------------------------------

    /// <summary>
    ///     ⚠️ <b>The filter is applied BEFORE the limit, so the result is the top-k of the filtered
    ///     set rather than the filtered remains of the top-k.</b> With the filter applied afterwards
    ///     this returns one row, not two — which is the bug the ordering exists to prevent.
    /// </summary>
    [Fact]
    public async Task the_filter_runs_before_the_limit()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();
        var token = TestContext.Current.CancellationToken;

        // Unfiltered, the two nearest to [1,0,0] are East and FarEast (cosine ignores magnitude).
        var unfiltered = await session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 1, 0, 0 },
            2, token: token);
        unfiltered.Select(x => x.Id).ShouldBe([East, FarEast], true);

        // Excluding East leaves FarEast first and Between second — TWO rows, because the filter is in
        // the WHERE rather than applied to what the limit already returned.
        var filtered = await session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 1, 0, 0 },
            2, filter: x => x.Text != "points east", token: token);

        filtered.Count.ShouldBe(2);
        filtered.Select(x => x.Id).ShouldBe([FarEast, Between]);
    }

    /// <summary>
    ///     The predicate is parsed by the same parser that backs <c>Query&lt;T&gt;().Where(...)</c>, so
    ///     anything LINQ supports reaches vector search — including the operators that are not plain
    ///     equality.
    /// </summary>
    [Fact]
    public async Task the_filter_supports_what_linq_supports()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();
        var token = TestContext.Current.CancellationToken;

        var startsWith = await session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 1, 0, 0 },
            10, filter: x => x.Text.StartsWith("points"), token: token);
        startsWith.Select(x => x.Id).ShouldBe([East, North], true);

        var contains = await session.VectorSearchWithScoresAsync<Passage>(x => x.Embedding,
            new float[] { 1, 0, 0 }, 10,
            filter: x => x.Text.Contains("direction") || x.Text == "between", token: token);
        contains.Select(x => x.Document.Id).ShouldBe([FarEast, Between]);
    }

    /// <summary>
    ///     The store's own implicit predicates are in ADDITION to the filter, not instead of it — a
    ///     document with no embedding stays out however permissive the filter is.
    /// </summary>
    [Fact]
    public async Task the_filter_does_not_replace_the_search_own_predicates()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();

        var all = await session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 0, 0, 1 },
            10, filter: x => x.Text != "nothing at all", token: TestContext.Current.CancellationToken);

        all.Select(x => x.Id).ShouldNotContain(Blank);
        all.Count.ShouldBe(4);
    }

    /// <summary>
    ///     A predicate LINQ refuses is refused here, with LINQ's own message — because there is one
    ///     parser rather than a second dialect for search.
    /// </summary>
    [Fact]
    public async Task the_filter_refuses_what_linq_refuses()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();

        await Should.ThrowAsync<JasperFx.BadLinqExpressionException>(() =>
            session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 1, 0, 0 }, 10,
                filter: x => x.Text.GetHashCode() == 3,
                token: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task refusals_name_the_problem()
    {
        var store = await aStoreWithPassages();
        await using var session = store.QuerySession();
        var token = TestContext.Current.CancellationToken;

        var noIndex = await Should.ThrowAsync<InvalidOperationException>(() =>
            session.VectorSearchAsync<Unindexed>(x => x.Embedding, new float[] { 1, 0, 0 }, token: token));
        noIndex.Message.ShouldContain("'Unindexed' declares no vector index");

        var wrongMember = await Should.ThrowAsync<InvalidOperationException>(() =>
            session.VectorSearchAsync<Passage>(x => x.Text, new float[] { 1, 0, 0 }, token: token));
        wrongMember.Message.ShouldContain("is not a declared vector member");
        wrongMember.Message.ShouldContain("Declared: Embedding");

        var wrongLength = await Should.ThrowAsync<ArgumentException>(() =>
            session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 1, 0 }, token: token));
        wrongLength.Message.ShouldContain("has 2 dimensions but 'Passage.Embedding' was declared with 3");

        await Should.ThrowAsync<ArgumentOutOfRangeException>(() =>
            session.VectorSearchAsync<Passage>(x => x.Embedding, new float[] { 1, 0, 0 }, 0, token: token));
    }
}
