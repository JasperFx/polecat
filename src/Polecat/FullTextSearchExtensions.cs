using System.Linq.Expressions;
using System.Reflection;
using Microsoft.Data.SqlClient;
using Polecat.Internal;
using Polecat.Linq.Members;
using Polecat.Linq.Parsing;
using Polecat.Linq.SqlGeneration;
using Polecat.Storage;
using Polecat.Storage.FullText;
using Weasel.SqlServer;

namespace Polecat;

/// <summary>
///     Ranked full-text search over a member declared with
///     <c>Schema.For&lt;T&gt;().FullTextIndex(...)</c>, scored with Okapi BM25.
/// </summary>
/// <remarks>
///     <para>
///         <b>Separate from the LINQ operators on purpose.</b> <c>Where(x =&gt; x.Body.PlainTextSearch(...))</c>
///         answers which documents match; this answers how well, which a <c>Where</c> has nowhere to
///         put. A ranked search is also what a hybrid search fuses (gh-612), so the scored overload
///         exists for the same reason <c>VectorSearchWithScoresAsync</c> does.
///     </para>
///     <para>
///         <b>BM25 needs no extra schema.</b> Every input is derivable from the token rows already
///         stored: term frequency is a count per document and term, document length a count per
///         document, document frequency a distinct count per term, and the corpus size and average
///         length are aggregates over those. The cost is that a query computes them — there is no
///         maintained statistics table, so ranking reads the whole token table for the member. That is
///         the right first trade: correct before fast, and a materialized statistics table is a
///         change this can absorb later without moving the API.
///     </para>
///     <para>
///         <b>Scores are comparable within one result set and not between two.</b> BM25's IDF term
///         depends on the corpus, so a document's score moves as other documents are written. Use it
///         to order, or as a relative floor within a search — not as a stored measure of relevance.
///     </para>
/// </remarks>
public static class FullTextSearchExtensions
{
    /// <summary>
    ///     The <paramref name="limit" /> documents matching <paramref name="text" /> best, most
    ///     relevant first.
    /// </summary>
    /// <param name="filter">
    ///     An optional predicate, applied BEFORE <paramref name="limit" /> — so the result is the best
    ///     <paramref name="limit" /> of the filtered set rather than the filtered remains of the best
    ///     <paramref name="limit" /> (#633). It supports and refuses exactly what
    ///     <c>Query&lt;T&gt;().Where(...)</c> does, because it is parsed by the same parser.
    /// </param>
    public static Task<IReadOnlyList<T>> FullTextSearchAsync<T>(
        this IQuerySession session,
        Expression<Func<T, object?>> member,
        string text,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
        => FullTextSearchAsync(session, member, text, FullTextSearchOptions.Default, limit, filter, token);

    /// <summary>
    ///     The same search with explicit BM25 parameters (#630).
    /// </summary>
    /// <remarks>
    ///     ⚠️ <b>An OVERLOAD rather than an optional parameter on the signature above, and
    ///     <paramref name="options" /> is REQUIRED here for two separate reasons.</b>
    ///     <para>
    ///         Adding an optional parameter to an existing public method is a <b>binary</b> break, not
    ///         merely a source one: optional arguments are resolved at the CALL SITE, so a caller's IL
    ///         hard-codes the full signature and any assembly compiled against an earlier Polecat that
    ///         is not recompiled throws <c>MissingMethodException</c> — while its source still
    ///         compiles, which is what makes it quiet. It bites where you cannot see it: a prebuilt
    ///         integration sitting between an application and Polecat. Marten states the same rule.
    ///     </para>
    ///     <para>
    ///         And <paramref name="options" /> cannot itself be optional, or the two overloads would be
    ///         AMBIGUOUS for every call that omits it — <c>FullTextSearchAsync(x =&gt; x.Body, "fox")</c>
    ///         would match both with all optionals omitted. Required, and positioned before the
    ///         optionals C# requires to come last, it is exactly the calls that pass options that bind
    ///         here and every existing call shape that still binds above.
    ///     </para>
    /// </remarks>
    public static async Task<IReadOnlyList<T>> FullTextSearchAsync<T>(
        this IQuerySession session,
        Expression<Func<T, object?>> member,
        string text,
        FullTextSearchOptions options,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
    {
        var built = await BuildAsync(session, member, text, limit, options, filter, token).ConfigureAwait(false);
        if (built is null) return [];

        return await ((QuerySession)session).QueryByBatchAsync<T>(built, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     The same search, each document paired with its BM25 score — larger is more relevant — for a
    ///     relevance floor, or for fusing with a vector ranking.
    /// </summary>
    /// <inheritdoc cref="FullTextSearchAsync{T}" />
    public static Task<IReadOnlyList<FullTextMatch<T>>> FullTextSearchWithScoresAsync<T>(
        this IQuerySession session,
        Expression<Func<T, object?>> member,
        string text,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
        => FullTextSearchWithScoresAsync(session, member, text, FullTextSearchOptions.Default, limit, filter,
            token);

    /// <inheritdoc cref="FullTextSearchAsync{T}(IQuerySession, Expression{Func{T, object}}, string, FullTextSearchOptions, int, Expression{Func{T, bool}}, CancellationToken)" />
    /// <summary>The scored search with explicit BM25 parameters (#630).</summary>
    public static async Task<IReadOnlyList<FullTextMatch<T>>> FullTextSearchWithScoresAsync<T>(
        this IQuerySession session,
        Expression<Func<T, object?>> member,
        string text,
        FullTextSearchOptions options,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
    {
        var built = await BuildAsync(session, member, text, limit, options, filter, token).ConfigureAwait(false);
        return await ScoredAsync<T>(session, built, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     The <paramref name="limit" /> documents matching <paramref name="text" /> best across the
    ///     type's full-text index — every member declared in its one <c>FullTextIndex(...)</c> call, or
    ///     the whole document — ranked as one BM25 score with the members' declared weights (#1163).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Marten's document-level search, ranked: a term found in any member counts, and a member
    ///         declared with a larger weight through <c>WeightedFullTextIndex</c> counts for more. Name a
    ///         member instead (<c>FullTextSearchAsync(x =&gt; x.Body, text)</c>) to rank that member alone.
    ///     </para>
    ///     <para>
    ///         Refused when the type declares no full-text index, or more than one, which a search that
    ///         names no member cannot choose between.
    ///     </para>
    /// </remarks>
    /// <inheritdoc cref="FullTextSearchAsync{T}(IQuerySession, Expression{Func{T, object}}, string, int, Expression{Func{T, bool}}, CancellationToken)" />
    public static Task<IReadOnlyList<T>> FullTextSearchAsync<T>(
        this IQuerySession session,
        string text,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
        => FullTextSearchAsync(session, text, FullTextSearchOptions.Default, limit, filter, token);

    /// <summary>The document-level search with explicit BM25 parameters.</summary>
    /// <inheritdoc cref="FullTextSearchAsync{T}(IQuerySession, string, int, Expression{Func{T, bool}}, CancellationToken)" />
    public static async Task<IReadOnlyList<T>> FullTextSearchAsync<T>(
        this IQuerySession session,
        string text,
        FullTextSearchOptions options,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
    {
        var built = await BuildForIndexAsync(session, text, limit, options, filter, token).ConfigureAwait(false);
        if (built is null) return [];

        return await ((QuerySession)session).QueryByBatchAsync<T>(built, token).ConfigureAwait(false);
    }

    /// <summary>The document-level search, each document paired with its BM25 score.</summary>
    /// <inheritdoc cref="FullTextSearchAsync{T}(IQuerySession, string, int, Expression{Func{T, bool}}, CancellationToken)" />
    public static Task<IReadOnlyList<FullTextMatch<T>>> FullTextSearchWithScoresAsync<T>(
        this IQuerySession session,
        string text,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
        => FullTextSearchWithScoresAsync(session, text, FullTextSearchOptions.Default, limit, filter, token);

    /// <summary>The scored document-level search with explicit BM25 parameters.</summary>
    /// <inheritdoc cref="FullTextSearchAsync{T}(IQuerySession, string, int, Expression{Func{T, bool}}, CancellationToken)" />
    public static async Task<IReadOnlyList<FullTextMatch<T>>> FullTextSearchWithScoresAsync<T>(
        this IQuerySession session,
        string text,
        FullTextSearchOptions options,
        int limit = 10,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
    {
        var built = await BuildForIndexAsync(session, text, limit, options, filter, token).ConfigureAwait(false);
        return await ScoredAsync<T>(session, built, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     A ranking over explicit members and weights, for the hybrid search's text leg, where the
    ///     weights may be the caller's <c>HybridSearchOptions.ColumnWeights</c> rather than the declared ones.
    /// </summary>
    internal static async Task<IReadOnlyList<T>> RankAsync<T>(
        IQuerySession session,
        IReadOnlyList<(FullTextIndex Member, double Weight)> columns,
        string text,
        int limit,
        Expression<Func<T, bool>>? filter,
        CancellationToken token) where T : notnull
    {
        var built = await BuildAsync(session, columns, text, limit, FullTextSearchOptions.Default, filter, token)
            .ConfigureAwait(false);
        if (built is null) return [];

        return await ((QuerySession)session).QueryByBatchAsync<T>(built, token).ConfigureAwait(false);
    }

    private static async Task<IReadOnlyList<FullTextMatch<T>>> ScoredAsync<T>(IQuerySession session,
        SqlBatch? built, CancellationToken token) where T : notnull
    {
        if (built is null) return [];

        var rows = await ((QuerySession)session).QueryByBatchAsync<T, double>(built, token)
            .ConfigureAwait(false);

        return rows.Select(row => new FullTextMatch<T>(row.Item1, row.Item2)).ToList();
    }

    private static Task<SqlBatch?> BuildForIndexAsync<T>(
        IQuerySession session,
        string text,
        int limit,
        FullTextSearchOptions? options,
        Expression<Func<T, bool>>? filter,
        CancellationToken token) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(session);
        var mapping = ((QuerySession)session).Providers.GetProvider(typeof(T)).Mapping;
        var group = ResolveGroup(mapping, typeof(T));
        return BuildAsync(session, group.DeclaredWeights(), text, limit, options, filter, token);
    }

    private static async Task<SqlBatch?> BuildAsync<T>(
        IQuerySession session,
        Expression<Func<T, object?>> member,
        string text,
        int limit,
        FullTextSearchOptions? options,
        Expression<Func<T, bool>>? filter,
        CancellationToken token) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(member);
        var index = ResolveMember(session, member);

        // A ranking over one member is that member alone, whatever its weight in its index: one weight
        // scales every score alike, so it could only move a relevance floor, never the order.
        return await BuildAsync(session, [(index, 1.0)], text, limit, options, filter, token)
            .ConfigureAwait(false);
    }

    /// <summary>The declared member <paramref name="member" /> names, or a refusal naming the declared ones.</summary>
    internal static FullTextIndex ResolveMember<T>(IQuerySession session, Expression<Func<T, object?>> member)
        where T : notnull
    {
        var mapping = ((QuerySession)session).Providers.GetProvider(typeof(T)).Mapping;
        var chain = ChainOf(member);
        var name = string.Join(".", chain.Select(x => x.Name));

        return mapping.FullTextIndexes.FirstOrDefault(x => x.MemberName == name)
               ?? throw new InvalidOperationException(
                   mapping.FullTextIndexes.Count == 0
                       ? $"'{typeof(T).Name}' declares no full-text index, so there is nothing to "
                         + $"search. Declare one with "
                         + $"Schema.For<{typeof(T).Name}>().FullTextIndex(x => x.{name})."
                       : $"'{typeof(T).Name}.{name}' is not a declared full-text member. Declared: "
                         + string.Join(", ", mapping.FullTextIndexes.Select(x => x.Describe())) + ".");
    }

    /// <summary>
    ///     The type's one full-text index, for a search that names no member (#1163), or a refusal: none
    ///     declared, or several, which a document-level search cannot choose between. Marten refuses the
    ///     same ambiguity.
    /// </summary>
    internal static FullTextIndexGroup ResolveGroup(DocumentMapping mapping, Type documentType)
    {
        var groups = mapping.FullTextGroups;
        if (groups.Count == 0)
        {
            throw new InvalidOperationException(
                $"'{documentType.Name}' declares no full-text index, so there is nothing to search. Declare "
                + $"one with Schema.For<{documentType.Name}>().FullTextIndex(x => x.Title, x => x.Body), or "
                + "FullTextIndex() for the whole document.");
        }

        if (groups.Count > 1)
        {
            throw new InvalidOperationException(
                $"'{documentType.Name}' declares {groups.Count} full-text indexes "
                + $"({string.Join("; ", groups.Select(x => x.Describe()))}), so a search that names no member "
                + "cannot tell which one to use. Declare the members in one FullTextIndex(...) call to rank "
                + "them together, or search a member by name.");
        }

        return groups[0];
    }

    /// <summary>
    ///     BM25 over a set of members ranked as one field (#1163): a term's frequency is the weighted sum
    ///     of its occurrences in each, a document's length is its token count over all of them, and a
    ///     term's document frequency counts a document once. With one member of weight 1 this is exactly
    ///     the single-member ranking gh-611 shipped.
    /// </summary>
    internal static async Task<SqlBatch?> BuildAsync<T>(
        IQuerySession session,
        IReadOnlyList<(FullTextIndex Member, double Weight)> columns,
        string text,
        int limit,
        FullTextSearchOptions? options,
        Expression<Func<T, bool>>? filter,
        CancellationToken token) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(text);
        if (limit < 1) throw new ArgumentOutOfRangeException(nameof(limit), limit, "limit must be at least 1");

        // Already validated — FullTextSearchOptions refuses an out-of-range k1 or b at construction,
        // so a bad value fails at the caller's own `new` with its own stack rather than here.
        options ??= new FullTextSearchOptions();

        // The token table has to exist before a statement names it — the same reason the vector search
        // ensures its table first. A store whose first act is a search would otherwise meet "Invalid
        // object name".
        await ((QuerySession)session).EnsureDocumentTableAsync(typeof(T), token).ConfigureAwait(false);

        var mapping = ((QuerySession)session).Providers.GetProvider(typeof(T)).Mapping;
        var index = columns[0].Member;

        // #642: through the index, so a Porter index is searched with stemmed terms. Every member of a
        // group shares its tokenizer, so the first member's rule is the group's.
        var terms = index.TokenizeQuery(text);

        // No terms is not an error and not everything — it is no match, the same answer the LINQ
        // operator gives for an empty search.
        if (terms.Length == 0) return null;

        var ftTable = SqlEscaping.QualifiedName(mapping.DatabaseSchemaName, FullTextIndex.TableNameFor(mapping));
        var docTable = mapping.QualifiedTableName;
        var conjoined = mapping.TenancyStyle == TenancyStyle.Conjoined;

        // Soft deletion, conjoined tenancy and the hierarchy discriminator for the DOCUMENT table,
        // from the one place all three search surfaces share (#723). typeof(T) rather than
        // mapping.DocumentType: the provider registry routes a sub-class to its ROOT's provider, so
        // the mapping here is the root's and the requested type is the only thing that still knows a
        // sub-class was asked for.
        //
        // ⚠️ The token-table scoping below is NOT this. Tokens are keyed by member and tenant and
        // carry no discriminator of their own — a sub-class's tokens live under the root's member
        // name, so narrowing them would drop every hit. The discriminator belongs on the join to the
        // document table, which is where these go.
        var docFilters = DocumentSearchFilters.For(mapping, typeof(T), session.TenantId, "d.");

        // #729: the discriminator, so a search for the ROOT of a hierarchy resolves each row to its
        // concrete type the way Query<Root>() does. LAST in the select list on purpose -- the
        // document reader finds it by NAME, but QueryByBatchAsync<T1, T2> still reads the score at a
        // fixed index, so anything inserted before scored.score would silently become the score.
        var discriminator = mapping.IsHierarchy() ? ", d.doc_type" : string.Empty;

        // IAdvancedSql replaces each '?' with @p0, @p1, ... in the order they appear in the TEXT, so
        // this list is built in exactly the order the placeholders below are written.
        var parameters = new List<object>();
        var termList = string.Join(", ", terms.Select(_ => "?"));
        var tenantFilter = conjoined ? " AND tenant_id = ?" : string.Empty;

        // #1163: one member is `member = ?`, exactly as before; several are `member IN (?, ...)`.
        var memberScope = columns.Count == 1
            ? "member = ?"
            : $"member IN ({string.Join(", ", columns.Select(_ => "?"))})";

        // The weighted term frequency. COUNT(*) for one member of weight 1, which is what it always was;
        // otherwise each token row counts its member's weight.
        var unweighted = columns.Count == 1 && columns[0].Weight == 1.0;
        var termFrequency = unweighted
            ? "COUNT(*)"
            : $"SUM(CASE member {string.Join(" ", columns.Select(_ => "WHEN ? THEN ?"))} END)";

        void AddMembers()
        {
            foreach (var column in columns) parameters.Add(column.Member.TokenKey);
        }

        void AddMemberScope()
        {
            AddMembers();
            parameters.AddRange(terms);
            if (conjoined) parameters.Add(session.TenantId);
        }

        // lens: members, [tenant]
        AddMembers();
        if (conjoined) parameters.Add(session.TenantId);

        // A weight can make a term frequency zero or negative (jasperfx#854 allows any finite weight), and
        // then BM25's denominator can be zero. NULLIF turns that one term's contribution into NULL, which
        // SUM skips, rather than failing the search with a divide by zero.
        var sql =
            $"""
             WITH lens AS (
                 SELECT doc_id, COUNT(*) AS dl FROM {ftTable}
                 WHERE {memberScope}{tenantFilter}
                 GROUP BY doc_id
             ),
             stats AS (SELECT COUNT(*) AS n, AVG(CAST(dl AS float)) AS avgdl FROM lens),
             tf AS (
                 SELECT doc_id, term, {termFrequency} AS tf FROM {ftTable}
                 WHERE {memberScope} AND term IN ({termList}){tenantFilter}
                 GROUP BY doc_id, term
             ),
             df AS (
                 SELECT term, COUNT(DISTINCT doc_id) AS df FROM {ftTable}
                 WHERE {memberScope} AND term IN ({termList}){tenantFilter}
                 GROUP BY term
             ),
             scored AS (
                 SELECT tf.doc_id,
                        SUM(LOG(1.0 + ((s.n - df.df + 0.5) / (df.df + 0.5)))
                            * ((tf.tf * (? + 1.0))
                               / {(unweighted ? "(" : "NULLIF(")}tf.tf + ? * (1.0 - ? + ? * (l.dl / s.avgdl)){(unweighted ? ")" : ", 0)")})) AS score
                 FROM tf
                 INNER JOIN df ON df.term = tf.term
                 INNER JOIN lens l ON l.doc_id = tf.doc_id
                 CROSS JOIN stats s
                 GROUP BY tf.doc_id
             )
             SELECT TOP(?) d.id, d.data, scored.score{discriminator}
             FROM scored INNER JOIN {docTable} d ON d.id = scored.doc_id
             {DocFilters(docFilters, filter is not null)}
             """;

        // tf: the CASE's member/weight pairs come first, in the SELECT list, then the WHERE.
        if (!unweighted)
        {
            foreach (var column in columns)
            {
                parameters.Add(column.Member.TokenKey);
                parameters.Add(column.Weight);
            }
        }

        AddMemberScope();  // tf
        AddMemberScope();  // df
        parameters.Add(options.K1);
        parameters.Add(options.K1);
        parameters.Add(options.B);
        parameters.Add(options.B);
        parameters.Add(limit);

        // In the order DocFilters rendered them, which is the order their placeholders appear.
        foreach (var docFilter in docFilters)
        {
            if (docFilter.Parameter is not null) parameters.Add(docFilter.Parameter);
        }

        // ⚠️ Built through a BatchBuilder rather than IAdvancedSql's '?' route (#633). A caller's
        // filter is an ISqlFragment that binds parameters of its own, and IAdvancedSql numbers
        // parameters by counting '?' characters in the TEXT — so a fragment has no way to take part.
        // AppendWithParameters keeps the '?' spelling above exactly as it was, then the fragment
        // continues from the same parameter counter.
        var batch = new SqlBatch();
        var builder = new BatchBuilder(batch);
        var bound = builder.AppendWithParameters(sql, '?');
        for (var i = 0; i < parameters.Count; i++)
        {
            bound[i].Value = parameters[i] ?? DBNull.Value;

            // ⚠️ AppendWithParameters hands back parameters typed as the provider's STRING type — it
            // only knows the placeholder, not the value. Assigning Value does not undo that, so an
            // nvarchar '50' reaches TOP(@p) and SQL Server refuses the whole statement. Resetting lets
            // the type be inferred from the value the way IAdvancedSql's own parameters always were.
            bound[i].ResetSqlDbType();
        }

        if (filter is not null)
        {
            builder.Append(" AND (");
            var memberFactory = new MemberFactory(((QuerySession)session).Options, mapping);
            new WhereClauseParser(memberFactory).Parse(filter.Body).Apply(builder);
            builder.Append(')');
        }

        builder.Append(" ORDER BY scored.score DESC");
        builder.Compile();

        return batch;
    }

    /// <summary>
    ///     The <see cref="DocumentSearchFilters" /> predicates rendered for this statement's
    ///     '?'-placeholder route. Soft-deleted rows keep their tokens — the trigger sees an UPDATE,
    ///     not a DELETE — so they have to be excluded here or a deleted document would come back
    ///     from a search.
    /// </summary>
    /// <remarks>
    ///     <c>WHERE 1=1</c> appears only when a caller's filter is going to be appended and there is
    ///     nothing else to hang it off — the alternative is deciding between <c>WHERE</c> and
    ///     <c>AND</c> at the append site, in two places.
    /// </remarks>
    private static string DocFilters(
        IReadOnlyList<DocumentSearchFilters.SearchFilter> filters, bool hasFilter)
    {
        if (filters.Count > 0)
        {
            return "WHERE " + string.Join(" AND ", filters.Select(x => x.ToPlaceholderSql()));
        }

        return hasFilter ? "WHERE 1=1" : string.Empty;
    }

    /// <summary>The member chain of <c>x =&gt; x.A.B</c>, unwrapping the boxing convert.</summary>
    private static MemberInfo[] ChainOf<T>(Expression<Func<T, object?>> member)
    {
        var body = member.Body;
        while (body is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } unary)
        {
            body = unary.Operand;
        }

        var chain = new List<MemberInfo>();
        while (body is MemberExpression access)
        {
            chain.Insert(0, access.Member);
            body = access.Expression!;
        }

        if (chain.Count == 0 || body is not ParameterExpression)
        {
            throw new ArgumentException(
                "The full-text member must be a plain member access on the document, like x => x.Body.",
                nameof(member));
        }

        return chain.ToArray();
    }
}

/// <summary>A document and its BM25 score. Larger is more relevant.</summary>
public sealed record FullTextMatch<T>(T Document, double Score);

/// <summary>
///     The Okapi BM25 tuning constants used by <see cref="FullTextSearchExtensions.FullTextSearchAsync{T}" />
///     and its scored sibling. The defaults are the conventional ones and are what every call used
///     before this type existed (gh-611), so omitting it changes nothing.
/// </summary>
/// <remarks>
///     <para>
///         <b>Per call rather than per index, and that is the point of it.</b> One corpus is often
///         queried two ways — a title field wants very little length normalization, a body field wants
///         the default — and binding the constants to the index would force a second index to express
///         that. They are bound as SQL parameters, so a different <c>k1</c> reuses the same query plan.
///     </para>
///     <para>
///         ⚠️ <b>Scores computed with different options are not comparable with each other</b>, on top
///         of BM25 scores already not being comparable across corpora. A relevance floor tuned against
///         the defaults is meaningless against <c>b = 0</c>. Ordering within one result set is what
///         these are safe for.
///     </para>
///     <para>
///         <b>Deliberately not carried by <c>HybridSearchOptions</c>.</b> That type is shared across
///         the Critter Stack from <c>JasperFx.Events.Vectors</c> (#633) and Polecat does not get to add
///         members to it — and gh-640 settled that a shared option Polecat cannot honor is refused by
///         name rather than ignored. A hybrid search therefore scores its text leg with the defaults.
///     </para>
/// </remarks>
public sealed record FullTextSearchOptions
{
    /// <summary>The conventional BM25 term-frequency saturation, and what gh-611 hard-coded.</summary>
    public const double DefaultK1 = 1.2;

    /// <summary>The conventional BM25 length normalization, and what gh-611 hard-coded.</summary>
    public const double DefaultB = 0.75;

    private readonly double _k1 = DefaultK1;
    private readonly double _b = DefaultB;

    /// <summary>
    ///     Construct a set of BM25 constants. Both are optional and both default to the conventional
    ///     value, so <c>new FullTextSearchOptions(B: 0)</c> changes only length normalization.
    /// </summary>
    /// <remarks>
    ///     ⚠️ <b>An ORDINARY constructor rather than a positional record, and the difference is not
    ///     cosmetic.</b> A positional record whose parameter has a hand-written property of the same
    ///     name does NOT assign that property — the compiler stops synthesizing one and warns CS8907
    ///     rather than erroring, so the backing fields keep their default <c>0</c>. Written that way
    ///     first, this type silently produced <c>k1 = 0, b = 0</c> for every caller, which is not a
    ///     crash: BM25 simply collapses to IDF, every document carrying a term ties every other, and
    ///     the ranking quietly stops ranking. Three existing gh-611 facts caught it. Validation has to
    ///     live in the <c>init</c> accessors (see <see cref="K1" />), so the assignment has to be
    ///     explicit and this is what makes it so.
    /// </remarks>
    /// <param name="K1">
    ///     Term-frequency saturation: how much the second and third occurrence of a term in a document
    ///     add over the first. <c>0</c> is legal and means "ignore term frequency entirely" — a
    ///     document's score becomes the sum of its matched terms' IDF. Must not be negative, NaN or
    ///     infinite.
    /// </param>
    /// <param name="B">
    ///     Length normalization: how much a long document is penalized for saying the same thing at
    ///     greater length. <c>0</c> turns it off, so a long document with the same term frequency ties
    ///     a short one; <c>1</c> is full normalization. Must be within <c>[0, 1]</c>.
    /// </param>
    /// <summary>
    ///     The BM25 parameters gh-611 shipped with, and what the overloads that take no options use.
    /// </summary>
    /// <remarks>
    ///     A single shared instance rather than a fresh one per call: the record is immutable and its
    ///     values are the defaults, so every caller that names no options is asking the same question.
    /// </remarks>
    public static readonly FullTextSearchOptions Default = new();

    public FullTextSearchOptions(double K1 = DefaultK1, double B = DefaultB)
    {
        this.K1 = K1;
        this.B = B;
    }

    /// <inheritdoc cref="FullTextSearchOptions(double, double)" />
    /// <remarks>
    ///     ⚠️ Validated in the <c>init</c> accessor rather than in the constructor on purpose. A
    ///     record's <c>with</c> expression runs the compiler-generated copy constructor, which does
    ///     NOT re-run the one above — so constructor validation alone would let
    ///     <c>options with { B = 4 }</c> through, and BM25 would return a nonsense ranking rather than
    ///     refuse.
    /// </remarks>
    public double K1
    {
        get => _k1;
        init => _k1 = value is >= 0 and <= double.MaxValue
            ? value
            : throw new ArgumentOutOfRangeException(nameof(K1), value,
                "BM25's k1 is a term-frequency saturation and cannot be negative, NaN or infinite. "
                + $"Use 0 to ignore term frequency entirely, or omit it for the conventional {DefaultK1}.");
    }

    /// <inheritdoc cref="K1" />
    public double B
    {
        get => _b;
        init => _b = value is >= 0 and <= 1
            ? value
            : throw new ArgumentOutOfRangeException(nameof(B), value,
                "BM25's b is a length normalization and has to be within [0, 1]. Use 0 to turn length "
                + $"normalization off, 1 for full normalization, or omit it for the conventional {DefaultB}.");
    }
}
