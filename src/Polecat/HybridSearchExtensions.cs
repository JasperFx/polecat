using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using JasperFx.Events.Vectors;
using Polecat.Internal;
using Polecat.Linq;
using Polecat.Storage.FullText;

namespace Polecat;

/// <summary>
///     Hybrid search: reciprocal rank fusion over a full-text leg (gh-611) and a vector leg (gh-605).
/// </summary>
/// <remarks>
///     <para>
///         <b>Every type this surface used to declare now comes from
///         <c>JasperFx.Events.Vectors</c> (#633).</b> <see cref="HybridSearchOptions" />,
///         <see cref="HybridMatch{T}" /> and <see cref="HybridTextStyle" /> were Polecat's own, and
///         Marten and Fisher each had a copy; one type is what makes a default — notably
///         <c>Distance = null</c>, "the metric the index declared" — one decision rather than three.
///     </para>
///     <para>
///         ⚠️ <b>The shared <see cref="HybridTextStyle" /> has two members and Polecat's had three.</b>
///         <c>Phrase</c> is gone from this surface rather than renamed: both shared members are safe to
///         hand a search box's raw contents, and that is the property the short list exists to keep.
///         Phrase search is reachable from <c>Query&lt;T&gt;().Where(x =&gt; x.Body.PhraseSearch(...))</c>,
///         where a malformed query fails only the call the caller made rather than both legs of a fused
///         search.
///     </para>
///     <para>
///         <b>The shape matches Fisher's so application code ports unchanged</b>, and since #1163 so
///         does the meaning. The portable overload's text leg is the type's one full-text index — every
///         member declared in its <c>FullTextIndex(...)</c> call, or the whole document — ranked as one
///         BM25 score, with <see cref="HybridSearchOptions.ColumnWeights" /> honoured one weight per
///         member in declaration order. A type with several full-text indexes is refused by that overload
///         and searched through the one that names the text member.
///     </para>
///     <para>
///         <b>Both legs read through their own tested paths.</b> The text leg is
///         <c>FullTextSearchAsync</c> with its BM25 ordering, the vector leg is
///         <c>VectorSearchAsync</c> — so the tenancy filters, soft-delete filters and existing
///         refusals all apply here without being restated, and a fix to either leg reaches this.
///     </para>
///     <para>
///         <b>Only the ranks are fused, never the scores.</b> BM25 and a vector distance are not on
///         one scale and no normalization makes them comparable across corpora; RRF's whole appeal is
///         that it needs only the ordering each leg already produces. The fusion itself is
///         <see cref="ReciprocalRankFusion" />, shared rather than private since #633.
///     </para>
/// </remarks>
public static class HybridSearchExtensions
{
    /// <summary>
    ///     The <paramref name="limit" /> documents ranked highest by reciprocal rank fusion over a
    ///     full-text search for <paramref name="text" /> and a vector search for
    ///     <paramref name="query" />.
    /// </summary>
    /// <param name="filter">
    ///     An optional predicate, applied to BOTH legs before each leg's candidate depth — otherwise
    ///     rows the caller will discard consume the depth, and the fused order is a ranking of a set
    ///     that includes them (jasperfx#843).
    /// </param>
    [RequiresUnreferencedCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    [RequiresDynamicCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    public static async Task<IReadOnlyList<T>> HybridSearchAsync<T>(
        this IQuerySession session,
        Expression<Func<T, object?>> member,
        string text,
        ReadOnlyMemory<float> query,
        int limit = 10,
        HybridSearchOptions? options = null,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
        => (await session.HybridSearchWithScoresAsync(member, text, query, limit, options, filter, token)
                .ConfigureAwait(false))
            .Select(x => x.Document)
            .ToList();

    /// <summary>
    ///     The same search, each document paired with its fused score — larger is better — for a
    ///     relevance floor.
    /// </summary>
    /// <inheritdoc cref="HybridSearchAsync{T}" />
    [RequiresUnreferencedCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    [RequiresDynamicCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    public static Task<IReadOnlyList<HybridMatch<T>>> HybridSearchWithScoresAsync<T>(
        this IQuerySession session,
        Expression<Func<T, object?>> member,
        string text,
        ReadOnlyMemory<float> query,
        int limit = 10,
        HybridSearchOptions? options = null,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(session);

        var mapping = ((QuerySession)session).Providers.GetProvider(typeof(T)).Mapping;

        // #1163: the text leg is the type's one full-text index, every member of it ranked together --
        // which is what Marten's whole-index text leg and Fisher's whole-table one are.
        FullTextIndexGroup group;
        try
        {
            group = FullTextSearchExtensions.ResolveGroup(mapping, typeof(T));
        }
        catch (InvalidOperationException e)
        {
            throw new InvalidOperationException(
                "A hybrid search's text leg needs exactly one full-text index. " + e.Message
                + (mapping.FullTextGroups.Count > 1 ? " Or use the overload that names the text member." : ""));
        }

        return SearchAsync(session, group.Members, null, member, text, query, limit, options, filter, token);
    }

    /// <summary>
    ///     Hybrid search naming both members explicitly — for a type whose text and vector live on
    ///     members the portable overload cannot infer.
    /// </summary>
    /// <inheritdoc cref="HybridSearchAsync{T}" />
    [RequiresUnreferencedCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    [RequiresDynamicCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    public static Task<IReadOnlyList<HybridMatch<T>>> HybridSearchWithScoresAsync<T>(
        this IQuerySession session,
        Expression<Func<T, object?>> textMember,
        Expression<Func<T, object?>> vectorMember,
        string text,
        ReadOnlyMemory<float> query,
        int limit = 10,
        HybridSearchOptions? options = null,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken token = default) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(textMember);
        var index = FullTextSearchExtensions.ResolveMember(session, textMember);
        return SearchAsync(session, [index], NameOf(textMember), vectorMember, text, query, limit, options, filter, token);
    }

    [RequiresUnreferencedCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    [RequiresDynamicCode("Hybrid search's WebStyle text leg executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    private static async Task<IReadOnlyList<HybridMatch<T>>> SearchAsync<T>(
        IQuerySession session,
        IReadOnlyList<FullTextIndex> textMembers,
        string? textMemberName,
        Expression<Func<T, object?>> vectorMember,
        string text,
        ReadOnlyMemory<float> query,
        int limit,
        HybridSearchOptions? options,
        Expression<Func<T, bool>>? filter,
        CancellationToken token) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(vectorMember);
        ArgumentNullException.ThrowIfNull(text);

        options ??= new HybridSearchOptions();

        // Every refusal — limit, K, a candidate depth below limit — now lives on the shared options
        // record (jasperfx#844). Three stores were each making them with identical messages, and one
        // copy means a store cannot quietly stop making one.
        var depth = options.ResolveCandidateDepth(limit);

        // #1163: HONOURED, where #640 refused them. One weight per member of the text leg, in the order
        // the members were declared -- the shared record checks the count, emptiness and finiteness, so a
        // weight per column means what it means on Fisher. They replace the declared weights for this
        // search only. A leg of one member takes one weight. A positive one scales every score alike and
        // leaves the order as it was, and a negative one reverses it, which is what it means on Fisher too.
        var weights = options.ResolveColumnWeights(textMembers.Count);
        IReadOnlyList<(FullTextIndex Member, double Weight)> columns = weights is null
            ? textMembers.Select(x => (x, textMembers.Count == 1 ? 1.0 : x.Weight)).ToList()
            : textMembers.Select((x, i) => (x, weights[i])).ToList();

        if (weights is not null && options.TextStyle == HybridTextStyle.WebStyle)
        {
            // Refused rather than ignored, for #640's reason: a WebStyle leg is a match, not a ranking --
            // see TextLegAsync -- so there is no score for a weight to move, and a caller who passed one
            // would get an unweighted order with no way to tell.
            throw new NotSupportedException(
                "HybridSearchOptions.ColumnWeights weighs the full-text ranking, and Polecat's WebStyle text "
                + "leg is not ranked: it takes the matching documents in source order. Use "
                + "HybridTextStyle.PlainText to weigh columns.");
        }

        var textLeg = await TextLegAsync(session, columns, textMemberName, text, options.TextStyle, depth, filter, token)
            .ConfigureAwait(false);
        var vectorLeg = await session
            .VectorSearchAsync(vectorMember, query, depth, options.Distance, filter, token)
            .ConfigureAwait(false);

        var mapping = ((QuerySession)session).Providers.GetProvider(typeof(T)).Mapping;

        return ReciprocalRankFusion.Fuse(textLeg, vectorLeg, document => mapping.GetId(document)!, limit, options.K);
    }

    /// <summary>
    ///     The text leg, ordered. <see cref="HybridTextStyle.PlainText" /> goes through
    ///     <c>FullTextSearchAsync</c> so the ordering is BM25 relevance;
    ///     <see cref="HybridTextStyle.WebStyle" /> has no useful ranking of its own — a document either
    ///     satisfies the query or it does not — so it reads through the LINQ operator and takes source
    ///     order.
    /// </summary>
    [RequiresUnreferencedCode("Executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    [RequiresDynamicCode("Executes a Polecat LINQ query, which closes handler and selector generics over the document type at runtime. Use raw SQL (session.QueryAsync<T>) under Native AOT. See polecat#733.")]
    private static async Task<IReadOnlyList<T>> TextLegAsync<T>(
        IQuerySession session, IReadOnlyList<(FullTextIndex Member, double Weight)> columns,
        string? textMemberName, string text, HybridTextStyle style, int depth,
        Expression<Func<T, bool>>? filter, CancellationToken token) where T : notnull
    {
        if (style == HybridTextStyle.WebStyle)
        {
            // x => x.<member>.WebStyleSearch(text), or x => x.WebStyleSearch(text) over the whole index
            // (#1163), built rather than written because the member is only known by name here. The
            // parser sees the same MethodCallExpression it would from a hand-written Where, so the leg
            // reads through exactly the tested path.
            var parameter = Expression.Parameter(typeof(T), "x");
            MethodCallExpression call;
            if (textMemberName is null)
            {
                var method = typeof(LinqExtensions).GetMethods()
                    .Single(x => x.Name == nameof(LinqExtensions.WebStyleSearch) && x.IsGenericMethodDefinition)
                    .MakeGenericMethod(typeof(T));
                call = Expression.Call(method, parameter, Expression.Constant(text));
            }
            else
            {
                Expression access = parameter;
                foreach (var part in textMemberName.Split('.'))
                {
                    access = Expression.PropertyOrField(access, part);
                }

                call = Expression.Call(
                    typeof(LinqExtensions),
                    nameof(LinqExtensions.WebStyleSearch),
                    null,
                    access,
                    Expression.Constant(text));
            }

            var predicate = Expression.Lambda<Func<T, bool>>(call, parameter);

            var queryable = session.Query<T>().Where(predicate);
            if (filter is not null) queryable = queryable.Where(filter);

            return await queryable.Take(depth).ToListAsync(token).ConfigureAwait(false);
        }

        // BM25 over the leg's members with the weights already resolved -- the declared ones, or the
        // caller's ColumnWeights (#1163). The defaults for k1 and b: see the remarks on
        // FullTextSearchOptions for why a hybrid search cannot carry its own.
        return await FullTextSearchExtensions.RankAsync(session, columns, text, depth, filter, token)
            .ConfigureAwait(false);
    }

    private static string NameOf<T>(Expression<Func<T, object?>> member)
    {
        var body = member.Body;
        while (body is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } u)
        {
            body = u.Operand;
        }

        var parts = new List<string>();
        while (body is MemberExpression access)
        {
            parts.Insert(0, access.Member.Name);
            body = access.Expression!;
        }

        if (parts.Count == 0)
        {
            throw new ArgumentException(
                "The member must be a plain member access on the document, like x => x.Body.",
                nameof(member));
        }

        return string.Join(".", parts);
    }

    /// <summary>
    ///     Rebuild <c>x =&gt; x.&lt;name&gt;</c> from the member name the portable overload inferred,
    ///     so the text leg can call the same strongly-typed search a caller would.
    /// </summary>
    private static Expression<Func<T, object?>> MemberExpressionFor<T>(string name)
    {
        var parameter = Expression.Parameter(typeof(T), "x");
        Expression body = parameter;
        foreach (var part in name.Split('.'))
        {
            body = Expression.PropertyOrField(body, part);
        }

        return Expression.Lambda<Func<T, object?>>(Expression.Convert(body, typeof(object)), parameter);
    }
}
