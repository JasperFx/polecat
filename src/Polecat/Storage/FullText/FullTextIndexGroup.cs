namespace Polecat.Storage.FullText;

/// <summary>
///     The members declared together in one <c>FullTextIndex(...)</c> or <c>WeightedFullTextIndex(...)</c>
///     call: what Marten calls one full-text index, and what a document-level search ranks as one BM25
///     score per document (#1163).
/// </summary>
/// <remarks>
///     <para>
///         <b>A query-time idea over the token rows that were already there.</b> Each member keeps its
///         own rows under its own key, exactly as before #1163, so a member stays searchable on its own
///         (<c>x.Body.PlainTextSearch(...)</c>) and grouping members changes no schema and no stored
///         token. What the group adds is a ranking across its members: a term's frequency is the sum of
///         its occurrences in each member times that member's <see cref="FullTextIndex.Weight" />, the
///         document's length is its token count over all of them, and a term's document frequency counts
///         a document once whichever member holds it. That is the per-column weighting SQLite's FTS5
///         <c>bm25()</c> applies, which is what Fisher ranks with, so a weighted ranking means the same
///         thing on both.
///     </para>
///     <para>
///         One tokenizer per group, because the query is tokenized once for the whole of it: a stemmed
///         member and a literal one could not both be matched by one list of query terms.
///     </para>
/// </remarks>
internal sealed class FullTextIndexGroup
{
    public FullTextIndexGroup(IReadOnlyList<FullTextIndex> members, FullTextTokenizer tokenizer)
    {
        Members = members;
        Tokenizer = tokenizer;
    }

    /// <summary>In declaration order, which is the order <c>HybridSearchOptions.ColumnWeights</c> follows.</summary>
    public IReadOnlyList<FullTextIndex> Members { get; }

    public FullTextTokenizer Tokenizer { get; }

    /// <summary>Tokenize a search exactly as every member of the group stored its text.</summary>
    public string[] TokenizeQuery(string text) => Members[0].TokenizeQuery(text);

    /// <summary>The members as a person reads them in a message.</summary>
    public string Describe() => Members.Count == 1 && Members[0].IsWholeDocument
        ? "the whole document"
        : "(" + string.Join(", ", Members.Select(x => x.MemberName)) + ")";

    /// <summary>The members, each paired with its declared weight.</summary>
    public IReadOnlyList<(FullTextIndex Member, double Weight)> DeclaredWeights()
        => Members.Select(x => (x, x.Weight)).ToList();

    /// <summary>
    ///     The members paired with the caller's weights instead of the declared ones, which
    ///     <c>HybridSearchOptions.ResolveColumnWeights</c> has already checked one per member.
    /// </summary>
    public IReadOnlyList<(FullTextIndex Member, double Weight)> WeightedBy(double[] weights)
        => Members.Select((x, i) => (x, weights[i])).ToList();
}
