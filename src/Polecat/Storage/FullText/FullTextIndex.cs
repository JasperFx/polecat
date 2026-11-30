using System.Reflection;
using Polecat.Internal;
using Weasel.SqlServer;

namespace Polecat.Storage.FullText;

/// <summary>
///     Declares a member of a document as full-text searchable, stored as an inverted index Polecat
///     owns and maintains: one row per token, in a side table kept in step by a trigger on the
///     document table.
/// </summary>
/// <remarks>
///     <para>
///         <b>Polecat's own index, not SQL Server's full-text engine, and the reason is the
///         environment rather than taste (gh-611).</b> SQL Server's engine is absent from the image
///         this project runs (<c>SERVERPROPERTY('IsFullTextInstalled')</c> is 0 on
///         <c>mssql/server:2025-latest</c>; creating an index there fails with Msg 7609), refuses to
///         run in <c>master</c> where the suite lives (Msg 9966), cannot index a computed column —
///         and the document body here is JSON — and populates asynchronously, so a document written
///         and immediately queried may not be found. That last one is a semantic divergence from
///         Marten, whose <c>tsvector</c> index is synchronous. An owned index is none of those
///         things: it runs on the stock image and on Azure SQL Edge, and a write is searchable the
///         moment it commits.
///     </para>
///     <para>
///         <b>What that costs, stated plainly because the docs have to say it too:</b> we own
///         tokenization. Terms are lowercased and split on punctuation and whitespace. Stemming is
///         opt-in per index (<see cref="FullTextTokenizer.Porter" />, #642); there is no thesaurus and
///         no language-aware word breaking. Marten's <c>regConfig</c> overloads have no counterpart
///         and are deliberately not offered rather than accepted and ignored.
///     </para>
///     <para>
///         <b>The schema this amounts to is three objects, and two of them are modeled (#685).</b>
///         <see cref="FullTextTokenTable" /> is a Weasel table that owns its own index, and
///         <see cref="FullTextTrigger" /> is a Weasel trigger; <c>FullTextSchemaObjects.For</c> is the
///         single answer to "which objects, in what order". The backfill below is the third and stays
///         raw SQL on purpose — it writes rows rather than declaring structure. See
///         <see cref="FullTextBackfill" />.
///     </para>
///     <para>
///         <b>Maintained by a trigger, so the write path is untouched.</b> The same trade
///         <see cref="VectorIndex" /> makes with its computed column: the tokens are derived from
///         <c>data</c> and cannot drift from the document, and no session code changes to keep them
///         current.
///     </para>
///     <para>
///         <b>Declaring an index backfills, and that is not optional.</b> A trigger only fires on
///         writes made after it exists, so declaring an index on a store that already holds documents
///         would otherwise produce an index matching nothing — no error, no rows, just a search that
///         quietly answers empty. Fisher met exactly this and answered it with FTS5's
///         <c>rebuild</c>; see the remarks on its <c>Fts5Table</c>. Note the contrast with
///         <see cref="VectorIndex" />, which got this for free: a computed column over the JSON makes
///         every existing row searchable the moment the column exists.
///     </para>
/// </remarks>
public class FullTextIndex
{
    /// <summary>
    ///     The width of the <c>term</c> column. A longer token is clipped to this on both sides, so it
    ///     can neither fail the write nor stop being findable.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #835: nothing used to bound a token, so one that overflowed the column — a base64 blob,
    ///         a long identifier — failed the whole save, inside the trigger, as a truncation error
    ///         naming a table the caller never wrote to.
    ///     </para>
    ///     <para>
    ///         <b>Clipped rather than dropped, and the two differ.</b> Dropping would let the save
    ///         succeed and leave a value the document does contain unfindable with no error, which is
    ///         the failure the rest of #835 is about. PostgreSQL drops, with a notice nobody reads.
    ///         Clipping both sides keeps "search for what is in the document" true. The cost is that
    ///         two tokens sharing their first 255 characters match each other, which is the right way
    ///         round for a search.
    ///     </para>
    /// </remarks>
    internal const int MaxTermLength = 255;

    /// <summary>
    ///     The characters a token is split on, beyond whitespace. Everything here is mapped to a
    ///     space before splitting, so <c>"quick,brown"</c> is two terms rather than one.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Kept as one string because <c>TRANSLATE</c> takes a from/to pair of EQUAL length — a
    ///         mismatch is Msg 9828 at write time, and <c>LEN</c> cannot be used to measure it because
    ///         <c>LEN</c> ignores trailing spaces. <see cref="TokenizeClause" /> renders the replacement
    ///         from C# for that reason.
    ///     </para>
    ///     <para>
    ///         #839: whitespace is not in this string because it is <see cref="SqlText.Whitespace" />,
    ///         which the LINQ predicates share. It used to be nowhere: both tokenizers split on U+0020
    ///         alone, so <c>"quick\nbrown"</c> was one term and neither word could be found.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b><c>%</c>, <c>_</c>, <c>[</c> and <c>]</c> are load-bearing here, beyond being
    ///         punctuation.</b> <c>PrefixSearch</c> renders a <c>LIKE</c>, and it escapes nothing
    ///         because this list guarantees no term — searched or stored — can carry a LIKE
    ///         metacharacter. Drop one of them from this string and a one-character search becomes
    ///         <c>term LIKE '%%'</c>, which returns the entire table rather than erroring.
    ///         <c>tokenize_strips_the_like_metacharacters</c> and
    ///         <c>prefix_search_cannot_smuggle_a_like_wildcard</c> both fail if you do; add escaping
    ///         in <c>FullTextFilter.AppendClause</c> before widening this.
    ///     </para>
    /// </remarks>
    internal const string Punctuation = "!\"#$%&()*+,-./:;<=>?@[\\]^_{|}~'";

    /// <summary>
    ///     Tokenize a search string the same way the trigger tokenizes a document: lowercase, split on
    ///     whitespace and on <see cref="Punctuation" />, empties dropped, each clipped to
    ///     <see cref="MaxTermLength" />.
    /// </summary>
    /// <remarks>
    ///     <b>This and the T-SQL in <c>TokenizeClause</c> have to agree, and nothing but a test makes
    ///     them.</b> They are two implementations of one rule — a query tokenized differently from the
    ///     document it should match produces no error, just an empty result, which is the quiet
    ///     failure this whole design is most exposed to. <c>the_query_tokenizer_matches_the_stored_one</c>
    ///     pins them together.
    /// </remarks>
    internal static string[] Tokenize(string text)
    {
        if (string.IsNullOrWhiteSpace(text)) return [];

        var buffer = text.ToCharArray();
        for (var i = 0; i < buffer.Length; i++)
        {
            if (char.IsWhiteSpace(buffer[i]) || Punctuation.Contains(buffer[i])) buffer[i] = ' ';
        }

        return new string(buffer)
            .ToLowerInvariant()
            .Split(' ', StringSplitOptions.RemoveEmptyEntries)
            .Select(x => x.Length > MaxTermLength ? x[..MaxTermLength] : x)
            .ToArray();
    }

    /// <summary>The JSON path of a whole-document index (#1163): every string in the document.</summary>
    internal const string WholeDocumentPath = "$";

    internal FullTextIndex(string jsonPath, MemberInfo[]? memberChain,
        FullTextTokenizer tokenizer = FullTextTokenizer.Literal, double weight = 1.0, bool readsLeafText = false)
    {
        if (!double.IsFinite(weight))
        {
            throw new ArgumentOutOfRangeException(nameof(weight), weight,
                "A full-text weight multiplies a member's term frequencies, so it has to be a finite number.");
        }

        JsonPath = jsonPath;
        MemberChain = memberChain;
        Tokenizer = tokenizer;
        Weight = weight;
        ReadsLeafText = readsLeafText || jsonPath == WholeDocumentPath;
        Group = new FullTextIndexGroup([this], tokenizer);
    }

    /// <summary>
    ///     How much a match in this member counts toward a ranking over its whole index, relative to the
    ///     index's other members (#1163). <c>1</c> unless declared through <c>WeightedFullTextIndex</c>.
    /// </summary>
    /// <remarks>
    ///     A query-time multiplier on the member's term frequencies, and nothing else: it changes no
    ///     schema and no stored token, so re-weighting an index needs no migration. A ranking that names
    ///     only this member is unaffected by it, because a single weight scales every score alike.
    /// </remarks>
    public double Weight { get; }

    /// <summary>
    ///     The members declared together in one <c>FullTextIndex(...)</c> call, which a document-level
    ///     search ranks as one (#1163). Every member belongs to exactly one.
    /// </summary>
    internal FullTextIndexGroup Group { get; set; }

    /// <summary>Whether this indexes the whole document rather than one member (#1163).</summary>
    public bool IsWholeDocument => JsonPath == WholeDocumentPath && MemberChain is null;

    /// <summary>
    ///     Whether the text is every string BENEATH the path — the whole document, or a member holding a
    ///     collection or an object — rather than the single string AT it (#1163).
    /// </summary>
    /// <remarks>
    ///     ⚠️ <b>The single-string form is unchanged on purpose.</b> The trigger's text is compared against
    ///     <c>sys.sql_modules</c>, so a string member rendered any differently would report every existing
    ///     full-text trigger as changed. Only the forms that could not be declared before #1163 read
    ///     through <see cref="FullTextJsonText" />.
    /// </remarks>
    internal bool ReadsLeafText { get; }

    /// <summary>How this index breaks text into terms (#642). <see cref="FullTextTokenizer.Literal" /> by default.</summary>
    public FullTextTokenizer Tokenizer { get; }

    /// <summary>
    ///     What the token rows for this index are keyed by in the <c>member</c> column, and therefore
    ///     what every search filters on (#642).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>The tokenizer is part of the key, and that is what makes changing it safe.</b>
    ///         Stemmed and literal terms for the same member are different data, and the backfill decides
    ///         what to (re)tokenize by asking which keys have no rows. Keyed by member alone, switching an
    ///         existing index to <see cref="FullTextTokenizer.Porter" /> would find the member already
    ///         "indexed" with literal terms, backfill nothing, and the stemmed searches would quietly miss
    ///         every document written before the switch. With the tokenizer in the key, a switch is a new
    ///         key with no rows, so the backfill re-tokenizes everything, and
    ///         <see cref="FullTextBackfill" /> clears the old key's rows.
    ///     </para>
    ///     <para>
    ///         A <see cref="FullTextTokenizer.Literal" /> index keeps the bare member name, exactly as before
    ///         #642, so an existing store needs no migration of its token rows.
    ///     </para>
    /// </remarks>
    internal string TokenKey => Tokenizer == FullTextTokenizer.Porter ? MemberName + "#porter" : MemberName;

    /// <summary>
    ///     Tokenize search text exactly as this index tokenized the stored text: <see cref="Tokenize" />,
    ///     then each term stemmed by <see cref="PorterStemmer" /> for a Porter index.
    /// </summary>
    internal string[] TokenizeQuery(string text)
    {
        var terms = Tokenize(text);
        return Tokenizer == FullTextTokenizer.Porter
            ? terms.Select(PorterStemmer.Stem).ToArray()
            : terms;
    }

    /// <summary>
    ///     The stored term for a token row: <c>s.value</c> from <see cref="TokenizeClause" />, wrapped in
    ///     the schema's <c>pc_porter_stem</c> for a Porter index, clipped to <see cref="MaxTermLength" />.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         An explicit <c>CONVERT</c> because it truncates silently where the implicit conversion of
    ///         an <c>INSERT</c> raises Msg 2628. It clips by UTF-16 code units, as <see cref="Tokenize" />
    ///         does, so the two sides keep agreeing about a term of more than 255 characters.
    ///     </para>
    ///     <para>
    ///         Whether the clip comes before or after the stem makes no difference, which is why
    ///         <see cref="Tokenize" /> can clip first: <c>pc_porter_stem</c> and
    ///         <see cref="PorterStemmer" /> both leave anything over 64 characters alone.
    ///     </para>
    /// </remarks>
    internal string TermExpression(DocumentMapping mapping)
    {
        var term = Tokenizer == FullTextTokenizer.Porter
            ? PorterStemFunction.Call(mapping.DatabaseSchemaName, "s.value")
            : "s.value";

        return $"CONVERT(nvarchar({MaxTermLength}), {term})";
    }

    /// <summary>
    ///     The JSON path the text is read from, re-rendered under the store's serializer naming
    ///     policy by <see cref="ApplyNamingPolicy" />.
    /// </summary>
    public string JsonPath { get; private set; }

    /// <summary>
    ///     The member chain the path came from, kept so the path can be re-rendered once the store's
    ///     policy is in reach. Null for a hand-written path, which is left verbatim.
    /// </summary>
    internal MemberInfo[]? MemberChain { get; }

    /// <summary>The member as the caller wrote it, for error messages and for addressing the index.</summary>
    internal string MemberName => MemberChain is { Length: > 0 }
        ? string.Join(".", MemberChain.Select(x => x.Name))
        : JsonPath;

    /// <summary>The member as a person reads it in a message: <c>Body</c>, or <c>the whole document</c>.</summary>
    internal string Describe() => IsWholeDocument ? "the whole document" : MemberName;

    /// <summary>
    ///     Re-render the path under the store's serializer naming policy — the same #510 pass
    ///     <see cref="VectorIndex.ApplyNamingPolicy" /> makes, and for the same reason. An index built
    ///     from the CLR member name while the serializer wrote camelCase reads SQL NULL for every
    ///     row, which fails as an empty result rather than as an error.
    /// </summary>
    internal void ApplyNamingPolicy(StoreOptions options)
    {
        if (MemberChain is { Length: > 0 })
        {
            JsonPath = SerializedNames.PathFor(MemberChain, options);
        }
    }

    /// <summary>The side table holding the tokens: <c>pc_doc_thing</c> becomes <c>pc_ft_thing</c>.</summary>
    internal static string TableNameFor(DocumentMapping mapping) =>
        mapping.TableName.StartsWith("pc_doc_", StringComparison.OrdinalIgnoreCase)
            ? "pc_ft_" + mapping.TableName["pc_doc_".Length..]
            : "pc_ft_" + mapping.TableName;

    /// <summary>
    ///     A term's position among the document's terms, which is what a phrase search compares.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Numbered after the empties are dropped rather than read from <c>s.ordinal</c>, which counts
    ///         them. Every separator is mapped to a space, so two in a row leave an empty entry between
    ///         the words and a gap in the ordinals, and <c>quick</c> and <c>brown</c> stopped being
    ///         adjacent in <c>"quick, brown"</c>. #839 made that matter more: a CRLF is two separators, so
    ///         a phrase would have crossed <c>\n</c> and not <c>\r\n</c>.
    ///     </para>
    ///     <para>
    ///         Partitioned by document because both of its callers read many at once. The sort adds 7% of
    ///         CPU to a pass over a million tokens (6368ms against 6809ms).
    ///     </para>
    /// </remarks>
    internal string PositionExpression(DocumentMapping mapping)
    {
        var document = mapping.TenancyStyle == TenancyStyle.Conjoined ? "i.tenant_id, i.id" : "i.id";

        // #1163: across the strings in path order, then within each. A phrase can therefore run from
        // the end of one string into the start of the next, the way it can across Marten's concatenated
        // members.
        var order = ReadsLeafText ? "t.sort, s.ordinal" : "s.ordinal";
        return $"ROW_NUMBER() OVER (PARTITION BY {document} ORDER BY {order})";
    }

    /// <summary>
    ///     What a statement tokenizing this index has to end with: nothing, or <c>OPTION (MAXRECURSION
    ///     0)</c> for one reading <see cref="FullTextJsonText" />, whose recursion would otherwise stop at
    ///     100 levels of nesting and fail the write.
    /// </summary>
    /// <remarks>
    ///     An inline function cannot carry the hint itself, so the statement that calls it does.
    /// </remarks>
    internal static string StatementOptions(IEnumerable<FullTextIndex> indexes)
        => indexes.Any(x => x.ReadsLeafText) ? " OPTION (MAXRECURSION 0)" : string.Empty;

    /// <summary>
    ///     The conjoined-tenancy column, or the default tenant literal for a single-tenant table.
    ///     The token rows carry it so a search can key on (doc_id, tenant_id) — document ids are only
    ///     unique per tenant under conjoined tenancy, so joining on doc_id alone would cross tenants.
    /// </summary>
    internal static string TenantColumn(DocumentMapping mapping) =>
        mapping.TenancyStyle == TenancyStyle.Conjoined ? "i.tenant_id" : "'*DEFAULT*'";

    /// <summary>
    ///     The extra join term the maintenance trigger's DELETE needs so it removes only the written
    ///     tenant's tokens (#625).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>Without it, an ordinary write in one tenant silently unindexes another tenant's
    ///         document.</b> A document id is only unique PER TENANT under conjoined tenancy, so
    ///         <c>ft.doc_id = d.id</c> alone matches every tenant holding that id: the trigger deletes
    ///         all of their token rows and then re-inserts from <c>inserted</c>, which carries only the
    ///         rows actually written. The other tenant's document disappears from every full-text path
    ///         with no error, and stays gone until it is next written.
    ///     </para>
    ///     <para>
    ///         Empty for a single-tenant store, and that is required rather than an optimisation:
    ///         #234 left the <c>tenant_id</c> column off non-conjoined document tables entirely, so
    ///         <c>d.tenant_id</c> would not resolve. Those tables store the <c>'*DEFAULT*'</c> literal
    ///         in the token table, where an id is unique on its own, so there is nothing to
    ///         disambiguate.
    ///     </para>
    /// </remarks>
    internal static string DeletedTenantPredicate(DocumentMapping mapping) =>
        mapping.TenancyStyle == TenancyStyle.Conjoined ? " AND ft.tenant_id = d.tenant_id" : "";

    /// <summary>
    ///     <c>CROSS APPLY STRING_SPLIT(...)</c> over the member's text, lowercased and with whitespace
    ///     and punctuation mapped to spaces. <c>STRING_SPLIT</c>'s third argument is what supplies
    ///     <c>ordinal</c>, and the position is what makes a phrase search possible at all — storing
    ///     it now rather than later keeps that from becoming a schema migration.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #835: the member is read through <see cref="SqlText.UnlimitedJsonString" />. This used to
    ///         be <c>CAST(JSON_VALUE(...) AS nvarchar(max))</c>, which looks unlimited and is not: the
    ///         cast applies after <c>JSON_VALUE</c> has already answered NULL, so a member over 4000
    ///         characters produced zero tokens and no error. Full-text search is aimed at long text.
    ///     </para>
    ///     <para>
    ///         #839: <c>TRANSLATE</c> runs under a binary collation so that it maps exactly the characters
    ///         <see cref="Tokenize" /> maps; see <see cref="SqlText.BinaryCollated" />. <c>LOWER</c> then
    ///         runs back under the database's collation, as it always has.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b>This text is stored in the trigger and compared against <c>sys.sql_modules</c>, so a
    ///         change here is a schema change.</b> Every existing trigger reports <c>Update</c> and is
    ///         replaced on the next migration, which is safe, but it does nothing for tokens already
    ///         stored. See <see cref="FullTextBackfill" />.
    ///     </para>
    /// </remarks>
    internal string TokenizeClause(string alias, bool nativeJson, string schema)
    {
        // The replacement is rendered from C# rather than computed in SQL. TRANSLATE demands its
        // second and third arguments be the same LENGTH, and deriving that in T-SQL is a trap from
        // both ends: LEN ignores trailing spaces, and DATALENGTH counts bytes — so the /2 that is
        // right for an N-prefixed literal is wrong for the plain one SqlEscaping.Literal emits, and
        // the failure is Msg 9828 at write time, inside the trigger, where it is least expected.
        var separators = $"{SqlEscaping.Literal(Punctuation)}+{SqlText.WhitespaceExpression}";
        var spaces = $"REPLICATE(N' ', {Punctuation.Length + SqlText.Whitespace.Length})";
        // #1163: a whole document, a collection or an object is the strings beneath the path, one row
        // each, read through the schema's pc_json_text; a string member is the one string at it, read
        // exactly as it always was.
        var source = string.Empty;
        string value;
        if (ReadsLeafText)
        {
            source = $"CROSS APPLY {FullTextJsonText.Call(schema, $"{alias}.data", JsonPath)} t\n";
            value = "t.value";
        }
        else
        {
            value = SqlText.UnlimitedJsonString($"{alias}.data", JsonPath, nativeJson);
        }

        var text = SqlText.BinaryCollated(value);

        return source + $"""
                CROSS APPLY STRING_SPLIT(
                    LOWER({SqlText.DatabaseCollated($"TRANSLATE({text}, {separators}, {spaces})")}), N' ', 1) s
                WHERE LEN(s.value) > 0
                """;
    }
}
