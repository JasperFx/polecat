using Polecat.Internal;
using Weasel.Core;
using Weasel.SqlServer;
using Weasel.SqlServer.Functions;

namespace Polecat.Storage.FullText;

/// <summary>
///     #1163 — <c>pc_json_text</c>, the schema's inline function that answers every string beneath a JSON
///     path, one row each, so a full-text index can cover the whole document, a collection of strings or
///     an object member rather than only a single string.
/// </summary>
/// <remarks>
///     <para>
///         <b>Strings only, and their values only.</b> Property names, numbers, booleans and nulls are not
///         text a reader searches for; indexing the raw JSON instead would make every property name a term
///         every document matches. PostgreSQL's <c>to_tsvector(jsonb)</c>, which Marten's whole-document
///         index is built on, draws the same line. <c>OPENJSON</c> also hands back each value unescaped, so
///         a <c>é</c> in the stored text is searched as the <c>é</c> it is.
///     </para>
///     <para>
///         <b>Ordered by path</b>, with an array's indexes padded so the tenth element follows the ninth:
///         <c>sort</c> is what the token positions are numbered along, and it has to be the same on every
///         call or the trigger and the backfill would number one document two ways. Object members come in
///         the order of their names rather than of the document, because <c>OPENJSON</c> gives no ordinal
///         a recursive query can carry.
///     </para>
///     <para>
///         ⚠️ <b>The recursion's default limit is 100 levels and this function cannot lift it</b> — an
///         inline function takes no <c>OPTION</c> clause. Every statement that calls it ends with
///         <c>OPTION (MAXRECURSION 0)</c> instead (<see cref="FullTextIndex.StatementOptions" />), or a
///         document nested deeper than that would fail its own write inside the trigger.
///     </para>
///     <para>
///         A path at a single string, a missing path, and a NULL document all answer no rows rather than
///         an error, because <c>OPENJSON</c> runs in lax mode.
///     </para>
/// </remarks>
internal static class FullTextJsonText
{
    internal const string FunctionName = "pc_json_text";

    internal static DbObjectName Identifier(string schema) => new SqlServerObjectName(schema, FunctionName);

    /// <summary>
    ///     The call a tokenizing statement cross-applies. The document is cast to <c>nvarchar(max)</c>
    ///     so a native <c>json</c> column and an <c>nvarchar</c> one arrive as the same argument.
    /// </summary>
    internal static string Call(string schema, string dataColumn, string jsonPath)
        => $"{SqlEscaping.QualifiedName(schema, FunctionName)}(CAST({dataColumn} AS nvarchar(max)), N{SqlEscaping.Literal(jsonPath)})";

    internal static Function For(string schema) => new(Identifier(schema), Sql(schema));

    internal static string Sql(string schema)
    {
        // A key that is all digits is an array index, padded so it sorts as a number. An object member
        // whose NAME is all digits is padded too, which is harmless: only the order has to be stable.
        const string segment =
            "CASE WHEN j.[key] NOT LIKE N'%[^0-9]%' AND LEN(j.[key]) BETWEEN 1 AND 10 "
            + "THEN RIGHT(N'0000000000' + j.[key], 10) ELSE j.[key] END";

        return $"""
                CREATE FUNCTION {SqlEscaping.QualifiedName(schema, FunctionName)}(@json nvarchar(max), @path nvarchar(4000))
                RETURNS TABLE
                AS
                RETURN
                WITH nodes AS (
                    SELECT CAST({segment} AS nvarchar(4000)) AS sort, j.value, j.type
                    FROM OPENJSON(@json, @path) j
                    UNION ALL
                    SELECT CAST(n.sort + NCHAR(1) + {segment} AS nvarchar(4000)), j.value, j.type
                    FROM nodes n CROSS APPLY OPENJSON(n.value) j
                    WHERE n.type IN (4, 5)
                )
                SELECT sort, value FROM nodes WHERE type = 1
                """;
    }
}
