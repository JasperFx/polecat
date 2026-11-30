using JasperFx;
using System.Data;
using System.Linq.Expressions;
using Polecat.Internal;
using Polecat.Linq.Members;
using Polecat.Linq.SqlGeneration;
using Polecat.Storage;
using Polecat.Storage.FullText;
using Weasel.SqlServer;

namespace Polecat.Linq.Parsing.Methods;

/// <summary>
///     Parses the full-text operators — <c>PlainTextSearch</c>, <c>PhraseSearch</c>,
///     <c>PrefixSearch</c> and <c>WebStyleSearch</c> — into <c>EXISTS</c> clauses against the token
///     table gh-611 maintains beside the document table.
/// </summary>
internal class FullTextSearchMethods: IMethodCallParser
{
    public bool Matches(MethodCallExpression expression)
    {
        return expression.Method.DeclaringType == typeof(LinqExtensions)
            && expression.Method.Name is "PlainTextSearch" or "PhraseSearch" or "PrefixSearch"
                or "WebStyleSearch";
    }

    public ISqlFragment Parse(IMemberResolver memberFactory, MethodCallExpression expression)
    {
        // The mapping, not just the member: the token table's name and the tenancy that keys it both
        // come from there, and IMemberResolver carries neither.
        if (memberFactory is not MemberFactory factory)
        {
            throw new BadLinqExpressionException(
                $"{expression.Method.Name}() is only supported against a document query.");
        }

        var stripped = StripConvert(expression.Arguments[0]);
        var mapping = factory.Mapping;
        var searchTerm = WhereClauseParser.ExtractValue(expression.Arguments[1]) as string ?? string.Empty;

        // #1163: applied to the document itself, the search covers the type's one full-text index --
        // every member declared with it, or the whole document.
        if (stripped is ParameterExpression)
        {
            FullTextIndexGroup group;
            try
            {
                group = FullTextSearchExtensions.ResolveGroup(mapping, mapping.DocumentType);
            }
            catch (InvalidOperationException e)
            {
                throw new BadLinqExpressionException(e.Message);
            }

            return new FullTextFilter(mapping, group.Members, QueryFor(expression.Method.Name, searchTerm, group.Members[0]));
        }

        if (stripped is not MemberExpression member)
        {
            throw new BadLinqExpressionException(
                $"{expression.Method.Name}() has to be applied to the document or to a member of it, "
                + $"got: {stripped}.");
        }

        var memberName = MemberNameOf(member);

        var index = mapping.FullTextIndexes.FirstOrDefault(x => x.MemberName == memberName)
                    ?? throw new BadLinqExpressionException(
                        mapping.FullTextIndexes.Count == 0
                            ? $"'{mapping.DocumentType.Name}' declares no full-text index, so there is "
                              + $"nothing to search. Declare one with "
                              + $"Schema.For<{mapping.DocumentType.Name}>().FullTextIndex(x => x.{memberName})."
                            : $"'{mapping.DocumentType.Name}.{memberName}' is not a declared full-text "
                              + "member. Declared: "
                              + string.Join(", ", mapping.FullTextIndexes.Select(x => x.Describe())) + ".");

        return new FullTextFilter(mapping, [index], QueryFor(expression.Method.Name, searchTerm, index));
    }

    private static FullTextQuery QueryFor(string method, string searchTerm, FullTextIndex index) => method switch
    {
        "PhraseSearch" => FullTextQuery.Phrase(searchTerm, index),
        "PrefixSearch" => FullTextQuery.Prefix(searchTerm, index),
        "WebStyleSearch" => FullTextQuery.WebStyle(searchTerm, index),
        _ => FullTextQuery.Plain(searchTerm, index)
    };

    private static string MemberNameOf(MemberExpression expression)
    {
        var parts = new List<string>();
        Expression? current = expression;
        while (current is MemberExpression me)
        {
            parts.Insert(0, me.Member.Name);
            current = me.Expression;
        }

        return string.Join(".", parts);
    }

    private static Expression StripConvert(Expression expression)
    {
        while (expression is UnaryExpression { NodeType: ExpressionType.Convert } unary)
            expression = unary.Operand;
        return expression;
    }
}

/// <summary>
///     Renders a <see cref="FullTextQuery" /> as <c>EXISTS</c> clauses against the token table: OR
///     between groups, AND within one, and <c>NOT EXISTS</c> for an exclusion.
/// </summary>
internal class FullTextFilter: ISqlFragment
{
    private readonly DocumentMapping _mapping;
    private readonly IReadOnlyList<FullTextIndex> _members;
    private readonly FullTextQuery _query;

    /// <param name="members">
    ///     The members whose token rows can satisfy a clause: one for a member-level search, every member
    ///     of the index for a document-level one (#1163).
    /// </param>
    public FullTextFilter(DocumentMapping mapping, IReadOnlyList<FullTextIndex> members, FullTextQuery query)
    {
        _mapping = mapping;
        _members = members;
        _query = query;
    }

    public void Apply(ICommandBuilder builder)
    {
        if (_query.IsEmpty)
        {
            // An empty search matches nothing rather than everything. Marten's plainto_tsquery('')
            // behaves the same way, and the alternative — a search box the user has not typed into
            // returning the entire table — is the worse surprise.
            builder.Append("1=0");
            return;
        }

        var docTable = SqlEscaping.QualifiedName(_mapping.DatabaseSchemaName, _mapping.TableName);
        var ftTable = SqlEscaping.QualifiedName(_mapping.DatabaseSchemaName, FullTextIndex.TableNameFor(_mapping));
        var conjoined = _mapping.TenancyStyle == TenancyStyle.Conjoined;

        builder.Append("(");
        for (var g = 0; g < _query.OrGroups.Count; g++)
        {
            if (g > 0) builder.Append(" OR ");
            builder.Append("(");

            var group = _query.OrGroups[g];
            for (var c = 0; c < group.Count; c++)
            {
                if (c > 0) builder.Append(" AND ");
                AppendClause(builder, group[c], docTable, ftTable, conjoined);
            }

            builder.Append(")");
        }

        builder.Append(")");
    }

    private void AppendClause(ICommandBuilder builder, FullTextClause clause, string docTable, string ftTable,
        bool conjoined)
    {
        builder.Append(clause.Negated ? "NOT EXISTS (SELECT 1 FROM " : "EXISTS (SELECT 1 FROM ");
        builder.Append(ftTable);
        builder.Append(" f0");

        // A phrase is the terms in order and adjacent, which is what the stored position is for: join
        // the token table to itself once per following term, each pinned to pos + 1 of the one before.
        //
        // ⚠️ Every self-join carries the tenant too (#625). Pinning only f0 to the session's tenant --
        // which the WHERE below does -- leaves f1..fn free to match ANY tenant's rows, because a
        // document id is only unique per tenant under conjoined tenancy. Two tenants holding doc 1
        // with bodies "quick fox" and "lazy brown" then match the phrase "quick brown" for either of
        // them: f0 is one tenant's "quick" at pos 1 and f1 is the other's "brown" at pos 2. The
        // caller gets back a document that does not contain the phrase it asked for, with no error.
        if (clause.Phrase)
        {
            for (var i = 1; i < clause.Terms.Length; i++)
            {
                builder.Append(" INNER JOIN ");
                builder.Append(ftTable);
                builder.Append($" f{i} ON f{i}.doc_id = f0.doc_id AND f{i}.member = f0.member AND f{i}.pos = f0.pos + {i}");

                if (conjoined)
                {
                    builder.Append($" AND f{i}.tenant_id = f0.tenant_id");
                }
            }
        }

        builder.Append(" WHERE f0.doc_id = ");
        builder.Append(docTable);
        builder.Append(".id");

        if (conjoined)
        {
            builder.Append(" AND f0.tenant_id = ");
            builder.Append(docTable);
            builder.Append(".tenant_id");
        }

        // #363: varchar, like the column, which is only a residual here but costs a conversion per row
        // otherwise. The term below is nvarchar, like its column: see FullTextTokenTable for why the
        // term must never be bound as varchar.
        if (_members.Count == 1)
        {
            builder.Append(" AND f0.member = ");
            builder.AppendParameter(_members[0].TokenKey, SqlDbType.VarChar);
        }
        else
        {
            // #1163: any member of the index. A phrase's self-joins pin each later term to f0's member,
            // so a phrase is still adjacent words within one member.
            builder.Append(" AND f0.member IN (");
            for (var m = 0; m < _members.Count; m++)
            {
                if (m > 0) builder.Append(", ");
                builder.AppendParameter(_members[m].TokenKey, SqlDbType.VarChar);
            }

            builder.Append(")");
        }

        if (clause.Phrase)
        {
            for (var i = 0; i < clause.Terms.Length; i++)
            {
                builder.Append($" AND f{i}.term = ");
                builder.AppendParameter(clause.Terms[i]);
            }
        }
        else if (clause.Prefix)
        {
            // ⚠️ The '%' is appended to the PARAMETER VALUE rather than concatenated in SQL, and that
            // is a plan decision rather than a style one. `term LIKE @p` lets SQL Server compute a
            // seek range from the variable at run time against ix_pc_ft_*_term, whose leading column
            // is `term`; `term LIKE @p + '%'` is a LIKE against an expression, which it will not turn
            // into a seek — so a search-as-you-type box would scan the whole token table on every
            // keystroke.
            //
            // ⚠️ Nothing escapes LIKE's metacharacters here, and the reason is that they cannot reach
            // this line: '%', '_', '[' and ']' are all in FullTextIndex.Punctuation, so Tokenize maps
            // every one of them to a space before splitting and no term — searched or stored — can
            // contain one. `prefix_search_cannot_smuggle_a_like_wildcard` pins that, and
            // `tokenize_strips_the_like_metacharacters` pins the property it rests on. Widen the
            // tokenizer to keep any of those characters and this becomes a wildcard injection, so the
            // two facts have to move together.
            builder.Append(" AND f0.term LIKE ");
            builder.AppendParameter(clause.Terms[0] + "%");
        }
        else
        {
            // A non-phrase clause carries exactly one term; several bare words are several clauses,
            // so that each is independently required (or independently excluded).
            builder.Append(" AND f0.term = ");
            builder.AppendParameter(clause.Terms[0]);
        }

        builder.Append(")");
    }
}
