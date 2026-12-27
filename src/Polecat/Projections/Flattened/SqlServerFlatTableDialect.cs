using Polecat.Internal;
using Weasel.Core;
using Weasel.Storage.Flattened;

namespace Polecat.Projections.Flattened;

/// <summary>
///     Polecat's flat-table SQL: a <c>MERGE</c> whose update branch reaches the pre-update row through
///     the <c>target</c> alias, rendered from Weasel.Storage's shared column maps (#1279).
/// </summary>
/// <remarks>
///     Weasel composes the clauses and Polecat strings them together, so the statement is the one
///     Polecat wrote by hand before it moved onto the shared builder, token for token. Weasel.SqlServer
///     ships no <see cref="IDdlSyntaxStrategy" />, so the quoting goes through <see cref="SqlEscaping" />
///     like every other identifier Polecat renders.
/// </remarks>
internal sealed class SqlServerFlatTableDialect : InlineFlatTableSqlDialect
{
    public static readonly SqlServerFlatTableDialect Instance = new();

    private SqlServerFlatTableDialect()
    {
    }

    public override string QuoteIdentifier(string name) => SqlEscaping.QuoteIdentifier(name);

    // #390: a configured SetValue string lands in a literal, so an embedded quote has to be doubled.
    public override string StringLiteral(string value) => SqlEscaping.Literal(value);

    public override string ExistingRowReference(DbObjectName table, string columnName)
        => $"target.{QuoteIdentifier(columnName)}";

    protected override FlatTableUpsert WriteUpsert(FlatTableUpsertRequest request, FlatTableUpsertClauses clauses)
    {
        // HOLDLOCK: the daemon applies slices concurrently, so two slices touching the same flat
        // table row race the probe and both insert on the PK without it. See #500.
        var sql = $"""
            MERGE {TableReference(request.Identifier)} WITH (UPDLOCK, HOLDLOCK) AS target
            USING (SELECT {clauses.PrimaryKeyParameter} AS {clauses.QuotedPrimaryKey}) AS source ON target.{clauses.QuotedPrimaryKey} = source.{clauses.QuotedPrimaryKey}
            WHEN MATCHED THEN UPDATE SET {clauses.UpdateAssignmentList}
            WHEN NOT MATCHED THEN INSERT ({clauses.InsertColumnList}) VALUES ({clauses.InsertValueList});
            """;

        return FlatTableUpsert.Statement(sql);
    }

    public override string BuildDelete(DbObjectName table, string primaryKeyColumn)
        => $"DELETE FROM {TableReference(table)} WHERE {QuoteIdentifier(primaryKeyColumn)} = {ParameterName(0)};";
}
