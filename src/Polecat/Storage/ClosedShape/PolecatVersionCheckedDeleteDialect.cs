using Weasel.Storage;

namespace Polecat.Storage.ClosedShape;

/// <summary>
///     #1273: renders Weasel's version-checked delete (weasel#962) for a Polecat document table. On a table
///     without triggers that is exactly <see cref="SqlServerVersionCheckedDeleteDialect" />'s statement, with a
///     bare <c>OUTPUT</c> of the id. A full-text-indexed type has a trigger on its table (#685), and SQL Server
///     refuses a bare <c>OUTPUT</c> on a table with an enabled trigger, so there the id goes through a table
///     variable and is selected back (gh-611, the same shape as the optimistic upsert's). Either way the
///     statement returns one row per deleted id, which is all <see cref="VersionCheckedDeletion" /> reads.
/// </summary>
/// <remarks>
///     The table variable lives in the operation's own batch command, so two of these in one save don't
///     collide on its name. The rendering adds no parameter placeholders, so Weasel's positional slots (id,
///     expected value, tenant) are unchanged.
/// </remarks>
internal sealed class PolecatVersionCheckedDeleteDialect : IVersionCheckedDeleteDialect
{
    private readonly string _idSqlType;

    private PolecatVersionCheckedDeleteDialect(string idSqlType)
    {
        _idSqlType = idSqlType;
    }

    public static IVersionCheckedDeleteDialect For(DocumentMapping mapping)
        => mapping.FullTextIndexes.Count == 0
            ? SqlServerVersionCheckedDeleteDialect.Instance
            : new PolecatVersionCheckedDeleteDialect(mapping.IdSqlType);

    public string BuildSql(VersionCheckedDeleteTable table, VersionCheckedDeleteStyle style, ExpectedVersionKind kind)
        => $"DECLARE @pc_output TABLE (value {_idSqlType}); "
           + IntoTableVariable.Instance.BuildSql(table, style, kind)
           + "; SELECT value FROM @pc_output";

    private sealed class IntoTableVariable : VersionCheckedDeleteDialectBase
    {
        public static readonly IntoTableVariable Instance = new();

        protected override string TrueLiteral => "1";
        protected override string FalseLiteral => "0";
        protected override string CurrentTimestampSql => "SYSDATETIMEOFFSET()";

        protected override void writeOutputClause(System.Text.StringBuilder sql, VersionCheckedDeleteTable table,
            VersionCheckedDeleteStyle style)
            => sql.Append(style == VersionCheckedDeleteStyle.Hard ? " output deleted." : " output inserted.")
                .Append(table.IdColumn)
                .Append(" into @pc_output");
    }
}
