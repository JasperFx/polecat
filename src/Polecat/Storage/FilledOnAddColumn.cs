using Weasel.SqlServer.Tables;

namespace Polecat.Storage;

/// <summary>
///     #1167: a nullable column with a default whose <c>ADD</c> to an existing table gives the rows already there the
///     default, as PostgreSQL's and SQLite's <c>ADD COLUMN ... DEFAULT</c> do.
/// </summary>
/// <remarks>
///     <para>
///         SQL Server fills existing rows on <c>ADD</c> only for a <c>NOT NULL</c> column. A nullable one is left
///         NULL in every row already there unless the statement says <c>WITH VALUES</c>, which Weasel does not
///         render. So a column declared exactly as Marten's and Fisher's (nullable, with a default) would read the
///         default on their stores and NULL on an upgraded Polecat database.
///     </para>
///     <para>
///         Only the <c>ADD</c> differs. The declaration, the delta comparison and a new table's DDL are the base
///         column's, so this is still a Weasel schema object, compared and migrated like any other.
///     </para>
/// </remarks>
internal class FilledOnAddColumn : TableColumn
{
    public FilledOnAddColumn(string name, string type) : base(name, type)
    {
    }

    public override string AddColumnSql(Table parent)
    {
        var sql = base.AddColumnSql(parent).TrimEnd();
        if (!sql.EndsWith(';'))
        {
            throw new InvalidOperationException(
                $"Weasel rendered the ADD of column '{Name}' in a shape Polecat does not recognise, so it cannot add "
                + "WITH VALUES to it: " + sql);
        }

        return sql[..^1] + " WITH VALUES;";
    }
}
