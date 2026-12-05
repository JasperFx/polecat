using System.Data;
using Polecat.Storage;

namespace Polecat.Linq.SqlGeneration;

/// <summary>
///     <c>tenant_id = @p0</c> for a query scoped to a single tenant, with the tenant id BOUND rather than
///     interpolated, and bound as the type of the column it is compared against. The one implementation
///     behind document LINQ, the closed-shape storages' <c>FilterDocuments</c>, event and stream-state LINQ,
///     and patching.
/// </summary>
/// <remarks>
///     <para>
///     Both <see cref="ISqlFragment" />s, because the closed-shape storages hand their filters to Weasel's
///     dialect-neutral <see cref="Weasel.Core.SqlGeneration.ISqlFragment" /> while Polecat's own SQL
///     generation uses the SQL Server one. There used to be a second <c>TenantFilter</c> on the Weasel side
///     for exactly that reason, and the two drifted: only one of them fixed the parameter size.
///     </para>
///     <para>
///     #363 / #1161: an inferred <c>nvarchar</c> parameter against a <c>varchar</c> <c>tenant_id</c> puts a
///     CONVERT_IMPLICIT on the COLUMN, and a query for one tenant reads every tenant's rows. The parameter
///     is <c>varchar</c>, or <c>nvarchar</c> under UseUnicodeKeys (#935), and of the fixed
///     <see cref="KeyColumns.ParameterSize" /> so a statement has one plan rather than one per tenant id
///     length.
///     </para>
///     <para>
///     #665: the closed-shape filter used to be a hand-escaped literal
///     (<c>$"d.tenant_id = '{tenantId.Replace("'", "''")}'"</c>). A tenant id is reachable from a public
///     API, commonly a header or a claim, so it is a parameter.
///     </para>
/// </remarks>
internal sealed class TenantFilter : ISqlFragment, Weasel.Core.SqlGeneration.ISqlFragment
{
    private readonly string _tenantId;
    private readonly string _columnName;
    private readonly bool _unicode;

    public TenantFilter(string tenantId, bool unicode) : this(tenantId, "tenant_id", unicode)
    {
    }

    /// <param name="columnName">The column, qualified with its table alias where the query has one.</param>
    /// <param name="unicode">#935: whether tenant_id is nvarchar, under UseUnicodeKeys.</param>
    public TenantFilter(string tenantId, string columnName, bool unicode)
    {
        _tenantId = tenantId;
        _columnName = columnName;
        _unicode = unicode;
    }

    public void Apply(ICommandBuilder builder) => Write(builder);

    public void Apply(Weasel.Core.ICommandBuilder builder) => Write(builder);

    private void Write(Weasel.Core.ICommandBuilder builder)
    {
        builder.Append(_columnName);
        builder.Append(" = ");

        // DbType rather than SqlDbType so the Weasel.Core builder needs no cast: SqlClient maps AnsiString to
        // varchar and String to nvarchar.
        var parameter = builder.AppendParameter(_tenantId);
        parameter.DbType = _unicode ? DbType.String : DbType.AnsiString;
        parameter.Size = KeyColumns.ParameterSize(_unicode);
    }
}
