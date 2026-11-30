using Polecat.Storage;
using Weasel.SqlServer;

namespace Polecat.Linq.SqlGeneration;

/// <summary>
///     Generates "tenant_id = @p0" for a query scoped to a single tenant.
/// </summary>
internal class TenantFilter : ISqlFragment
{
    private readonly string _tenantId;
    private readonly string _columnName;
    private readonly bool _unicode;

    public TenantFilter(string tenantId, bool unicode) : this(tenantId, "tenant_id", unicode)
    {
    }

    /// <param name="unicode">#935: whether tenant_id is nvarchar, under UseUnicodeKeys.</param>
    public TenantFilter(string tenantId, string columnName, bool unicode)
    {
        _tenantId = tenantId;
        _columnName = columnName;
        _unicode = unicode;
    }

    public void Apply(ICommandBuilder builder)
    {
        builder.Append(_columnName);
        builder.Append(" = ");

        // #363: typed as the column is, because an inferred nvarchar puts CONVERT_IMPLICIT on a varchar tenant_id and scans.
        builder.AppendParameter(_tenantId, KeyColumns.DbType(_unicode)).Size = KeyColumns.ParameterSize(_unicode);
    }
}
