using System.Data;
using Weasel.SqlServer;

namespace Polecat.Linq.SqlGeneration;

/// <summary>
///     Generates "tenant_id = @p0" for a query scoped to a single tenant.
/// </summary>
internal class TenantFilter : ISqlFragment
{
    private readonly string _tenantId;
    private readonly string _columnName;

    public TenantFilter(string tenantId) : this(tenantId, "tenant_id")
    {
    }

    public TenantFilter(string tenantId, string columnName)
    {
        _tenantId = tenantId;
        _columnName = columnName;
    }

    public void Apply(ICommandBuilder builder)
    {
        builder.Append(_columnName);
        builder.Append(" = ");

        // #363: varchar like the column, because an inferred nvarchar puts CONVERT_IMPLICIT on tenant_id and
        // scans. The fixed size keeps one plan per statement rather than one per tenant id length.
        builder.AppendParameter(_tenantId, SqlDbType.VarChar).Size = 8000;
    }
}
