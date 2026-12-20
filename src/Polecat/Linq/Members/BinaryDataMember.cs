using JasperFx;
using Polecat.Storage;

namespace Polecat.Linq.Members;

/// <summary>
///     Port of marten#6351: <see cref="IBinaryDocument.BinaryData" /> of a binary document, which is not in the JSON,
///     so LINQ reads the <c>binary_data</c> column instead. Only a null check is translated:
///     <c>Where(x =&gt; x.BinaryData == null)</c> runs <c>binary_data IS NULL</c>.
/// </summary>
internal sealed class BinaryDataMember : IQueryableMember
{
    public Type MemberType => typeof(byte[]);

    public string TypedLocator => DocumentMapping.BinaryDataColumn;

    public string RawLocator => DocumentMapping.BinaryDataColumn;

    public bool IsBoolean => false;

    public string? LocatorSqlType => "varbinary(max)";

    public object? ConvertValue(object? value)
    {
        if (value == null) return null;

        throw new BadLinqExpressionException(
            $"Polecat can only test {nameof(IBinaryDocument)}.{nameof(IBinaryDocument.BinaryData)} against null in a "
            + "query. Load the documents and compare their bytes in memory.");
    }
}
