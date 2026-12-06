using JasperFx.Core.Reflection;
using Polecat.Storage;

namespace Polecat.Linq.Members;

/// <summary>
///     Represents the document's Id property, mapped directly to the "id" column.
/// </summary>
internal class IdMember : IQueryableMember
{
    private readonly ValueTypeInfo? _valueTypeInfo;

    public IdMember(Type idType, ValueTypeInfo? valueTypeInfo = null, string? locatorSqlType = null)
    {
        MemberType = idType;
        _valueTypeInfo = valueTypeInfo;
        LocatorSqlType = locatorSqlType;
    }

    public Type MemberType { get; }
    public string TypedLocator => "id";
    public string RawLocator => "id";
    public bool IsBoolean => false;

    /// <summary>
    ///     The id COLUMN's own type, not the member's. A strong-typed id's wrapper has no SQL type;
    ///     the column holds its inner scalar (#296/#302).
    /// </summary>
    public string? LocatorSqlType { get; }

    /// <summary>
    ///     #916: a string id is text like any other, and <c>=</c> pads it like any other, so
    ///     <c>x.Id == "abc "</c> found <c>abc</c>.
    /// </summary>
    public int? TextCapacity => LocatorSqlType != null && LocatorSqlType.Contains("char", StringComparison.OrdinalIgnoreCase)
        ? SqlTypeMap.TextCapacity(LocatorSqlType)
        : null;

    public object? ConvertValue(object? value)
    {
        if (value == null) return null;
        // #1192: a strong-typed id's inner value, as in x.Id.CompareTo((object)guid), is bound as it is
        if (_valueTypeInfo != null && _valueTypeInfo.OuterType.IsInstanceOfType(value))
        {
            return _valueTypeInfo.ValueProperty.GetValue(value);
        }

        return value;
    }
}
