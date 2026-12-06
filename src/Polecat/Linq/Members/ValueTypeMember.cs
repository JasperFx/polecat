using JasperFx.Core.Reflection;

namespace Polecat.Linq.Members;

/// <summary>
///     A document member whose declared type is a strong-typed-id style wrapper (Vogen,
///     StronglyTypedId, or a hand-written <c>record struct</c>) sitting somewhere other than the Id.
///     The locator is typed from the wrapper's inner scalar — both generators serialize the inner
///     value, so the JSON holds a scalar — and <see cref="ConvertValue" /> unwraps the CLR value so
///     SqlClient binds the inner scalar rather than a type it has no mapping for.
/// </summary>
internal class ValueTypeMember : IQueryableMember
{
    private readonly ValueTypeInfo _valueType;

    public ValueTypeMember(string rawLocator, string typedLocator, Type memberType, ValueTypeInfo valueType,
        string? locatorSqlType = null, int? textCapacity = null, string? bareTextLocator = null)
    {
        BareTextLocator = bareTextLocator;
        LocatorSqlType = locatorSqlType;
        RawLocator = rawLocator;
        TypedLocator = typedLocator;
        MemberType = memberType;
        _valueType = valueType;
        TextCapacity = textCapacity;
    }

    public Type MemberType { get; }
    public string TypedLocator { get; }
    public string RawLocator { get; }
    public bool IsBoolean => false;
    public string? LocatorSqlType { get; }
    public int? TextCapacity { get; }
    public string? BareTextLocator { get; }

    /// <remarks>
    ///     #1192: the value can already be the inner scalar, as in <c>x.Upper.CompareTo((object)5)</c>,
    ///     which Marten 10 takes too (marten#5816). That one is bound as it is.
    /// </remarks>
    public object? ConvertValue(object? value)
        => value == null || !_valueType.OuterType.IsInstanceOfType(value)
            ? value
            : _valueType.ValueProperty.GetValue(value);
}
