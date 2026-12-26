using System.Linq.Expressions;
using System.Reflection;
using JasperFx.Core.Reflection;
using Polecat.Storage;
using Weasel.Storage.Flattened;

namespace Polecat.Projections.Flattened;

/// <summary>
///     What SQL Server needs from a flat table that Weasel.Storage's shared setters and column
///     resolution leave to the store: the column type a CLR type gets, and the value a strong-typed id
///     binds as (#1279).
/// </summary>
internal static class SqlServerFlatTableValues
{
    /// <summary>
    ///     The column type for a mapped CLR type. Polecat's own map rather than Weasel.SqlServer's, so
    ///     a table an earlier version created compares equal and the first delta after upgrading is
    ///     empty: a decimal stays <c>decimal(18,4)</c>, a string <c>nvarchar(max)</c>.
    /// </summary>
    public static string ColumnType(Type type)
    {
        var underlying = Nullable.GetUnderlyingType(type) ?? type;

        // A strong-typed-id wrapper column is stored as its inner primitive, the same way a document's
        // wrapper id is. Without this the wrapper falls through to nvarchar(max) and the MERGE then
        // fails at execution with "No mapping exists from object type ...". See marten#4290.
        var wrapper = ValueTypes.TryResolve(underlying, allowReferenceTypes: true);
        if (wrapper != null) underlying = wrapper.SimpleType;

        return underlying switch
        {
            _ when underlying == typeof(Guid) => "uniqueidentifier",
            _ when underlying == typeof(int) => "int",
            _ when underlying == typeof(long) => "bigint",
            _ when underlying == typeof(short) => "smallint",
            _ when underlying == typeof(decimal) => "decimal(18,4)",
            _ when underlying == typeof(double) => "float",
            _ when underlying == typeof(float) => "real",
            _ when underlying == typeof(bool) => "bit",
            _ when underlying == typeof(string) => "nvarchar(max)",
            _ when underlying == typeof(DateTime) => "datetime2",
            _ when underlying == typeof(DateTimeOffset) => "datetimeoffset",
            _ when underlying == typeof(byte[]) => "varbinary(max)",
            _ => "nvarchar(max)"
        };
    }

    /// <summary>
    ///     A strong-typed-id wrapper has no SqlClient mapping, so its inner value is what goes on the
    ///     parameter, matching the inner-typed column <see cref="ColumnType" /> declares for it.
    ///     Resolved once per mapping; null, meaning "bind the value as it is", for every ordinary type.
    ///     See marten#4290.
    /// </summary>
    public static FlatTableValueConversion? ConversionFor(Type valueType)
    {
        var wrapper = ValueTypes.TryResolve(valueType, allowReferenceTypes: true);
        if (wrapper == null) return null;

        return value => value is null ? null : wrapper.ValueProperty.GetValue(value);
    }

    /// <summary>The setter for a mapping lambda on the event.</summary>
    public static IFlatTableParameterSetter Setter<TEvent, TValue>(Expression<Func<TEvent, TValue>> expression)
        => FlatTableParameterSetters.ForMember(expression, ConversionFor(typeof(TValue)));

    /// <summary>The setter for an explicit primary key: a member path walked from the event.</summary>
    public static IFlatTableParameterSetter Setter<TEvent>(MemberInfo[] members)
        => FlatTableParameterSetters.ForMembers<TEvent>(members, ConversionFor(members[^1].GetMemberType()!));
}
