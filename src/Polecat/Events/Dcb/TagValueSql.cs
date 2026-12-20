using JasperFx.Events.Tags;

namespace Polecat.Events.Dcb;

/// <summary>
///     The SQL Server half of tag value stringification: the expression that renders a native
///     <c>pc_event_tag_*</c> value exactly as <see cref="TagValueCodec.Format" /> renders it in .NET, so a
///     set-based statement keys the <c>pc_dcb_tag_version</c> side table the same way a single append does.
///     The .NET half moved to JasperFx.Events (jasperfx#1044, polecat#806), and is <see cref="TagValueCodec" />
///     since jasperfx#1453.
/// </summary>
internal static class TagValueSql
{
    /// <summary>
    ///     The value column as <c>varchar</c> text in <see cref="TagValueCodec.Format" />'s form.
    /// </summary>
    public static string ToSql(Type simpleType, string column)
    {
        if (simpleType == typeof(string)) return column;

        // CONVERT renders a uniqueidentifier in upper case, and Guid.ToString("d") in lower.
        if (simpleType == typeof(Guid)) return $"LOWER(CONVERT(varchar(36), {column}))";

        // #1239: style 23 is yyyy-mm-dd whatever the session's language or DATEFORMAT, TagValueCodec's form
        if (simpleType == typeof(DateOnly)) return $"CONVERT(varchar(10), {column}, 23)";

        return $"CONVERT(varchar(20), {column})";
    }

    /// <summary>
    ///     The value column as <c>nvarchar</c> text in <see cref="TagValueCodec.Format" />'s form (a Guid in its
    ///     stored upper case), for a comparison with text a caller typed.
    /// </summary>
    public static string ToNVarChar(Type simpleType, string column)
    {
        if (simpleType == typeof(string)) return column;
        if (simpleType == typeof(Guid)) return $"CONVERT(nvarchar(36), {column})";
        if (simpleType == typeof(DateOnly)) return $"CONVERT(nvarchar(10), {column}, 23)";

        return $"CONVERT(nvarchar(40), {column})";
    }

    /// <summary>
    ///     #1239: a value read from a tag table's <c>value</c> column as the tag's simple type. SqlClient reads a
    ///     <c>date</c> column back as a <see cref="DateTime" />.
    /// </summary>
    public static object FromDatabase(object value, Type simpleType)
    {
        if (simpleType == typeof(DateOnly) && value is DateTime dateTime) return DateOnly.FromDateTime(dateTime);

        return value;
    }
}
