using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json;

namespace Polecat.Linq.Members;

/// <summary>
///     #1295: <see cref="JsonSerializerOptions.GetTypeInfo" /> needs read-only options, but the options LINQ reads a
///     member's JSON shape from are the store's own, which a later <c>Serializer.Configure()</c> call may still change.
///     Making those read-only as a side effect of a query made that call throw. LINQ reads shapes through a read-only
///     copy instead, made once per options instance, and leaves the store's options alone. The same as Fisher's
///     (fisher#821); Weasel's <c>UnionShape</c> already works on a copy (#1294).
/// </summary>
internal static class ReadOnlyJsonOptions
{
    private static readonly ConditionalWeakTable<JsonSerializerOptions, JsonSerializerOptions> Copies = new();

    /// <summary>
    ///     <paramref name="options" /> itself when it is already read-only, otherwise a read-only copy of it.
    /// </summary>
    internal static JsonSerializerOptions For(JsonSerializerOptions options)
        => options.IsReadOnly ? options : Copies.GetValue(options, copyOf);

    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Fills in the reflection resolver the store's own options would use, so a member's JSON shape is read as documents are written; document types and their members are preserved at registration per the AOT publishing guide.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Fills in the reflection resolver the store's own options would use, so a member's JSON shape is read as documents are written; document types and their members are preserved at registration per the AOT publishing guide.")]
    private static JsonSerializerOptions copyOf(JsonSerializerOptions live)
    {
        var copy = new JsonSerializerOptions(live);
        copy.MakeReadOnly(populateMissingResolver: true);
        return copy;
    }
}
