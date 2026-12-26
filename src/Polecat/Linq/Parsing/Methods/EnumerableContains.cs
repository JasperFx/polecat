using JasperFx;
using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using Polecat.Linq.Members;
using Polecat.Linq.SqlGeneration;
using Weasel.SqlServer;

namespace Polecat.Linq.Parsing.Methods;

/// <summary>
///     Parses list.Contains(x.Prop) → JSON_VALUE locator IN (...).
///     Also handles x.Tags.Contains("value") → OPENJSON subquery.
/// </summary>
internal class EnumerableContains : IMethodCallParser
{
    public bool Matches(MethodCallExpression expression)
    {
        // Enumerable.Contains(source, value) - static
        if (expression.Method.Name == "Contains" && expression.Method.DeclaringType == typeof(Enumerable))
            return true;

        // MemoryExtensions.Contains (used by .NET for array.Contains() in .NET 8+)
        if (expression.Method.Name == "Contains" && expression.Method.DeclaringType == typeof(MemoryExtensions))
            return true;

        // List<T>.Contains(value) or ICollection<T>.Contains(value) - instance
        if (expression.Method.Name == "Contains" && expression.Arguments.Count == 1
            && expression.Object != null)
        {
            var objType = expression.Object.Type;
            if (objType.IsGenericType && (
                objType.GetGenericTypeDefinition() == typeof(List<>) ||
                objType.GetGenericTypeDefinition() == typeof(IList<>) ||
                objType.GetGenericTypeDefinition() == typeof(ICollection<>) ||
                objType.GetGenericTypeDefinition() == typeof(IEnumerable<>) ||
                // marten#6382: a set of ids is as ordinary a source as a list of them
                objType.GetGenericTypeDefinition() == typeof(HashSet<>) ||
                objType.GetGenericTypeDefinition() == typeof(ISet<>) ||
                objType.GetGenericTypeDefinition() == typeof(IReadOnlySet<>) ||
                // The other sets in the box, so that one with the default comparer translates like a HashSet<T>
                // and one with a comparer of its own is refused by SetComparers rather than by name
                SetComparers.IsSetType(objType)))
            {
                return true;
            }

            // Array
            if (objType.IsArray) return true;
        }

        return false;
    }

    public ISqlFragment Parse(IMemberResolver memberFactory, MethodCallExpression expression)
        => Parse(memberFactory, expression, positive: false);

    public ISqlFragment Parse(IMemberResolver memberFactory, MethodCallExpression expression, bool positive)
    {
        AssertNoComparer(expression);

        // Check if this is a collection property contains: x.Tags.Contains("value")
        if (IsCollectionPropertyContains(expression))
        {
            return ParseCollectionPropertyContains(memberFactory, expression);
        }

        // Otherwise it's list.Contains(x.Prop) → IN clause
        return ParseListContainsMember(memberFactory, expression, positive);
    }

    /// <summary>
    ///     <c>Enumerable.Contains(source, value, comparer)</c> and <c>MemoryExtensions.Contains(span, value, comparer)</c>
    ///     used to translate with the comparer dropped, so <c>names.Contains(x.Name, StringComparer.Ordinal)</c> matched
    ///     by the column's collation instead. A .NET comparer cannot run in SQL Server, so the overload is refused, as an
    ///     <c>OrderBy</c> comparer (gh-1011) and a join comparer (gh-1015) are. A null comparer, which is what .NET 10's
    ///     optional parameter carries, is the overload without one.
    /// </summary>
    private static void AssertNoComparer(MethodCallExpression expression)
    {
        if (expression.Object != null || expression.Arguments.Count < 3) return;
        if (expression.Arguments[2] is ConstantExpression { Value: null }) return;

        throw new BadLinqExpressionException(
            $"Polecat cannot translate '{expression}' to SQL: the Contains() overload that takes an "
            + "IEqualityComparer cannot run there, and SQL Server compares the values with the column's own "
            + "collation. Drop the comparer, or filter in memory after the query.");
    }

    private static bool IsCollectionPropertyContains(MethodCallExpression expression)
    {
        // Instance method: x.Tags.Contains("value")
        if (expression.Object is MemberExpression memberExpr)
        {
            return IsDocumentMember(memberExpr);
        }

        // Static Enumerable.Contains: first arg is the source. A third, the comparer, can only be null by now.
        if (expression.Method.DeclaringType == typeof(Enumerable) && expression.Arguments.Count >= 2)
        {
            return expression.Arguments[0] is MemberExpression me && IsDocumentMember(me);
        }

        // #840: C# 14 binds x.Arr.Contains("a") on an array to MemoryExtensions, with the array inside
        // an implicit conversion to ReadOnlySpan<T>. .NET 10 adds an optional comparer, which a plain
        // call leaves null; one that is really there was refused by AssertNoComparer.
        if (expression.Method.DeclaringType == typeof(MemoryExtensions) && expression.Arguments.Count >= 2)
        {
            return UnwrapToMember(expression.Arguments[0]) is MemberExpression me && IsDocumentMember(me);
        }

        return false;
    }

    private static ISqlFragment ParseCollectionPropertyContains(
        IMemberResolver memberFactory, MethodCallExpression expression)
    {
        MemberExpression collectionMember;
        Expression valueExpr;

        if (expression.Object is MemberExpression instanceMember)
        {
            // Instance: x.Tags.Contains("value")
            collectionMember = instanceMember;
            valueExpr = expression.Arguments[0];
        }
        else
        {
            // Static: Enumerable.Contains(x.Tags, "value") or MemoryExtensions.Contains(x.Tags, "value")
            collectionMember = (MemberExpression)UnwrapToMember(expression.Arguments[0]);
            valueExpr = expression.Arguments[1];
        }

        // marten#6419: Contains(entry) over a Dictionary<,> or an IReadOnlyDictionary<,> member binds to
        // Enumerable.Contains, and a dictionary is a JSON object, not the array OPENJSON's [value] reads here. The
        // KeyValuePair used to reach SqlClient as a parameter it cannot bind.
        if (DocumentPaths.IsDictionary(collectionMember.Type))
        {
            throw new BadLinqExpressionException(
                $"Polecat cannot translate '{expression}' to SQL: a dictionary is stored as a JSON object, and "
                + "Contains() over its entries has no translation. Compare a key's value with the indexer, as in "
                + "x.Tags[\"key\"] == \"value\".");
        }

        var member = memberFactory.ResolveMember(collectionMember);
        var value = WhereClauseParser.ExtractValue(valueExpr);

        // Use OPENJSON subquery: @p0 IN (SELECT [value] FROM OPENJSON(data, '$.tags'))
        // Extract the JSON path from the raw locator
        var jsonPath = ExtractJsonPath(member.RawLocator);
        return new OpenjsonContainsFilter(jsonPath, value!);
    }

    private static ISqlFragment ParseListContainsMember(
        IMemberResolver memberFactory, MethodCallExpression expression, bool positive)
    {
        Expression memberExpr;
        Expression listExpr;

        if (expression.Method.DeclaringType == typeof(Enumerable)
            || expression.Method.DeclaringType == typeof(MemoryExtensions))
        {
            // Enumerable.Contains(list, x.Prop) or MemoryExtensions.Contains(array, x.Prop)
            listExpr = expression.Arguments[0];
            memberExpr = expression.Arguments[1];
        }
        else
        {
            // list.Contains(x.Prop)
            listExpr = expression.Object!;
            memberExpr = expression.Arguments[0];
        }

        var stripped = StripConvert(memberExpr);
        if (stripped is not MemberExpression me)
            throw new BadLinqExpressionException(
                $"Contains() requires a member expression, got: {stripped}");

        var member = memberFactory.ResolveMember(me);
        var values = ExtractListValue(listExpr);

        if (values is not IEnumerable enumerable)
            throw new BadLinqExpressionException(
                "Polecat cannot translate this Contains(): the source has to be an enumerable known "
                + "before the query runs — an array, a collection, or a variable holding one.");

        if (SetComparers.HasOneOfItsOwn(values))
        {
            throw new BadLinqExpressionException(
                $"Polecat cannot translate '{expression}' to SQL: the set was built with a comparer of its own "
                + "(an IEqualityComparer or IComparer), which cannot run there, and SQL Server compares the values "
                + "with the column's own collation. Use a set built without a comparer, or filter in memory after "
                + "the query.");
        }

        var list = new List<object?>();
        foreach (var item in enumerable) list.Add(item);

        return new InFilter(member.ListLocator(positive, list), member, list);
    }

    /// <summary>
    ///     Extract the list/array value from a list expression.
    ///     Handles MemoryExtensions conversion wrapping (ReadOnlySpan) that can't
    ///     be compiled via Expression.Lambda().
    /// </summary>
    private static object? ExtractListValue(Expression expression)
    {
        // For MemoryExtensions.Contains, the array may be wrapped in a conversion
        // to ReadOnlySpan<T> which can't be compiled. Unwrap to the underlying member.
        var unwrapped = UnwrapToMember(expression);
        return WhereClauseParser.ExtractValue(unwrapped);
    }

    private static Expression UnwrapToMember(Expression expression)
    {
        // Convert and op_Implicit can come in either order, and C# 14 emits both for an array:
        // op_Implicit(Convert(x.Tags, String[]))
        while (true)
        {
            switch (expression)
            {
                case UnaryExpression { NodeType: ExpressionType.Convert } unary:
                    expression = unary.Operand;
                    break;

                // ReadOnlySpan<T>.op_Implicit and friends
                case MethodCallExpression { Method.Name: "op_Implicit" or "op_Explicit", Arguments.Count: 1 } call:
                    expression = call.Arguments[0];
                    break;

                default:
                    return expression;
            }
        }
    }

    private static string ExtractJsonPath(string rawLocator)
    {
        // rawLocator is like: JSON_VALUE(data, '$.tags')
        // Extract the path: $.tags
        var start = rawLocator.IndexOf("'", StringComparison.Ordinal) + 1;
        var end = rawLocator.LastIndexOf("'", StringComparison.Ordinal);
        return rawLocator[start..end];
    }

    private static Expression StripConvert(Expression expression)
    {
        while (expression is UnaryExpression { NodeType: ExpressionType.Convert } unary)
            expression = unary.Operand;
        return expression;
    }

    private static bool IsDocumentMember(MemberExpression expression)
    {
        var current = expression;
        while (current != null)
        {
            if (current.Expression is ParameterExpression) return true;
            current = current.Expression as MemberExpression;
        }

        return false;
    }
}

internal class OpenjsonContainsFilter : ISqlFragment
{
    private readonly string _jsonPath;
    private readonly object _value;

    public OpenjsonContainsFilter(string jsonPath, object value)
    {
        _jsonPath = jsonPath;
        _value = value;
    }

    public void Apply(ICommandBuilder builder)
    {
        builder.AppendParameter(_value);

        // #877: IN pads like =, so "a" was found in ["a  "]. See InFilter for why a character on the end
        // of each side is enough. There is no index to keep here, so it needs no plain IN in front of it.
        builder.Append(_value is string
            ? $" + N'.' IN (SELECT [value] + N'.' FROM OPENJSON(data, '{_jsonPath}'))"
            : $" IN (SELECT [value] FROM OPENJSON(data, '{_jsonPath}'))");
    }
}

/// <summary>
///     Whether a captured set was built with a comparer of its own: a <c>HashSet&lt;T&gt;</c>, <c>SortedSet&lt;T&gt;</c>,
///     <c>FrozenSet&lt;T&gt;</c>, <c>ImmutableHashSet&lt;T&gt;</c> or <c>ImmutableSortedSet&lt;T&gt;</c>. Its
///     <c>Contains</c> asks that comparer, the way an explicit <c>Contains(value, comparer)</c> does, so it is refused
///     for the same reason: the comparer is .NET code SQL Server cannot run. A set built with no comparer, or with
///     <c>EqualityComparer&lt;T&gt;.Default</c> (<c>Comparer&lt;T&gt;.Default</c> for a sorted set), reports the
///     default one and translates.
/// </summary>
internal static class SetComparers
{
    // FrozenSet<T> is abstract and SortedSet<T> has a view subclass, so a set is found by walking its base types
    private static readonly Type[] SetTypes =
    [
        typeof(HashSet<>), typeof(SortedSet<>), typeof(System.Collections.Frozen.FrozenSet<>),
        typeof(System.Collections.Immutable.ImmutableHashSet<>),
        typeof(System.Collections.Immutable.ImmutableSortedSet<>)
    ];

    private interface IProbe
    {
        bool HasOneOfItsOwn(object set);
    }

    private sealed class Probe<T> : IProbe
    {
        public bool HasOneOfItsOwn(object set) => set switch
        {
            HashSet<T> hashSet => !Equals(hashSet.Comparer, EqualityComparer<T>.Default),
            SortedSet<T> sortedSet => !Equals(sortedSet.Comparer, Comparer<T>.Default),
            System.Collections.Frozen.FrozenSet<T> frozen => !Equals(frozen.Comparer, EqualityComparer<T>.Default),
            System.Collections.Immutable.ImmutableHashSet<T> immutable
                => !Equals(immutable.KeyComparer, EqualityComparer<T>.Default),
            System.Collections.Immutable.ImmutableSortedSet<T> immutableSorted
                => !Equals(immutableSorted.KeyComparer, Comparer<T>.Default),
            _ => false
        };
    }

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<Type, IProbe> Probes = new();

    /// <summary>Whether <paramref name="type" /> is, or derives from, one of the set types whose comparer is checked.</summary>
    public static bool IsSetType(Type type) => SetTypeOf(type) != null;

    private static Type? SetTypeOf(Type? type)
    {
        for (; type != null && type != typeof(object); type = type.BaseType)
        {
            if (type.IsGenericType && SetTypes.Contains(type.GetGenericTypeDefinition())) return type;
        }

        return null;
    }

    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Closes Probe<T> over the element type of a set the query captured. The set already uses "
                        + "EqualityComparer<T>.Default or Comparer<T>.Default for that T, so the instantiation "
                        + "exists; the LINQ parser compiles constant sub-expressions at runtime anyway (see "
                        + "WhereClauseParser).")]
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "Probe<T> is a private type of this assembly with a public parameterless constructor.")]
    public static bool HasOneOfItsOwn(object? values)
    {
        if (values == null || SetTypeOf(values.GetType()) is not { } setType) return false;

        var probe = Probes.GetOrAdd(setType.GetGenericArguments()[0],
            static elementType => (IProbe)Activator.CreateInstance(typeof(Probe<>).MakeGenericType(elementType))!);
        return probe.HasOneOfItsOwn(values);
    }
}
