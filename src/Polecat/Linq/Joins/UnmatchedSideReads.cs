using System.Linq.Expressions;

namespace Polecat.Linq.Joins;

/// <summary>
///     #1243: makes a left (or right) join's result selector read the side with no match as SQL would, where every
///     column of a missing row is <c>NULL</c>.
/// </summary>
/// <remarks>
///     <para>
///         Polecat runs a join's result selector over the two materialized documents, and for a row with no match
///         the optional document is null. A selector that dereferenced it, <c>(c, o) =&gt; new { c.Name, o!.Status }</c>,
///         threw <see cref="NullReferenceException" /> for that row. Marten translates the selector to SQL, so the
///         same query answers there with a null <c>Status</c>.
///     </para>
///     <para>
///         Every member read and instance method call whose receiver comes from the optional document is guarded:
///         <c>o.Status</c> becomes <c>o == null ? default(string) : o.Status</c>, and a chain is guarded at each
///         step, so <c>o.ShipTo.City</c> and <c>o.Status.ToUpper()</c> are null too. A value-typed member reads as
///         its default (<c>0</c>, <c>false</c>), unless the selector converts it to a nullable type, as in
///         <c>(decimal?)o.Amount</c>, which reads as null. A selector that checks for null itself is unchanged.
///     </para>
/// </remarks>
internal static class UnmatchedSideReads
{
    /// <summary>
    ///     <paramref name="selector" />, a <c>(outer, inner) =&gt; result</c> lambda, with every read through
    ///     <c>inner</c> null-propagating.
    /// </summary>
    public static LambdaExpression NullPropagating(LambdaExpression selector)
    {
        var optional = selector.Parameters[1];
        var body = new Guard(optional).Visit(selector.Body);
        return ReferenceEquals(body, selector.Body)
            ? selector
            : Expression.Lambda(selector.Type, body, selector.Parameters);
    }

    private sealed class Guard(ParameterExpression optional) : ExpressionVisitor
    {
        // The conditionals this visitor wrote, so a conversion to a nullable type can lift its default
        private readonly HashSet<ConditionalExpression> _guards = [];

        protected override Expression VisitMember(MemberExpression node)
        {
            if (node.Expression == null) return base.VisitMember(node);

            var receiver = Visit(node.Expression);
            return guarded(receiver, node.Update(receiver));
        }

        protected override Expression VisitMethodCall(MethodCallExpression node)
        {
            if (node.Object == null || node.Type == typeof(void)) return base.VisitMethodCall(node);

            var receiver = Visit(node.Object);
            var arguments = Visit(node.Arguments);
            return guarded(receiver, node.Update(receiver, arguments));
        }

        protected override Expression VisitUnary(UnaryExpression node)
        {
            var operand = Visit(node.Operand);

            // (decimal?)o.Amount: null when the guard did not pass, not (decimal?)0m
            if (node.NodeType is ExpressionType.Convert or ExpressionType.ConvertChecked or ExpressionType.TypeAs
                && node.Method == null
                && operand is ConditionalExpression guard && _guards.Contains(guard)
                && admitsNull(node.Type) && !admitsNull(guard.Type))
            {
                var lifted = Expression.Condition(guard.Test, Expression.Default(node.Type),
                    node.Update(guard.IfFalse), node.Type);
                _guards.Add(lifted);
                return lifted;
            }

            return node.Update(operand);
        }

        private Expression guarded(Expression receiver, Expression access)
        {
            if (receiver.Type.IsValueType || !readsTheOptionalSide(receiver)) return access;

            var test = Expression.ReferenceEqual(receiver, Expression.Constant(null, receiver.Type));
            var guard = Expression.Condition(test, Expression.Default(access.Type), access, access.Type);
            _guards.Add(guard);
            return guard;
        }

        private bool readsTheOptionalSide(Expression expression)
        {
            var finder = new ParameterFinder(optional);
            finder.Visit(expression);
            return finder.Found;
        }

        private static bool admitsNull(Type type) => !type.IsValueType || Nullable.GetUnderlyingType(type) != null;
    }

    private sealed class ParameterFinder(ParameterExpression parameter) : ExpressionVisitor
    {
        public bool Found { get; private set; }

        protected override Expression VisitParameter(ParameterExpression node)
        {
            if (node == parameter) Found = true;
            return node;
        }
    }
}
