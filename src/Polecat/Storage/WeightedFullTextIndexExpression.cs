using System.Linq.Expressions;

namespace Polecat.Storage;

/// <summary>
///     The members of a <c>WeightedFullTextIndex</c> and their weights (#1163).
/// </summary>
public sealed class WeightedFullTextIndexExpression<T>
{
    internal List<(Expression<Func<T, object?>> Member, double Weight)> Members { get; } = new();

    /// <summary>
    ///     Add a member to the index. A match in it counts <paramref name="weight" /> times a match in a
    ///     member of weight <c>1</c> when the index is ranked as a whole.
    /// </summary>
    /// <param name="member">A string member, or a collection or object holding strings.</param>
    /// <param name="weight">
    ///     A multiplier on the member's term frequencies. Any finite number: <c>0</c> leaves the member
    ///     matching without counting toward the rank, and a negative weight counts against it.
    /// </param>
    public WeightedFullTextIndexExpression<T> Weighted(Expression<Func<T, object?>> member, double weight = 1.0)
    {
        ArgumentNullException.ThrowIfNull(member);
        if (!double.IsFinite(weight))
        {
            throw new ArgumentOutOfRangeException(nameof(weight), weight,
                "A full-text weight multiplies a member's term frequencies, so it has to be a finite number.");
        }

        Members.Add((member, weight));
        return this;
    }
}
