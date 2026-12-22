using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

/// <summary>
///     ported: Marten — LINQ operators duplicated from Marten's suite: negation, modulo,
///     Last/LastOrDefault, <c>.Equals()</c>, nullable types, and HasValue.
/// </summary>
/// <remarks>
///     The last remaining duplication of a Marten test after compliance wave 3 (#399), and the one
///     the shared library cannot absorb: LINQ is document-database behavior, and
///     <c>JasperFx.Events.ComplianceTests</c> spans only the event sourcing surface. Polecat still
///     re-declares <c>IDocumentStore</c>/<c>IDocumentSession</c>/<c>IQuerySession</c> in its own
///     namespace, so there is nothing for a document-db compliance suite to be generic over yet;
///     Weasel.Storage is the intended convergence layer. Tracked in marten#5118.
///
///     <para>
///         Marker convention: <c>ported:</c> means this file duplicates a test that also exists in
///         another store and should eventually move into a shared suite. A bare <c>marten#NNNN</c>
///         citation elsewhere in this suite means the opposite — Polecat implemented the same
///         feature and the issue number is provenance worth keeping.
///     </para>
/// </remarks>
public class additional_linq_operator_tests : OneOffConfigurationsContext
{
    private async Task StoreSeedDataAsync()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();

        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Alice", Age = 25, IsActive = true,
            Color = TargetColor.Red, Price = 100m, Score = 9.0, BigNumber = 1,
            NullableNumber = 10, NullableBoolean = true, NullableDateTime = new DateTime(2024, 1, 1)
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Bob", Age = 30, IsActive = false,
            Color = TargetColor.Green, Price = 200m, Score = 8.0, BigNumber = 2,
            NullableNumber = 20, NullableBoolean = false, NullableDateTime = new DateTime(2020, 6, 15)
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Charlie", Age = 35, IsActive = true,
            Color = TargetColor.Blue, Price = 300m, Score = 7.0, BigNumber = 3,
            NullableNumber = null, NullableBoolean = null, NullableDateTime = null
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Diana", Age = 40, IsActive = true,
            Color = TargetColor.Red, Price = 400m, Score = 6.0, BigNumber = 4,
            NullableNumber = 30, NullableBoolean = true, NullableDateTime = new DateTime(2030, 12, 31)
        });
        session.Store(new LinqTarget
        {
            Id = Guid.NewGuid(), Name = "Eve", Age = 45, IsActive = false,
            Color = TargetColor.Green, Price = 500m, Score = 5.0, BigNumber = 5,
            NullableNumber = null, NullableBoolean = null, NullableDateTime = null
        });

        await session.SaveChangesAsync();
    }

    // ===== Negation operator tests (ported from Marten's negation_operator.cs) =====

    // ===== Modulo operator tests (ported from Marten's modulo_operator.cs) =====

    // ===== Last/LastOrDefault tests (Polecat supports these unlike Marten) =====

    // ===== .Equals() method tests (ported from Marten's equals_method_usage_validation.cs) =====

    // ===== Nullable type tests (ported from Marten's nullable_types.cs) =====

    [Fact]
    public async Task query_nullable_boolean_not_true()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var results = await query.Query<LinqTarget>()
            .Where(x => x.NullableBoolean != true)
            .ToListAsync(TestContext.Current.CancellationToken);

        // Bob (false), Charlie (null), Eve (null) — depends on SQL NULL comparison behavior
        // In SQL, NULL != true evaluates to UNKNOWN (excluded from results)
        // So only Bob
        results.Count.ShouldBe(1);
        results[0].Name.ShouldBe("Bob");
    }

    [Fact]
    public async Task count_nullable_not_has_value()
    {
        await StoreSeedDataAsync();

        await using var query = theStore.QuerySession();
        var count = await query.Query<LinqTarget>()
            .Where(x => !x.NullableBoolean.HasValue)
            .CountAsync(TestContext.Current.CancellationToken);

        count.ShouldBe(2);
    }
}
