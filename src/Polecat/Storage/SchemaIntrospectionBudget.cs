using Weasel.SqlServer;

namespace Polecat.Storage;

/// <summary>
///     How many parameters one of Weasel's batched catalog reads may carry when a store's migration
///     inspects the database (<c>ApplyAllConfiguredChangesToDatabaseAsync</c> and everything built on it).
///     Weasel reads every schema object's catalog queries in one request until
///     <see cref="Weasel.Core.Migrator.MaxParametersPerCommand" /> is reached, which on SQL Server is 2000:
///     a whole store's tables in a single multi-statement request.
/// </summary>
/// <remarks>
///     A test-harness setting for #1184, not a product option. SQL Server 2022 on Linux intermittently
///     answers that batched read with error 102 and a token that is not text, raised between two result
///     sets of a request it already compiled. Lowering the budget sends fewer statements per request, so
///     whether the rate follows the batch size says whether the size of the request is what matters.
///     Nothing outside the batching reads this budget: Polecat's own value lists read a migrator of their
///     own (<see cref="Linq.SqlGeneration.JsonValueList" />), and the first-use schema paths inspect one
///     object per command already. The test harness sets it from <c>POLECAT_TESTING_INTROSPECTION_BUDGET</c>
///     (Polecat.TestUtils' <c>ConnectionSource</c>), which <c>build/SupervisedTests.cs</c> sets on the edge leg.
/// </remarks>
internal static class SchemaIntrospectionBudget
{
    /// <summary>The budget a database built from now on uses, or null for Weasel's own.</summary>
    internal static int? ParameterBudget { get; set; }

    /// <summary>A migrator for a store's database, with <paramref name="budget" /> as its batching limit when one is given.</summary>
    internal static SqlServerMigrator CreateMigrator(int? budget)
    {
        if (budget is not { } limit) return new SqlServerMigrator();
        if (limit < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(budget), budget,
                "A catalog read needs a budget of at least one parameter.");
        }

        return new BudgetedSqlServerMigrator(limit);
    }

    // Weasel puts an object whose queries alone exceed the budget in a request of its own, so a budget of 1
    // reads one schema object per request
    private sealed class BudgetedSqlServerMigrator(int budget) : SqlServerMigrator
    {
        public override int MaxParametersPerCommand => budget;
    }
}
