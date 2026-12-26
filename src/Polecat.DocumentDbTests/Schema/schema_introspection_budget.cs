using Microsoft.Data.SqlClient;
using Polecat.Storage;
using Polecat.Tests.Harness;
using Weasel.Core;
using Weasel.SqlServer;

namespace Polecat.Tests.Schema;

public class IntrospectionBudgetOrder
{
    public Guid Id { get; set; }
    public string Customer { get; set; } = "";
}

public class IntrospectionBudgetInvoice
{
    public string Id { get; set; } = "";
    public decimal Total { get; set; }
}

public class IntrospectionBudgetLine
{
    public int Id { get; set; }
    public Guid OrderId { get; set; }
}

/// <summary>
///     #1184's experiment shrinks the batched catalog read a store migration makes, down to one schema object
///     per request on the edge leg. These pin that the budget reaches Weasel's batching, and that reading the
///     catalog in small requests decides the same migration as reading it in one.
/// </summary>
[Collection("integration")]
public class schema_introspection_budget : IntegrationContext
{
    public schema_introspection_budget(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public void no_budget_is_weasels_own_migrator()
    {
        var migrator = SchemaIntrospectionBudget.CreateMigrator(null);

        migrator.GetType().ShouldBe(typeof(SqlServerMigrator));
        migrator.MaxParametersPerCommand.ShouldBe(new SqlServerMigrator().MaxParametersPerCommand);
    }

    [Fact]
    public void a_budget_becomes_the_migrators_batching_limit()
    {
        var migrator = SchemaIntrospectionBudget.CreateMigrator(1);

        migrator.ShouldBeAssignableTo<SqlServerMigrator>();
        migrator.MaxParametersPerCommand.ShouldBe(1);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void a_budget_below_one_is_refused(int budget)
    {
        Should.Throw<ArgumentOutOfRangeException>(() => SchemaIntrospectionBudget.CreateMigrator(budget));
    }

    private Task configureAsync() => StoreOptions(opts =>
    {
        opts.DatabaseSchemaName = "introspection_budget";
        opts.Schema.For<IntrospectionBudgetOrder>().Index(x => x.Customer);
        opts.Schema.For<IntrospectionBudgetInvoice>();
        opts.Schema.For<IntrospectionBudgetLine>();
    });

    private async Task<SchemaMigration> determineAsync(Migrator migrator)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Token);
        return await SchemaMigration.DetermineAsync(conn, migrator, Token, theStore.Database.AllObjects().ToArray());
    }

    [Fact]
    public async Task one_object_per_request_finds_a_converged_schema_converged()
    {
        await configureAsync();
        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);

        // More than one object, or a budget of 1 would read in one request anyway
        theStore.Database.AllObjects().Count().ShouldBeGreaterThan(1);

        (await determineAsync(SchemaIntrospectionBudget.CreateMigrator(1))).Difference
            .ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task one_object_per_request_decides_the_same_migration_as_one_request()
    {
        await configureAsync();
        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);

        // Drift the schema by hand, so there is something to decide: drop one table, and the index on another
        var tables = theStore.Database.AllObjects().OfType<Weasel.SqlServer.Tables.Table>().ToArray();
        var lines = tables.Single(x => x.Identifier.Name.Contains("introspectionbudgetline", StringComparison.OrdinalIgnoreCase));
        var orders = tables.Single(x => x.Identifier.Name.Contains("introspectionbudgetorder", StringComparison.OrdinalIgnoreCase));
        var customerIndex = orders.Indexes.Single(x => x.Name.Contains("customer", StringComparison.OrdinalIgnoreCase));

        await using (var conn = new SqlConnection(ConnectionSource.ConnectionString))
        {
            await conn.OpenAsync(Token);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"DROP TABLE {lines.Identifier.QualifiedName}; "
                              + $"DROP INDEX [{customerIndex.Name}] ON {orders.Identifier.QualifiedName};";
            await cmd.ExecuteNonQueryAsync(Token);
        }

        var whole = await determineAsync(SchemaIntrospectionBudget.CreateMigrator(null));
        var piecewise = await determineAsync(SchemaIntrospectionBudget.CreateMigrator(1));

        whole.Difference.ShouldNotBe(SchemaPatchDifference.None);
        piecewise.Difference.ShouldBe(whole.Difference);
        piecewise.Deltas.Select(x => (x.SchemaObject.Identifier.QualifiedName, x.Difference))
            .ShouldBe(whole.Deltas.Select(x => (x.SchemaObject.Identifier.QualifiedName, x.Difference)));
    }
}
