using JasperFx;
using Polecat.Tests.Harness;
using Polecat.Tests.StrongTypedId;

namespace Polecat.Tests.HiLo;

/// <summary>
///     marten#6436: a store whose only numeric ids were strong-typed left the HiLo objects out of its schema,
///     so on <see cref="AutoCreate.None" /> the first id could not be assigned. Polecat decides on the wrapped
///     type, so <c>pc_hilo</c> is part of the schema; this pins it.
/// </summary>
public class hilo_table_with_only_strong_typed_numeric_ids_tests : OneOffConfigurationsContext
{
    [Fact]
    public async Task the_hilo_table_is_applied_ahead_of_time_and_assigns_ids_on_auto_create_none()
    {
        // The base class drops this class's schema first, so nothing is left from an earlier run
        ConfigureStore(opts => opts.Schema.For<Issue>());
        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        ConfigureStore(opts =>
        {
            opts.AutoCreateSchemaObjects = AutoCreate.None;
            opts.Schema.For<Issue>();
        });

        var issue = new Issue { Name = "ahead of time" };
        await using var session = theStore.LightweightSession();
        session.Store(issue);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        issue.Id.Value.ShouldBeGreaterThan(0L);
        await theStore.Database.AssertDatabaseMatchesConfigurationAsync(TestContext.Current.CancellationToken);
    }
}
