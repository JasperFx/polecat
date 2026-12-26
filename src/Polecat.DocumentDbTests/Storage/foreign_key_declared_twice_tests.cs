using Polecat.Tests.Harness;

namespace Polecat.Tests.Storage;

/// <summary>
///     marten#6449: declaring one foreign key twice gave the table model two keys of one name, which applied
///     once and then made every later schema check throw. The second declaration of the same key is the first.
/// </summary>
[Collection("integration")]
public class foreign_key_declared_twice_tests : IntegrationContext
{
    public foreign_key_declared_twice_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static void configure(StoreOptions opts)
    {
        opts.DatabaseSchemaName = "fk_declared_twice";
        opts.Schema.For<FkUser>();
        opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId);
        opts.Schema.For<FkIssue>().ForeignKey<FkUser>(x => x.AssigneeId);
    }

    [Fact]
    public async Task the_schema_matches_after_it_is_applied()
    {
        await StoreOptions(configure);

        await theDatabase.AssertDatabaseMatchesConfigurationAsync(TestContext.Current.CancellationToken);

        // and again from a second store over the tables the first made
        await StoreOptions(configure, cleanAll: false);
        await theDatabase.AssertDatabaseMatchesConfigurationAsync(TestContext.Current.CancellationToken);

        var user = new FkUser { Id = Guid.NewGuid(), Name = "Alice" };
        theSession.Store(user);
        theSession.Store(new FkIssue { Id = Guid.NewGuid(), Title = "Twice", AssigneeId = user.Id });
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var session = theStore.LightweightSession();
        session.Store(new FkIssue { Id = Guid.NewGuid(), Title = "Dangling", AssigneeId = Guid.NewGuid() });
        await Should.ThrowAsync<Exception>(() => session.SaveChangesAsync(TestContext.Current.CancellationToken));
    }
}
