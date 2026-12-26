using Polecat.Linq;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.StrongTypedId;

public record struct IssueId(long Value);

public class Issue
{
    public IssueId Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

// #1280: assignment, store, insert, update, load, delete by document, Where and OrderBy are StrongTypedDocumentIdCompliance's. What stays is what that suite leaves to the stores:
// the identity map, delete by id, IsOneOf, bulk insert and Polecat's own CheckExistsAsync query.
[Collection("integration")]
public class long_based_document_operations : IntegrationContext
{
    public long_based_document_operations(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "strong_long"; });
    }

    [Fact]
    public async Task use_within_identity_map()
    {
        await using var session = theStore.IdentitySession();
        var issue = new Issue { Name = "Identity" };
        session.Store(issue);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        var first = await session.LoadAsync<Issue>(issue.Id.Value, TestContext.Current.CancellationToken);
        var second = await session.LoadAsync<Issue>(issue.Id.Value, TestContext.Current.CancellationToken);

        first.ShouldNotBeNull();
        ReferenceEquals(first, second).ShouldBeTrue();
    }

    [Fact]
    public async Task delete_by_id()
    {
        await using var session = theStore.LightweightSession();
        var issue = new Issue { Name = "Delete" };
        session.Store(issue);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var session2 = theStore.LightweightSession();
        session2.Delete<Issue>(issue.Id.Value);
        await session2.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<Issue>(issue.Id.Value, TestContext.Current.CancellationToken);
        loaded.ShouldBeNull();
    }

    [Fact]
    public async Task use_in_LINQ_is_one_of()
    {
        await using var session = theStore.LightweightSession();
        var i1 = new Issue { Name = "One" };
        var i2 = new Issue { Name = "Two" };
        var i3 = new Issue { Name = "Three" };
        session.Store(i1);
        session.Store(i2);
        session.Store(i3);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var results = await query.Query<Issue>()
            .Where(x => x.Id.IsOneOf(i1.Id, i2.Id, i3.Id))
            .ToListAsync(TestContext.Current.CancellationToken);

        results.Count.ShouldBe(3);
    }

    [Fact]
    public async Task bulk_insert()
    {
        var issues = Enumerable.Range(0, 5)
            .Select(i => new Issue { Name = $"Bulk {i}" })
            .ToList();

        await theStore.Advanced.BulkInsertAsync(issues, TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        foreach (var issue in issues)
        {
            var loaded = await query.LoadAsync<Issue>(issue.Id.Value, TestContext.Current.CancellationToken);
            loaded.ShouldNotBeNull();
        }
    }

    [Fact]
    public async Task check_exists_with_wrapper_id()
    {
        await using var session = theStore.LightweightSession();
        var issue = new Issue { Name = "Exists" };
        session.Store(issue);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        (await query.CheckExistsAsync<Issue>(issue.Id.Value, TestContext.Current.CancellationToken)).ShouldBeTrue();
        (await query.CheckExistsAsync<Issue>(999999L, TestContext.Current.CancellationToken)).ShouldBeFalse();
    }
}
