using Polecat.Tests.Harness;

namespace Polecat.Tests.Session;

/// <summary>
///     #1172 sends a save's document writes in id order so concurrent sessions lock in the same order
///     (see <c>neighbouring_id_upsert_deadlock_tests</c>). These pin what that order must NOT move:
///     each save here works only in the order it was queued, and every id is chosen so that sorting
///     it would turn the save into a constraint violation.
/// </summary>
[Collection("integration")]
public class document_write_lock_order_tests : IntegrationContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Unique per run, so a rerun never meets the last run's rows: the shared clean deletes tables in an
    // order these foreign keys refuse. The prefix is what decides the sort.
    private readonly string _run = Guid.NewGuid().ToString("N");

    private string Id(string prefix) => $"{prefix}-{_run}";

    public document_write_lock_order_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "write_lock_order";
            opts.Schema.For<LockOrderAccount>().UniqueIndex(x => x.Email);
            opts.Schema.For<LockOrderNode>().ForeignKey<LockOrderNode>(x => x.ParentId);
            opts.Schema.For<LockOrderOwner>();
            opts.Schema.For<LockOrderAnimal>().ForeignKey<LockOrderOwner>(x => x.OwnerId);
        }, cleanAll: false);

        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
    }

    [Fact]
    public async Task a_delete_that_frees_a_unique_value_still_runs_before_the_store_that_takes_it()
    {
        await using (var seed = theStore.LightweightSession())
        {
            seed.Store(new LockOrderAccount { Id = Id("z-holder"), Email = $"{_run}@example.com" });
            await seed.SaveChangesAsync(Ct);
        }

        // "a-newcomer" sorts first: in id order the store would collide with the row being deleted.
        await using (var session = theStore.LightweightSession())
        {
            session.Delete<LockOrderAccount>(Id("z-holder"));
            session.Store(new LockOrderAccount { Id = Id("a-newcomer"), Email = $"{_run}@example.com" });
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LockOrderAccount>(Id("a-newcomer"), Ct)).ShouldNotBeNull();
        (await query.LoadAsync<LockOrderAccount>(Id("z-holder"), Ct)).ShouldBeNull();
    }

    [Fact]
    public async Task a_parent_queued_before_its_child_in_the_same_table_is_still_written_first()
    {
        // The child sorts first: in id order it would reference a parent that is not there yet.
        await using (var session = theStore.LightweightSession())
        {
            session.Store(new LockOrderNode { Id = Id("z-parent") });
            session.Store(new LockOrderNode { Id = Id("a-child"), ParentId = Id("z-parent") });
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LockOrderNode>(Id("a-child"), Ct))!.ParentId.ShouldBe(Id("z-parent"));
    }

    [Fact]
    public async Task writes_are_never_moved_across_another_tables_write()
    {
        // The owners are not contiguous, so neither is moved past the animal between them. Ordered by
        // table, the animal would go first, ahead of the owner it references.
        await using (var session = theStore.LightweightSession())
        {
            session.Store(new LockOrderOwner { Id = Id("z-owner") });
            session.Store(new LockOrderAnimal { Id = Id("a-animal"), OwnerId = Id("z-owner") });
            session.Store(new LockOrderOwner { Id = Id("a-owner") });
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LockOrderAnimal>(Id("a-animal"), Ct)).ShouldNotBeNull();
        (await query.LoadAsync<LockOrderOwner>(Id("a-owner"), Ct)).ShouldNotBeNull();
    }

    [Fact]
    public async Task writes_to_one_id_keep_the_order_they_were_queued_in()
    {
        await using (var session = theStore.LightweightSession())
        {
            session.Store(new LockOrderOwner { Id = Id("m-owner"), Name = "first" });
            session.Store(new LockOrderOwner { Id = Id("b-owner"), Name = "other" });
            session.Delete<LockOrderOwner>(Id("m-owner"));
            session.Store(new LockOrderOwner { Id = Id("m-owner"), Name = "last" });
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LockOrderOwner>(Id("m-owner"), Ct))!.Name.ShouldBe("last");
    }
}

public class LockOrderAccount
{
    public string Id { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
}

public class LockOrderNode
{
    public string Id { get; set; } = string.Empty;
    public string? ParentId { get; set; }
}

public class LockOrderOwner
{
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
}

public class LockOrderAnimal
{
    public string Id { get; set; } = string.Empty;
    public string OwnerId { get; set; } = string.Empty;
}
