using Polecat.Schema.Identity.Sequences;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Documents;

[Collection("integration")]
public class hilo_sequence_tests : IntegrationContext
{
    public hilo_sequence_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    [Fact]
    public async Task can_establish_hilo_starting_point()
    {
        await theStore.Advanced.ResetHiloSequenceFloor<IntDoc>(2500);

        var doc = new IntDoc { Name = "After floor" };
        theSession.Store(doc);
        doc.Id.ShouldBeGreaterThanOrEqualTo(2500);

        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<IntDoc>(doc.Id, TestContext.Current.CancellationToken);
        loaded.ShouldNotBeNull();
        loaded.Name.ShouldBe("After floor");
    }

    [Fact]
    public void default_hilo_settings()
    {
        theStore.Options.HiloSequenceDefaults.MaxLo.ShouldBe(1000);
    }

    [Fact]
    public async Task override_global_hilo_defaults()
    {
        await StoreOptions(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.HiloSequenceDefaults.MaxLo = 55;
        });

        theStore.Options.HiloSequenceDefaults.MaxLo.ShouldBe(55);
    }

    [Fact]
    public async Task attribute_overrides_global()
    {
        await StoreOptions(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.HiloSequenceDefaults.MaxLo = 200;
        });

        var doc = new OverriddenHiloDoc();
        theSession.Store(doc);
        doc.Id.ShouldBeGreaterThan(0);

        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        // The OverriddenHiloDoc has [HiloSequence(MaxLo = 66, SequenceName = "Entity")]
        // so it should use those settings, not the global MaxLo = 200
        var sequence = theStore.Sequences.SequenceFor(typeof(OverriddenHiloDoc));
        sequence.MaxLo.ShouldBe(66);
    }

    [Fact]
    public async Task insert_and_update_with_int_id()
    {
        var doc = new IntDoc { Name = "Original" };

        theSession.Store(doc);
        doc.Id.ShouldBeGreaterThan(0);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        var savedId = doc.Id;

        // Update
        doc.Name = "Updated";
        await using var session2 = theStore.LightweightSession();
        session2.Update(doc);
        await session2.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<IntDoc>(savedId, TestContext.Current.CancellationToken);
        loaded.ShouldNotBeNull();
        loaded.Name.ShouldBe("Updated");
        loaded.Id.ShouldBe(savedId);
    }

    [Fact]
    public async Task delete_by_int_id()
    {
        var doc = new IntDoc { Name = "To Delete" };
        theSession.Store(doc);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        var savedId = doc.Id;

        await using var session2 = theStore.LightweightSession();
        session2.Delete<IntDoc>(savedId);
        await session2.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using var query = theStore.QuerySession();
        var loaded = await query.LoadAsync<IntDoc>(savedId, TestContext.Current.CancellationToken);
        loaded.ShouldBeNull();
    }
}
