using JasperFx.Events;
using Polecat.Events;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Projections;

// #364 follow-up (Marten parity): AggregateToAsync<T>() folds every event matched by an event query
// into a single aggregate, regardless of stream, optionally starting from supplied state. The
// aggregate's identity is stamped from the last queried event's stream. Reuses the self-aggregating
// QuestParty (inline_projection_tests.cs) declared in this namespace.

public class aggregateto_linq_operator_tests : OneOffConfigurationsContext
{
    private readonly MembersJoined _joined1 = new(1, "Emond's Field", ["Rand", "Matrim", "Perrin", "Thom"]);
    private readonly MembersDeparted _departed1 = new(2, "Baerlon", ["Thom"]);

    private readonly MembersJoined _joined2 = new(3, "Tar Valon", ["Elayne", "Moiraine", "Elmindreda"]);
    private readonly MembersDeparted _departed2 = new(4, "Caemlyn", ["Moiraine"]);

    private async Task<DocumentStore> CreateStore()
    {
        ConfigureStore(_ => { });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync();
        return theStore;
    }

    [Fact]
    public async Task can_aggregate_events_to_aggregate_type_asynchronously()
    {
        var store = await CreateStore();
        await using var session = store.LightweightSession();

        session.Events.StartStream(Guid.NewGuid(), _joined1, _departed1);
        session.Events.StartStream(Guid.NewGuid(), _joined2, _departed2);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        #region sample_aggregate_to_async

        var questParty = await session.Events
            .QueryAllRawEvents()

            // You could of course chain all the Linq
            // Where()/OrderBy()/Take()/Skip() operators
            // you need here

            .AggregateToAsync<QuestParty>(token: TestContext.Current.CancellationToken);

        #endregion

        questParty.ShouldNotBeNull();
        questParty.Members.ShouldBe(["Rand", "Matrim", "Perrin", "Elayne", "Elmindreda"]);
    }
}
