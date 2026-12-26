using JasperFx.Events;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     Compaction replaces the last event with a <see cref="Compacted{T}" /> snapshot and deletes the rest, so
///     every way out of it that leaves the history unrecoverable has to be a deliberate one. A Guid stream folding
///     to no aggregate is StreamCompactingCompliance.a_stream_folding_to_nothing_keeps_every_event (#1280); the shared
///     fact starts a Guid stream only, so the string-identity case stays here.
/// </summary>
[Collection("integration")]
public class stream_compacting_safety_tests : IntegrationContext
{
    public stream_compacting_safety_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly object[] TheDeletedStream =
        [new ItemCreated("Doomed"), new ItemUpdated("Still doomed"), new ItemUpdated("Very doomed"), new ItemDeleted()];

    [Fact]
    public async Task a_string_stream_folding_to_null_keeps_every_event()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "compact_null_string";
            opts.Events.StreamIdentity = StreamIdentity.AsString;
        });

        var streamKey = Guid.NewGuid().ToString();
        theSession.Events.StartStream<DeletableAggregate>(streamKey, TheDeletedStream);
        await theSession.SaveChangesAsync(Ct);

        await using var compacting = theStore.LightweightSession();
        await compacting.Events.CompactStreamAsync<DeletableAggregate>(streamKey);
        await compacting.SaveChangesAsync(Ct);

        await using var query = theStore.QuerySession();
        var events = await query.Events.FetchStreamAsync(streamKey, token: Ct);
        events.Select(x => x.Data.GetType())
            .ShouldBe([typeof(ItemCreated), typeof(ItemUpdated), typeof(ItemUpdated), typeof(ItemDeleted)]);
    }

}
