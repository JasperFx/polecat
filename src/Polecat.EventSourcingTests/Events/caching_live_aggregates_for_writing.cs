using JasperFx.Events;
using JasperFx.Events.Fetching;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     polecat#1035 (port of marten#5225): <c>CacheAggregatesForWriting&lt;T&gt;()</c> for an aggregate with no
///     registered projection, built Live on every fetch. The cache is only ever a baseline: the stream version
///     and every event after the cached version are read from the database on every fetch, so a stale or wrong
///     entry costs a bigger read and never a wrong aggregate. The facts marked as the fix are the cases where
///     the entry is not a baseline at all and has to be dropped: an archived stream, a stream that was deleted,
///     an entry at version zero, and a slower session's write-back landing after a newer one.
/// </summary>
public class caching_live_aggregates_for_writing : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly RecordingWriteCache theCache = new();

    private async Task UseCachedLiveAggregatesAsync(Action<StoreOptions>? more = null)
    {
        // No projection for Vault, so it is built Live
        ConfigureStore(opts =>
        {
            opts.Events.AggregateWriteCaching.Cache = theCache;
            opts.Events.CacheAggregatesForWriting<Vault>();
            more?.Invoke(opts);
        });

        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
    }

    private AggregateCacheKey KeyFor(Guid streamId, string? tenantId = null)
        => new(typeof(Vault), theStore.Database.Identifier, tenantId ?? theStore.Options.Tenancy!.DefaultTenantId,
            streamId);

    private async Task<Guid> StartAsync(params int[] amounts)
    {
        var streamId = Guid.NewGuid();
        await StartAsync(streamId, amounts);
        return streamId;
    }

    private async Task StartAsync(Guid streamId, params int[] amounts)
    {
        await using var session = theStore.LightweightSession();
        session.Events.StartStream<Vault>(streamId,
            [new VaultOpened("Hilda"), .. amounts.Select(x => (object)new CoinsAdded(x))]);
        await session.SaveChangesAsync(Ct);
    }

    private async Task AppendAsync(Guid streamId, params int[] amounts)
    {
        await using var session = theStore.LightweightSession();
        session.Events.Append(streamId, amounts.Select(x => (object)new CoinsAdded(x)).ToArray());
        await session.SaveChangesAsync(Ct);
    }

    /// <summary>A hop: fetch, append one event, commit. The commit writes the aggregate back.</summary>
    private async Task HopAsync(Guid streamId, int amount = 1)
    {
        await using var session = theStore.LightweightSession();
        var stream = await session.Events.FetchForWriting<Vault>(streamId, Ct);
        stream.AppendOne(new CoinsAdded(amount));
        await session.SaveChangesAsync(Ct);
    }

    /// <summary>
    ///     The fix. A fetch of a stream that isn't there used to leave the entry alone, so a tombstoned
    ///     stream's aggregate outlived it and became the baseline of the next stream with that id once that
    ///     one got past its version: the new stream's fetch came back with the old one's state.
    /// </summary>
    [Fact]
    public async Task a_new_stream_with_a_tombstoned_streams_id_does_not_start_from_its_entry()
    {
        await UseCachedLiveAggregatesAsync();
        var streamId = await StartAsync(500, 500);
        await HopAsync(streamId); // the entry: 1000 coins at version 3

        await using (var tombstone = theStore.LightweightSession())
        {
            tombstone.Events.TombstoneStream(streamId);
            await tombstone.SaveChangesAsync(Ct);
        }

        // Something checks whether the stream is there before starting it again
        await using (var check = theStore.LightweightSession())
        {
            var missing = await check.Events.FetchForWriting<Vault>(streamId, Ct);
            missing.Aggregate.ShouldBeNull();
        }

        await StartAsync(streamId, 1, 1, 1, 1);

        await using var session = theStore.LightweightSession();
        var stream = await session.Events.FetchForWriting<Vault>(streamId, Ct);

        stream.StartingVersion.ShouldBe(5);
        stream.Aggregate!.Coins.ShouldBe(4);
    }

    [Fact]
    public async Task fetch_many_for_writing_drops_the_entry_of_a_stream_that_is_not_there()
    {
        await UseCachedLiveAggregatesAsync();
        var gone = Guid.NewGuid();
        theCache.Seed(KeyFor(gone), new Vault { Id = gone, Owner = "Hilda", Coins = 1000 }, 3);

        await using (var session = theStore.LightweightSession())
        {
            var streams = await session.Events.FetchManyForWriting<Vault>([gone], Ct);
            streams[0].Aggregate.ShouldBeNull();
        }

        theCache.Keys.ShouldBeEmpty();
    }

    /// <summary>
    ///     The fix. An entry at version zero describes no event, and starting from it folds the whole stream
    ///     onto whatever instance it is.
    /// </summary>
    [Fact]
    public async Task an_entry_at_version_zero_is_not_a_baseline()
    {
        await UseCachedLiveAggregatesAsync();
        var streamId = await StartAsync(1, 1);
        theCache.Seed(KeyFor(streamId), new Vault { Id = streamId, Owner = "Hilda", Coins = 1000 }, 0);

        await using var session = theStore.LightweightSession();
        var stream = await session.Events.FetchForWriting<Vault>(streamId, Ct);

        stream.Aggregate!.Coins.ShouldBe(2);
    }

    /// <summary>
    ///     The fix. Commits finish in whatever order they finish, so a session that read the stream at an older
    ///     version can write back after one that published a newer entry, and replaced it with its own.
    /// </summary>
    [Fact]
    public async Task a_slower_session_does_not_replace_a_newer_entry()
    {
        await UseCachedLiveAggregatesAsync();
        var streamId = await StartAsync(1, 1);

        await using var slow = theStore.LightweightSession();
        var stream = await slow.Events.FetchForWriting<Vault>(streamId, Ct);
        stream.AppendOne(new CoinsAdded(1));

        // A newer writer publishes before the slow one finishes
        var newer = new Vault { Id = streamId, Owner = "Hilda", Coins = 3 };
        theCache.Seed(KeyFor(streamId), newer, 4);

        await slow.SaveChangesAsync(Ct);

        theCache.TryPeek(KeyFor(streamId), out var aggregate, out var version).ShouldBeTrue();
        version.ShouldBe(4);
        aggregate.ShouldBeSameAs(newer);
    }

    /// <summary>
    ///     The fix. The write-back runs after the commit, so a cache that throws there must not turn a commit
    ///     that happened into a save that reports failure and gets retried.
    /// </summary>
    [Fact]
    public async Task a_cache_that_fails_after_the_commit_does_not_fail_the_save()
    {
        await UseCachedLiveAggregatesAsync();
        var streamId = await StartAsync(1, 1);
        theCache.FailStores = true;

        await HopAsync(streamId);

        await using var query = theStore.QuerySession();
        (await query.Events.FetchStreamAsync(streamId, token: Ct)).Count.ShouldBe(4);
    }

    /// <summary>
    ///     marten#5799 / polecat#1049 for a Live aggregate: an append committed between the version read and the
    ///     events read is in the aggregate, so the fetch answers with its version, the commit isn't refused
    ///     against an event the aggregate already holds, and the entry written back is labelled with it.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task an_append_between_the_two_reads_is_the_version_the_fetch_answers_with(bool warm)
    {
        await UseCachedLiveAggregatesAsync();
        var streamId = await StartAsync(1, 1);
        if (warm) await HopAsync(streamId);
        var versionBefore = warm ? 4 : 3;
        var coinsBefore = warm ? 3 : 2;

        await using var session = theStore.LightweightSession();
        var pause = PauseBeforeTheEventsRead.Attach(session, () => AppendAsync(streamId, 10));

        var stream = await session.Events.FetchForWriting<Vault>(streamId, Ct);

        pause.Paused.ShouldBe(1);
        stream.StartingVersion.ShouldBe(versionBefore + 1);
        stream.Aggregate!.Coins.ShouldBe(coinsBefore + 10);

        stream.AppendOne(new CoinsAdded(100));
        await session.SaveChangesAsync(Ct);

        theCache.Stores[^1].Version.ShouldBe(versionBefore + 1);

        await using var next = theStore.LightweightSession();
        var again = await next.Events.FetchForWriting<Vault>(streamId, Ct);
        again.Aggregate!.Coins.ShouldBe(coinsBefore + 110);
    }

}
