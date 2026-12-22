using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using Polecat.Events;
using Polecat.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     #1217: the first fetch by an owned natural key registers an Inline projection for an aggregate that has none
///     (#1131), while the store is in use.
/// </summary>
/// <remarks>
///     <para>
///         The registration used to append to JasperFx's <c>ProjectionGraph.All</c>, a plain <c>List</c> that the
///         aggregate lookups, the natural-key definitions and the inline projection build all enumerate without a
///         lock, so a concurrent read threw "Collection was modified". It then reset the cached inline projection set
///         to null, and a save building that set at the same time from the list as it was before the add could
///         assign it over the reset. The auto-registered projection and its <c>NaturalKeyProjection</c> were then
///         missing for good, and its lookup table was never written again.
///     </para>
///     <para>
///         The in-memory tests below reach the registration through <c>NaturalKeyPlanFor</c>, the step every fetch by
///         key takes before any I/O, so that each trial is a new store and costs no round trip. The last one is the
///         same race through sessions and commits against SQL Server.
///     </para>
/// </remarks>
public class natural_key_auto_registration_races : OneOffConfigurationsContext
{
    private const int Trials = 60;
    private const int Readers = 8;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static DocumentStore buildStore()
    {
        return DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson; // the SQL Server 2022 edge leg has no json type
            opts.DatabaseSchemaName = "nk_registration_races";

            // Enough registered projections that reading them all takes long enough to overlap the registration
            opts.Projections.Snapshot<NkRacePadding1>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding2>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding3>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding4>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding5>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding6>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding7>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding8>(SnapshotLifecycle.Inline);
        });
    }

    private static void registerByFirstFetch(DocumentStore store)
    {
        var session = store.QuerySession();
        ((QueryEventStore)session.Events).NaturalKeyPlanFor<NkSkuProduct, NkSku>().ShouldNotBeNull();
        session.DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    private static bool isRegistered(DocumentStore store) =>
        store.Options.Projections.TryFindAggregate(typeof(NkSkuProduct), out IAggregateProjection? _);

    [Fact]
    public async Task the_first_fetch_by_key_does_not_break_concurrent_reads_of_the_projections()
    {
        for (var trial = 0; trial < Trials; trial++)
        {
            await using var store = buildStore();
            using var barrier = new Barrier(Readers + 1);

            var registration = Task.Run(() =>
            {
                barrier.SignalAndWait(Ct);
                registerByFirstFetch(store);
            }, Ct);

            // The hot-path reads of the registered projections: fetches finding their aggregate's projection, the
            // natural-key definitions every archive and tombstone reads, the published types, and saves building
            // the inline projection set
            var readers = Enumerable.Range(0, Readers).Select(_ => Task.Run(() =>
            {
                barrier.SignalAndWait(Ct);

                var after = 0;
                while (after < 50)
                {
                    store.Options.Projections.TryFindAggregate(typeof(NkRacePadding8), out IAggregateProjection? _).ShouldBeTrue();
                    store.Options.Projections.AllAggregateProjections().Count().ShouldBeGreaterThanOrEqualTo(8);
                    store.Events.NaturalKeyDefinitions().ToList();
                    store.Options.Projections.AllPublishedTypes().ToList();
                    store.Options.Projections.BuildInlineProjections();

                    if (isRegistered(store)) after++;
                }
            }, Ct)).ToArray();

            await Task.WhenAll(readers.Append(registration));

            isRegistered(store).ShouldBeTrue($"trial {trial}");
            store.Events.NaturalKeyDefinitions().Select(x => x.AggregateType).ShouldContain(typeof(NkSkuProduct));
        }
    }

    /// <remarks>
    ///     The stale build has to start before the registration's add and finish after its reset, so each save waits
    ///     for a different fraction of how long a registration takes before it builds, and the fractions shift from
    ///     trial to trial. Across the trials the saves' builds sweep the whole registration.
    /// </remarks>
    [Fact]
    public async Task the_auto_registered_projection_survives_concurrent_first_commits()
    {
        var registrationTime = await timeOneRegistrationAsync();

        for (var trial = 0; trial < Trials; trial++)
        {
            await using var store = buildStore();
            using var barrier = new Barrier(Readers + 1);

            var registration = Task.Run(() =>
            {
                barrier.SignalAndWait(Ct);
                registerByFirstFetch(store);
            }, Ct);

            // A store's first saves, building the inline projection set while the first fetch by key registers one
            var commits = Enumerable.Range(0, Readers).Select(reader => Task.Run(() =>
            {
                var fraction = (reader + (double)trial / Trials) / Readers;
                var delay = TimeSpan.FromTicks((long)(registrationTime.Ticks * 1.2 * fraction));

                barrier.SignalAndWait(Ct);
                spinFor(delay);

                for (var i = 0; i < 20; i++)
                {
                    store.Options.Projections.BuildInlineProjections();
                }
            }, Ct)).ToArray();

            await Task.WhenAll(commits.Append(registration));

            // Every save from now on runs the auto-registered projection and keeps its lookup
            var inline = store.Options.Projections.BuildInlineProjections();
            inline.OfType<NaturalKeyProjection>().Count().ShouldBe(1, $"trial {trial}");
            inline.Length.ShouldBe(8 + 2, $"trial {trial}");
        }
    }

    private static async Task<TimeSpan> timeOneRegistrationAsync()
    {
        // Warm first: the first registration in the process pays for reflection and JIT
        for (var i = 0; i < 3; i++)
        {
            await using var warm = buildStore();
            registerByFirstFetch(warm);
        }

        await using var store = buildStore();
        var watch = System.Diagnostics.Stopwatch.StartNew();
        registerByFirstFetch(store);
        return watch.Elapsed;
    }

    private static void spinFor(TimeSpan delay)
    {
        var watch = System.Diagnostics.Stopwatch.StartNew();
        while (watch.Elapsed < delay)
        {
            Thread.SpinWait(10);
        }
    }

    [Fact]
    public async Task concurrent_first_fetches_by_key_register_one_projection()
    {
        for (var trial = 0; trial < Trials; trial++)
        {
            await using var store = buildStore();
            using var barrier = new Barrier(Readers);

            await Task.WhenAll(Enumerable.Range(0, Readers).Select(_ => Task.Run(() =>
            {
                barrier.SignalAndWait(Ct);
                registerByFirstFetch(store);
            }, Ct)));

            store.Options.Projections.BuildInlineProjections().OfType<NaturalKeyProjection>().Count().ShouldBe(1);
            store.Options.Projections.AllIncludingRegisteredAfterBuild()
                .OfType<IAggregateProjection>()
                .Count(x => x.AggregateType == typeof(NkSkuProduct))
                .ShouldBe(1);
        }
    }

    /// <remarks>
    ///     The same race end to end: sessions fetch by key for the first time while other sessions commit events, and
    ///     every key written afterwards can be fetched by.
    /// </remarks>
    [Fact]
    public async Task keys_are_kept_after_first_fetches_race_concurrent_commits()
    {
        ConfigureStore(opts =>
        {
            opts.Projections.Snapshot<NkRacePadding1>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<NkRacePadding2>(SnapshotLifecycle.Inline);
        });
        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        const int fetchers = 4;
        const int committers = 4;
        using var barrier = new Barrier(fetchers + committers);

        var skus = Enumerable.Range(0, fetchers).Select(i => new NkSku($"SKU-RACE-{i}-{Guid.NewGuid():N}")).ToArray();

        var fetches = skus.Select(sku => Task.Run(async () =>
        {
            barrier.SignalAndWait(Ct);

            await using var session = theStore.LightweightSession();
            var stream = await session.Events.FetchForWriting<NkSkuProduct, NkSku>(sku, Ct);
            stream.Aggregate.ShouldBeNull();
            stream.AppendOne(new NkSkuListed(sku, "Raced"));
            await session.SaveChangesAsync(Ct);
        }, Ct));

        var commits = Enumerable.Range(0, committers).Select(_ => Task.Run(async () =>
        {
            barrier.SignalAndWait(Ct);

            for (var i = 0; i < 3; i++)
            {
                await using var session = theStore.LightweightSession();
                session.Events.StartStream<NkRacePadding1>(Guid.NewGuid(), new NkRaceTicked());
                await session.SaveChangesAsync(Ct);
            }
        }, Ct));

        await Task.WhenAll(fetches.Concat(commits));

        // And a key first written after the race, by a session that never fetched by key
        var later = new NkSku($"SKU-LATER-{Guid.NewGuid():N}");
        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream<NkSkuProduct>(Guid.NewGuid(), new NkSkuListed(later, "Later"));
            await session.SaveChangesAsync(Ct);
        }

        await using var query = theStore.LightweightSession();
        foreach (var sku in skus.Append(later))
        {
            (await query.Events.FetchLatest<NkSkuProduct, NkSku>(sku, Ct)).ShouldNotBeNull(sku.Value);
        }
    }

    /// <summary>
    ///     #1254 (port of marten#6404): the interleaving the races above could only hit by chance. The registering
    ///     fetch is held at the point where its projection is published but the event store schema check is not
    ///     forgotten yet, and a second first fetch runs right then. It finds the projection, so it doesn't register
    ///     one, and it must not query the natural key lookup table before that table exists: it has to wait for the
    ///     registration to finish. Without the wait it fails with "Invalid object name" on pc_natural_key_*.
    /// </summary>
    [Fact]
    public async Task a_fetch_that_finds_a_registration_in_flight_waits_for_its_table()
    {
        await using var store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson; // the SQL Server 2022 edge leg has no json type
            opts.DatabaseSchemaName = "nk_registration_in_flight";
        });

        // A cold schema, so the lookup table is created by this test's fetches and no earlier run's
        await store.Advanced.Clean.CompletelyRemoveAllAsync(Ct);

        // The event store schema check is now cached as done, before the lookup table is part of it
        await using (var session = store.LightweightSession())
        {
            session.Events.StartStream(Guid.NewGuid(), new NkRaceTicked());
            await session.SaveChangesAsync(Ct);
        }

        // Opened before the registration, as a session already in use when it happens would be
        await using var secondSession = store.LightweightSession();

        Task<NkSkuProduct?>? second = null;
        var secondFinishedWhileHeld = false;

        store.Options.Projections.AfterRuntimeRegistrationForTesting = type =>
        {
            if (type != typeof(NkSkuProduct) || second != null) return;

            second = Task.Run(async () =>
                (await secondSession.Events.FetchForWriting<NkSkuProduct, NkSku>(new NkSku("second"), Ct))
                    .Aggregate, Ct);

            // Without the fix the second fetch runs straight through to its query and fails while this one is held.
            // With it, the second fetch waits on this registration, so it can't finish here; give it ample time.
            try
            {
                secondFinishedWhileHeld = second.Wait(TimeSpan.FromSeconds(2), Ct);
            }
            catch (AggregateException)
            {
                // Finished, by failing: awaited below so the failure is the one the test reports
                secondFinishedWhileHeld = true;
            }
        };

        try
        {
            await using (var first = store.LightweightSession())
            {
                (await first.Events.FetchForWriting<NkSkuProduct, NkSku>(new NkSku("first"), Ct)).Aggregate
                    .ShouldBeNull();
            }

            second.ShouldNotBeNull();
            (await second).ShouldBeNull();
            secondFinishedWhileHeld.ShouldBeFalse("the second fetch should have waited for the registration in flight");
        }
        finally
        {
            store.Options.Projections.AfterRuntimeRegistrationForTesting = null;
        }
    }
}

public record NkRaceTicked;

public partial class NkRacePadding1
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}

public partial class NkRacePadding2
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}

public partial class NkRacePadding3
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}

public partial class NkRacePadding4
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}

public partial class NkRacePadding5
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}

public partial class NkRacePadding6
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}

public partial class NkRacePadding7
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}

public partial class NkRacePadding8
{
    public Guid Id { get; set; }
    public int Count { get; set; }
    public void Apply(NkRaceTicked _) => Count++;
}
