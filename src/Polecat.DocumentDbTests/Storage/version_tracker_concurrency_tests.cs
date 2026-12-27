using System.Collections.Concurrent;
using System.Reflection;
using Polecat.Internal;
using Polecat.TestUtils;
using Weasel.Storage;

namespace Polecat.Tests.Storage;

/// <summary>
///     #1279 item 2: a session's <see cref="IVersionTracker" /> is reached from more than one thread at once when the
///     daemon fans a projection's slices out onto one session, and the closed-shape storages call
///     <c>ForType</c> / <c>RevisionsFor</c> while constructing an operation, on the caller's thread. Polecat's own
///     tracker took no lock, so two threads adding a document type to the outer dictionary at once could lose one of
///     them silently, and the next caller got a fresh, empty dictionary: a version the concurrency check needed was
///     gone. The lazy <c>??=</c> that built the tracker had the same race one level up, handing two callers two
///     trackers. Polecat now uses Weasel's locked <see cref="StorageVersionTracker" />, built once per session.
/// </summary>
/// <remarks>
///     No database: a session is created but never opens a connection. Both facts are probabilistic by nature, so
///     each repeats the race many times; against the unlocked tracker they fail within a few iterations.
/// </remarks>
public class version_tracker_concurrency_tests
{
    private const int Threads = 8;
    private const int TypesPerThread = 24;

    // Distinct document types to key the tracker on: ForType<TDoc, TId> keys by typeof(TDoc) alone and TDoc is
    // unconstrained, so any closed type serves.
    private static readonly Type[] DocumentTypes = typeof(object).Assembly.GetExportedTypes()
        .Where(t => t is { IsClass: true, IsAbstract: false, IsGenericTypeDefinition: false, IsByRefLike: false })
        .OrderBy(t => t.FullName, StringComparer.Ordinal)
        .Take(Threads * TypesPerThread)
        .ToArray();

    private static readonly MethodInfo ForType = typeof(IVersionTracker).GetMethod(nameof(IVersionTracker.ForType))!;
    private static readonly MethodInfo RevisionsFor =
        typeof(IVersionTracker).GetMethod(nameof(IVersionTracker.RevisionsFor))!;

    private static DocumentStore CreateStore() => DocumentStore.For(opts =>
    {
        opts.ConnectionString = ConnectionSource.ConnectionString;
        opts.DatabaseSchemaName = "version_tracker_race";
    });

    [Fact]
    public async Task concurrent_first_use_of_many_document_types_loses_none_of_them()
    {
        DocumentTypes.Length.ShouldBe(Threads * TypesPerThread);
        using var store = CreateStore();

        for (var iteration = 0; iteration < 200; iteration++)
        {
            await using var session = store.LightweightSession();
            var tracker = ((IStorageSession)session).Versions;

            var versions = new ConcurrentDictionary<Type, object>();
            var revisions = new ConcurrentDictionary<Type, object>();
            using var start = new Barrier(Threads);

            var workers = Enumerable.Range(0, Threads).Select(thread => Task.Factory.StartNew(() =>
            {
                start.SignalAndWait(TestContext.Current.CancellationToken);
                foreach (var type in DocumentTypes.Skip(thread * TypesPerThread).Take(TypesPerThread))
                {
                    versions[type] = ForType.MakeGenericMethod(type, typeof(Guid)).Invoke(tracker, null)!;
                    revisions[type] = RevisionsFor.MakeGenericMethod(type, typeof(Guid)).Invoke(tracker, null)!;
                }
            }, TestContext.Current.CancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();

            await Task.WhenAll(workers);

            // A type whose dictionary was lost to a concurrent insert gets a fresh one here
            foreach (var type in DocumentTypes)
            {
                ForType.MakeGenericMethod(type, typeof(Guid)).Invoke(tracker, null)
                    .ShouldBeSameAs(versions[type], $"the versions of {type.Name} were lost on iteration {iteration}");
                RevisionsFor.MakeGenericMethod(type, typeof(Guid)).Invoke(tracker, null)
                    .ShouldBeSameAs(revisions[type], $"the revisions of {type.Name} were lost on iteration {iteration}");
            }
        }
    }

    [Fact]
    public async Task concurrent_first_access_hands_every_caller_the_same_tracker()
    {
        using var store = CreateStore();

        for (var iteration = 0; iteration < 500; iteration++)
        {
            await using var session = store.LightweightSession();
            var seam = (IStorageSession)session;

            // A conjoined tenant scope keeps a tracker of its own, built lazily the same way
            var scoped = new TenantScopedStorageSession(seam, "other", shareIdentityState: false);

            (await sameTrackerForEveryCaller(() => seam.Versions))
                .ShouldBeTrue($"the session built two trackers on iteration {iteration}");
            (await sameTrackerForEveryCaller(() => scoped.Versions))
                .ShouldBeTrue($"the tenant scope built two trackers on iteration {iteration}");
        }
    }

    private static async Task<bool> sameTrackerForEveryCaller(Func<IVersionTracker> versions)
    {
        var seen = new IVersionTracker[Threads];
        using var start = new Barrier(Threads);

        var workers = Enumerable.Range(0, Threads).Select(thread => Task.Factory.StartNew(() =>
        {
            start.SignalAndWait(TestContext.Current.CancellationToken);
            seen[thread] = versions();
        }, TestContext.Current.CancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();

        await Task.WhenAll(workers);

        return seen.All(x => ReferenceEquals(x, seen[0])) && ReferenceEquals(versions(), seen[0]);
    }
}
