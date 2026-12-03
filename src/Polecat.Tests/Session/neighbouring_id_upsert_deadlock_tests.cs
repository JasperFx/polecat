using Microsoft.Data.SqlClient;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Session;

/// <summary>
///     #1172. Several sessions each save a batch of NEW documents whose ids are distinct but land in the
///     same stretch of the primary key, the shape a <c>"{traceId}:{spanId}"</c> id makes. Every
///     unguarded write is a <c>MERGE ... WITH (HOLDLOCK)</c>, and for a key that is not there yet
///     <c>HOLDLOCK</c> locks the gap up to the next key, until the transaction commits. Written in queue
///     order, two sessions each hold a gap the other needs next: SQL Server error 1205.
/// </summary>
/// <remarks>
///     <para>
///         Measured on SQL Server 2025 before the fix: 35 to 42 of the 48 saves in each case were the
///         deadlock victim, run alone. With the writes sent in id order, 2 of 960 over ten runs alone, and
///         up to 8 of 48 inside a full parallel run of this project, where every save is slower and holds
///         its gap locks longer. The bound below sits between the two with room on both sides, because the
///         residue is real and cannot be ordered away: the lock a missing key takes is on the NEXT existing key, and another session's
///         uncommitted insert can become that key between two of this session's writes. Taking
///         <c>UPDLOCK</c> as well, which the issue proposed, measured the same as without it: a
///         <c>MERGE</c> already reads its target under an update lock, so the lock is <c>RangeS-U</c>
///         either way.
///     </para>
///     <para>
///         The resilience pipeline is emptied so every deadlock is counted where it happens. A save is
///         not replayed after one by default anyway, because a 1205 ends the transaction.
///     </para>
/// </remarks>
[Collection("integration")]
public class neighbouring_id_upsert_deadlock_tests : IntegrationContext
{
    private const int DeadlockVictim = 1205;
    private const int Writers = 8;
    private const int Rounds = 6;
    private const int BatchSize = 200;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public neighbouring_id_upsert_deadlock_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "neighbour_deadlock";
            opts.ConfigurePolly(_ => { });
            opts.Schema.For<NeighbourHop>();
        });

        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
    }

    public static TheoryData<string> Writes => ["Store", "Insert"];

    [Theory]
    [MemberData(nameof(Writes))]
    public async Task concurrent_batches_of_neighbouring_new_ids_do_not_deadlock(string write)
    {
        // A handful of shared prefixes, so every writer's ids interleave with every other writer's.
        var prefixes = Enumerable.Range(0, 20).Select(_ => Guid.NewGuid().ToString("N")).ToArray();

        var deadlocks = 0;
        var failures = new List<Exception>();

        await Parallel.ForEachAsync(Enumerable.Range(0, Writers),
            new ParallelOptions { MaxDegreeOfParallelism = Writers, CancellationToken = Ct },
            async (_, ct) =>
            {
                for (var round = 0; round < Rounds; round++)
                {
                    await using var session = theStore.LightweightSession();

                    // Queued in arrival order, which is no particular order.
                    foreach (var i in Enumerable.Range(0, BatchSize).OrderBy(_ => Random.Shared.Next()))
                    {
                        var hop = new NeighbourHop
                        {
                            Id = $"{prefixes[i % prefixes.Length]}:{Guid.NewGuid():N}", Round = round
                        };

                        if (write == "Insert") session.Insert(hop);
                        else session.Store(hop);
                    }

                    try
                    {
                        await session.SaveChangesAsync(ct);
                    }
                    catch (Exception e) when (IsDeadlock(e))
                    {
                        Interlocked.Increment(ref deadlocks);
                    }
                    catch (Exception e)
                    {
                        lock (failures) failures.Add(e);
                    }
                }
            });

        failures.ShouldBeEmpty();
        deadlocks.ShouldBeLessThan(Writers * Rounds / 2,
            $"{deadlocks} of {Writers * Rounds} saves were chosen as a deadlock victim");

        // A save that lost a deadlock lost its whole batch, and nothing else may be missing.
        await using var query = theStore.QuerySession();
        (await query.Query<NeighbourHop>().CountAsync(Ct)).ShouldBe((Writers * Rounds - deadlocks) * BatchSize);
    }

    private static bool IsDeadlock(Exception e)
    {
        for (var current = e; current is not null; current = current.InnerException)
        {
            if (current is SqlException { Number: DeadlockVictim }) return true;
        }

        return false;
    }
}

public class NeighbourHop
{
    public string Id { get; set; } = string.Empty;
    public int Round { get; set; }
}
