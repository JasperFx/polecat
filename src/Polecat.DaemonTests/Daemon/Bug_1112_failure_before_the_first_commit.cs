using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Polecat.Internal.Operations;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Daemon;

public record EarlyPauseWeighed(bool Poison);

public partial class EarlyPauseWeighIn
{
    // Static because the daemon builds the aggregate itself. Only Bug_1112_failure_before_the_first_commit flips it,
    // and the tests of one class never run in parallel.
    public static volatile bool PoisonFails = true;

    public Guid Id { get; set; }
    public int Count { get; set; }

    public void Apply(EarlyPauseWeighed e)
    {
        if (e.Poison && PoisonFails) throw new InvalidOperationException("Can't weigh this one");
        Count++;
    }
}

/// <summary>
///     #1112, the port of marten#6127 (and fisher#660): a shard that fails before its first commit has no progression
///     row, so its failure was written nowhere. It now gets a row at the position it started from, which leaves where
///     it starts next time alone.
/// </summary>
/// <remarks>
///     #1280: the failure-row facts (no row, the floor, no failure, a committed position, writing it twice, the
///     parking cap on a first batch, and both from-present subscriptions) are ExtendedProgressionCompliance's. What
///     stays here pins what the shared facts don't: the raw columns a first commit clears, the exception type and
///     message of a first commit over another daemon's row, and the same refusal with extended tracking off.
/// </remarks>
public class Bug_1112_failure_before_the_first_commit : OneOffConfigurationsContext
{
    private const string TheShard = "EarlyPauseWeighIn:All";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public Bug_1112_failure_before_the_first_commit()
    {
        EarlyPauseWeighIn.PoisonFails = true;
    }

    public override async ValueTask DisposeAsync()
    {
        EarlyPauseWeighIn.PoisonFails = true;
        await base.DisposeAsync();
    }

    private async Task buildStorageAsync(Action<StoreOptions>? alter = null, bool withTheSnapshot = true)
    {
        ConfigureStore(opts =>
        {
            opts.Events.EnableExtendedProgressionTracking = true;
            if (withTheSnapshot) opts.Projections.Snapshot<EarlyPauseWeighIn>(SnapshotLifecycle.Async);
            alter?.Invoke(opts);
        });

        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
    }

    private static ShardState paused(string shard, long sequence, ShardFailureCategory category)
    {
        var failure = new ShardFailure
        {
            Category = category,
            ExceptionType = "JasperFx.Events.Daemon.ParkedLimitReachedException",
            RootExceptionType = "JasperFx.Events.Daemon.ParkedLimitReachedException",
            Message = "Paused instead of parking",
            Detail = "JasperFx.Events.Daemon.ParkedLimitReachedException: Paused instead of parking",
            OccurredAt = DateTimeOffset.UtcNow,
            Event = new EventFailureDetails { Sequence = 2, EventTypeName = "early_pause_weighed" }
        };

        return new ShardState(shard, sequence)
        {
            Action = ShardAction.Paused,
            AgentStatus = "Paused",
            PauseReason = failure.Detail,
            Failure = failure,
            LastHeartbeat = DateTimeOffset.UtcNow
        };
    }

    // The first commit of a shard that starts at 0, exactly as the daemon's projection batch writes it
    private async Task commitFromZeroAsync(long ceiling) => await executeAsync(
        theDatabase.Events.ProjectionBatchProgressOperation(TheShard, floor: 0, ceiling));

    private async Task executeAsync(RecordProgressionOperation op)
    {
        await using var conn = await OpenConnectionAsync();
        await using var batch = new SqlBatch(conn);
        var builder = new Weasel.SqlServer.BatchBuilder(batch);
        op.ConfigureCommand(builder);
        builder.Compile();

        try
        {
            await using var reader = await batch.ExecuteReaderAsync(Ct);
            await op.PostprocessAsync(reader, new List<Exception>(), Ct);
        }
        // As a session does with an operation's errors
        catch (Exception e) when (op.TryTransform(e, out var transformed))
        {
            throw transformed!;
        }
    }

    private async Task<ShardState?> progressionAsync(string shard)
        => (await theDatabase.AllProjectionProgress(Ct)).SingleOrDefault(x => x.ShardName == shard);

    // AllProjectionProgress does not read pause_reason back into a failure, so the row is read as it is stored
    private async Task<(long Sequence, string? PauseReason, string? Category, long? EventSequence, string? EventType)?>
        rowAsync(string shard)
    {
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            SELECT last_seq_id, pause_reason, failure_category, failure_event_sequence, failure_event_type
            FROM {theDatabase.Events.ProgressionTableName} WHERE name = @name
            """;
        cmd.Parameters.AddWithValue("@name", shard);

        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        if (!await reader.ReadAsync(Ct)) return null;

        return (reader.GetInt64(0),
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetInt64(3),
            reader.IsDBNull(4) ? null : reader.GetString(4));
    }

    [Fact]
    public async Task the_first_commit_takes_over_the_failure_row_at_zero_and_clears_the_failure()
    {
        await buildStorageAsync();
        await theDatabase.WriteExtendedProgressionAsync(paused(TheShard, 0, ShardFailureCategory.ApplyEvent), Ct);
        (await rowAsync(TheShard)).ShouldNotBeNull().Category.ShouldBe(nameof(ShardFailureCategory.ApplyEvent));

        // Polecat's first commit is a MERGE, so a row already at 0 is matched rather than collided with
        await commitFromZeroAsync(12);

        var row = (await rowAsync(TheShard)).ShouldNotBeNull();
        row.Sequence.ShouldBe(12);
        row.PauseReason.ShouldBeNull();
        row.Category.ShouldBeNull();
        row.EventSequence.ShouldBeNull();
        row.EventType.ShouldBeNull();

        (await progressionAsync(TheShard)).ShouldNotBeNull().Failure.ShouldBeNull();
    }

    // #1118: the port of Marten's test of the same name. The MERGE used to write over the row, which ended at 20.
    [Fact]
    public async Task a_first_commit_still_fails_on_a_row_another_daemon_committed()
    {
        await buildStorageAsync();
        await commitFromZeroAsync(12);

        var ex = await Should.ThrowAsync<ProgressionProgressOutOfOrderException>(() => commitFromZeroAsync(20));
        ex.Message.ShouldContain(TheShard);

        (await progressionAsync(TheShard)).ShouldNotBeNull().Sequence.ShouldBe(12);
    }

    [Fact]
    public async Task a_first_commit_still_fails_on_a_row_another_daemon_committed_without_extended_tracking()
    {
        await buildStorageAsync(opts => opts.Events.EnableExtendedProgressionTracking = false);
        await commitFromZeroAsync(12);

        await Should.ThrowAsync<ProgressionProgressOutOfOrderException>(() => commitFromZeroAsync(20));

        (await progressionAsync(TheShard)).ShouldNotBeNull().Sequence.ShouldBe(12);
    }
}
