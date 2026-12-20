using JasperFx;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Polecat.Events.Daemon;
using Polecat.Events.Schema;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Daemon;

public record LateArchiveStarted;

public record LateArchiveTicked(int Number);

/// <summary>
///     marten#6114 follow-up: archiving a stream does not hide its events from late event recovery while an open skip
///     still covers them, with or without archived-stream partitioning. The probe reads <c>pc_events</c> with no
///     archive filter, and this pins that.
/// </summary>
public class late_event_recovery_and_archived_streams : OneOffConfigurationsContext
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task an_archived_stream_inside_an_open_skip_is_still_recorded_as_late(bool partitioned)
    {
        var token = TestContext.Current.CancellationToken;

        ConfigureStore(opts =>
        {
            opts.EventGraph.UseArchivedStreamPartitioning = partitioned;
            opts.Projections.EnableLateEventDetection = true;
        });
        await theStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: token);

        var streamId = Guid.NewGuid();
        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream(streamId, new LateArchiveStarted(), new LateArchiveTicked(1),
                new LateArchiveTicked(2));
            await session.SaveChangesAsync(token);
        }

        var events = theStore.Options.EventGraph;

        // An open skip whose one gap covers the stream's three events, as if they committed after it was taken
        await using (var conn = new SqlConnection(ConnectionSource.ConnectionString))
        {
            await conn.OpenAsync(token);

            await using var bounds = conn.CreateCommand();
            bounds.CommandText = $"SELECT MIN(seq_id), MAX(seq_id) FROM {events.EventsTableName}";
            long low, high;
            await using (var reader = await bounds.ExecuteReaderAsync(token))
            {
                await reader.ReadAsync(token);
                low = reader.GetInt64(0);
                high = reader.GetInt64(1);
            }

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                INSERT INTO {events.HighWaterSkipsTableName} (ending_sequence, tenant_id, starting_sequence, reason, gaps)
                VALUES (@ending, '{HighWaterSkipsTable.GlobalTenant}', @starting, 'LiveTransaction', @gaps)
                """;
            cmd.Parameters.AddWithValue("@ending", high + 10);
            cmd.Parameters.AddWithValue("@starting", low - 1);
            cmd.Parameters.AddWithValue("@gaps", $"[[{low},{high}]]");
            await cmd.ExecuteNonQueryAsync(token);
        }

        await using (var session = theStore.LightweightSession())
        {
            session.Events.ArchiveStream(streamId);
            await session.SaveChangesAsync(token);
        }

        await new LateEventRecovery(theStore, theStore.Database, NullLogger.Instance).ProbeAsync(token);

        await using var check = new SqlConnection(ConnectionSource.ConnectionString);
        await check.OpenAsync(token);
        await using var count = check.CreateCommand();
        count.CommandText = $"SELECT COUNT(*) FROM {events.HighWaterLateEventsTableName}";
        ((int)(await count.ExecuteScalarAsync(token))!).ShouldBe(3);
    }
}
