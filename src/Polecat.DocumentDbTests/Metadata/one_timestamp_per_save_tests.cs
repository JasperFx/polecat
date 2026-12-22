using Microsoft.Data.SqlClient;
using Polecat.Linq;
using Polecat.Linq.Metadata;
using Polecat.Patching;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Metadata;

/// <summary>
///     #1263: every document one save writes gets one created / last-modified timestamp, as Marten's transaction
///     timestamp gives it, and <c>CreatedSince</c> / <c>ModifiedSince</c> mean strictly after the instant.
/// </summary>
public class one_timestamp_per_save_tests : OneOffConfigurationsContext
{
    public class StampedDoc
    {
        public Guid Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task<(DateTimeOffset Created, DateTimeOffset Modified)> stampsAsync(Guid id)
    {
        var table = theStore.GetProvider(typeof(StampedDoc)).Mapping.QualifiedTableName;
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"SELECT created_at, last_modified FROM {table} WHERE id = @id";
        cmd.Parameters.AddWithValue("@id", id);
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        (await reader.ReadAsync(Ct)).ShouldBeTrue();
        return (reader.GetFieldValue<DateTimeOffset>(0), reader.GetFieldValue<DateTimeOffset>(1));
    }

    [Fact]
    public async Task every_document_in_one_save_gets_the_same_timestamps()
    {
        ConfigureStore(_ => { });

        var existing = new StampedDoc { Id = Guid.NewGuid(), Name = "existing" };
        await using (var seed = theStore.LightweightSession())
        {
            seed.Store(existing);
            await seed.SaveChangesAsync(Ct);
        }

        var seeded = await stampsAsync(existing.Id);

        var first = new StampedDoc { Id = Guid.NewGuid(), Name = "first" };
        var second = new StampedDoc { Id = Guid.NewGuid(), Name = "second" };

        await using (var session = theStore.LightweightSession())
        {
            session.Store(first);

            // Statements stamped one by one would now be 50ms apart
            session.QueueSqlCommand("WAITFOR DELAY '00:00:00.050'");
            session.Store(second);
            session.Patch<StampedDoc>(existing.Id).Set(x => x.Name, "patched");
            await session.SaveChangesAsync(Ct);
        }

        var firstStamps = await stampsAsync(first.Id);
        var secondStamps = await stampsAsync(second.Id);
        var patchedStamps = await stampsAsync(existing.Id);

        firstStamps.Created.ShouldBe(firstStamps.Modified);
        secondStamps.ShouldBe(firstStamps);
        patchedStamps.Modified.ShouldBe(firstStamps.Modified);

        // A patch moves last_modified only. Not "earlier than the save": two saves can land in one tick of the server
        // clock (about 4ms under Linux), so the seed's timestamp can equal this save's.
        patchedStamps.Created.ShouldBe(seeded.Created);
    }

    [Fact]
    public async Task since_filters_are_strictly_after_the_instant()
    {
        ConfigureStore(_ => { });

        var doc = new StampedDoc { Id = Guid.NewGuid(), Name = "stamped" };
        await using (var session = theStore.LightweightSession())
        {
            session.Store(doc);
            await session.SaveChangesAsync(Ct);
        }

        var stamps = await stampsAsync(doc.Id);

        await using var query = theStore.QuerySession();
        (await query.Query<StampedDoc>().CreatedSince(stamps.Created).CountAsync(Ct)).ShouldBe(0);
        (await query.Query<StampedDoc>().ModifiedSince(stamps.Modified).CountAsync(Ct)).ShouldBe(0);
        (await query.Query<StampedDoc>().CreatedSince(stamps.Created.AddTicks(-1)).CountAsync(Ct)).ShouldBe(1);
        (await query.Query<StampedDoc>().ModifiedSince(stamps.Modified.AddTicks(-1)).CountAsync(Ct)).ShouldBe(1);
    }

    [Fact]
    public async Task a_failed_save_leaves_no_timestamp_on_the_sessions_connection()
    {
        ConfigureStore(_ => { });

        await using var session = theStore.LightweightSession();
        session.Store(new StampedDoc { Id = Guid.NewGuid(), Name = "doomed" });
        session.QueueSqlCommand("THROW 51263, 'the save fails after the timestamp was set', 1;");

        await Should.ThrowAsync<Exception>(() => session.SaveChangesAsync(Ct));

        var stillSet = await session.AdvancedSql.QueryAsync<int>(
            "SELECT CASE WHEN SESSION_CONTEXT(N'polecat.saved_at') IS NULL THEN 0 ELSE 1 END", Ct);
        stillSet.ShouldBe([0]);
    }

    [Fact]
    public async Task a_pooled_connection_does_not_carry_a_timestamp_to_its_next_user()
    {
        // What the save relies on past its own connection: the pool resets the session context with the connection
        var connectionString = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
        {
            ApplicationName = nameof(a_pooled_connection_does_not_carry_a_timestamp_to_its_next_user)
        }.ConnectionString;

        await using (var conn = new SqlConnection(connectionString))
        {
            await conn.OpenAsync(Ct);
            await using var set = conn.CreateCommand();
            set.CommandText =
                "DECLARE @now datetimeoffset = SYSDATETIMEOFFSET(); EXEC sp_set_session_context @key = N'polecat.saved_at', @value = @now;";
            await set.ExecuteNonQueryAsync(Ct);
        }

        await using var next = new SqlConnection(connectionString);
        await next.OpenAsync(Ct);
        await using var read = next.CreateCommand();
        read.CommandText = "SELECT CASE WHEN SESSION_CONTEXT(N'polecat.saved_at') IS NULL THEN 0 ELSE 1 END";
        ((int)(await read.ExecuteScalarAsync(Ct))!).ShouldBe(0);
    }
}
