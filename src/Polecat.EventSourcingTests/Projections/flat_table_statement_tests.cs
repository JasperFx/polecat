using JasperFx.Events;
using Microsoft.Data.SqlClient;
using Polecat.Projections.Flattened;
using Shouldly;
using Vogen;
using Weasel.SqlServer;

namespace Polecat.Tests.Projections;

// #1279 item 3: the flat table projection moved onto Weasel.Storage.Flattened's column maps, parameter
// setters and statement builder. These facts were written against the hand-rolled code first and pass
// there unchanged, so they pin what the move had to keep: the exact MERGE and DELETE text, the order
// the parameters bind in, and the values they bind (null as DBNull, a strong-typed id as its inner
// value). None of them needs a database.

[ValueObject<Guid>]
public readonly partial struct FlatStatementRef;

public record FlatStatementStarted(string Name, decimal Amount, int Count, FlatStatementRef Owner);

public record FlatStatementAdjusted(decimal Amount, int Count);

public record FlatStatementEnded(FlatStatementKey Key);

public record FlatStatementKey(Guid Id);

public class FlatStatementProjection : FlatTableProjection
{
    public FlatStatementProjection() : base("flat_statements", "flat_stmt")
    {
        Table.AddColumn("id", "uniqueidentifier").AsPrimaryKey();
        Table.AddColumn("Name", "varchar(100)");
    }
}

public class flat_table_statement_tests
{
    private static readonly Guid StreamId = Guid.Parse("8a3e1c2b-0000-4000-8000-000000000001");

    private static IEvent eventFor<T>(T data, StreamIdentity identity = StreamIdentity.AsGuid) where T : notnull
    {
        var e = new Event<T>(data);
        if (identity == StreamIdentity.AsGuid)
        {
            e.StreamId = StreamId;
        }
        else
        {
            e.StreamKey = "stream-1";
        }

        return e;
    }

    private static Polecat.Events.EventGraph eventsFor(StreamIdentity identity)
    {
        var options = new StoreOptions();
        options.Events.StreamIdentity = identity;
        return options.EventGraph;
    }

    private static SqlBatchCommand commandFor(FlatTableSqlOperation operation)
    {
        var batch = new SqlBatch();
        var builder = new BatchBuilder(batch);
        operation.ConfigureCommand(builder);
        builder.Compile();
        batch.BatchCommands.Count.ShouldBe(1);
        return batch.BatchCommands[0];
    }

    [Fact]
    public void every_column_map_renders_the_same_merge()
    {
        var projection = new FlatStatementProjection();
        var map = new StatementMap<FlatStatementStarted>(projection, null);
        map.Map(x => x.Name, "name");
        map.Increment(x => x.Amount);
        map.Increment("starts");
        map.Decrement(x => x.Count, "remaining");
        map.Decrement("open_slots");
        map.SetValue("status", "it's open");
        map.SetValue("stage", 3);
        map.Map(x => x.Owner);

        map.Compile(eventsFor(StreamIdentity.AsGuid));

        var command = commandFor(map.CreateOperation(eventFor(
            new FlatStatementStarted("Quest", 2.5m, 4, FlatStatementRef.From(StreamId)))));

        command.CommandText.ShouldBe("""
            MERGE [flat_stmt].[flat_statements] WITH (UPDLOCK, HOLDLOCK) AS target
            USING (SELECT @p0 AS [id]) AS source ON target.[id] = source.[id]
            WHEN MATCHED THEN UPDATE SET [name] = @p1, [amount] = target.[amount] + @p2, [starts] = target.[starts] + 1, [remaining] = target.[remaining] - @p3, [open_slots] = target.[open_slots] - 1, [status] = 'it''s open', [stage] = 3, [owner] = @p4
            WHEN NOT MATCHED THEN INSERT ([id], [name], [amount], [starts], [remaining], [open_slots], [status], [stage], [owner]) VALUES (@p0, @p1, @p2, 1, -@p3, 0, 'it''s open', 3, @p4);
            """);

        command.Parameters.Count.ShouldBe(5);
        command.Parameters["p0"].Value.ShouldBe(StreamId);
        command.Parameters["p1"].Value.ShouldBe("Quest");
        command.Parameters["p2"].Value.ShouldBe(2.5m);
        command.Parameters["p3"].Value.ShouldBe(4);

        // The wrapper goes on the parameter as its inner Guid; SqlClient has no mapping for the wrapper.
        command.Parameters["p4"].Value.ShouldBe(StreamId);
    }

    // The one change of behaviour, and deliberately not pinned against the old code: an event mapped
    // to no columns used to compile to "UPDATE SET " with nothing after it, which SQL Server refused as
    // a syntax error at the first such event. Weasel's builder names the table at compile time instead.
    [Fact]
    public void an_event_mapped_to_no_columns_is_refused_when_it_compiles()
    {
        var projection = new FlatStatementProjection();
        var map = new StatementMap<FlatStatementAdjusted>(projection, null);

        var ex = Should.Throw<InvalidOperationException>(() => map.Compile(eventsFor(StreamIdentity.AsGuid)));
        ex.Message.ShouldContain("flat_statements");
    }

    [Fact]
    public void columns_are_declared_with_polecats_own_type_map()
    {
        var projection = new FlatStatementProjection();
        var map = new StatementMap<FlatStatementStarted>(projection, null);
        map.Map(x => x.Name, "NAME");
        map.Increment(x => x.Amount);
        map.Increment("starts");
        map.Map(x => x.Owner);
        map.SetValue("status", "open");

        var columns = projection.Table.Columns.ToDictionary(x => x.Name, x => x.Type);

        // "NAME" resolves to the declared "Name" rather than adding a second column (#45).
        columns.Keys.ShouldBe(["id", "Name", "amount", "starts", "owner", "status"]);
        columns["amount"].ShouldBe("decimal(18,4)");
        columns["starts"].ShouldBe("int");
        columns["owner"].ShouldBe("uniqueidentifier");
        columns["status"].ShouldBe("nvarchar(max)");
    }

    [Fact]
    public void a_null_member_binds_as_db_null()
    {
        var projection = new FlatStatementProjection();
        var map = new StatementMap<FlatStatementStarted>(projection, null);
        map.Map(x => x.Name, "name");

        map.Compile(eventsFor(StreamIdentity.AsGuid));

        var command = commandFor(map.CreateOperation(eventFor(
            new FlatStatementStarted(null!, 0m, 0, FlatStatementRef.From(StreamId)))));

        command.Parameters["p1"].Value.ShouldBe(DBNull.Value);
    }

    [Fact]
    public void a_string_stream_binds_its_key()
    {
        var projection = new FlatStatementProjection();
        var map = new StatementMap<FlatStatementAdjusted>(projection, null);
        map.Map(x => x.Count, "count");

        map.Compile(eventsFor(StreamIdentity.AsString));

        var command = commandFor(map.CreateOperation(eventFor(new FlatStatementAdjusted(1m, 7),
            StreamIdentity.AsString)));

        command.Parameters["p0"].Value.ShouldBe("stream-1");
        command.Parameters["p1"].Value.ShouldBe(7);
    }

    [Fact]
    public void an_explicit_primary_key_reads_the_nested_member()
    {
        var projection = new FlatStatementProjection();
        var keyId = Guid.NewGuid();
        var members = new[]
        {
            typeof(FlatStatementEnded).GetProperty(nameof(FlatStatementEnded.Key))!,
            typeof(FlatStatementKey).GetProperty(nameof(FlatStatementKey.Id))!
        };

        var map = new StatementMap<FlatStatementEnded>(projection, members);
        map.SetValue("status", "ended");
        map.Compile(eventsFor(StreamIdentity.AsGuid));

        var command = commandFor(map.CreateOperation(eventFor(new FlatStatementEnded(new FlatStatementKey(keyId)))));
        command.Parameters.Count.ShouldBe(1);
        command.Parameters["p0"].Value.ShouldBe(keyId);
    }

    [Fact]
    public void delete_renders_the_same_statement()
    {
        var projection = new FlatStatementProjection();
        var deleter = new EventDeleter<FlatStatementAdjusted>(projection, null);
        deleter.Compile(eventsFor(StreamIdentity.AsGuid));

        var command = commandFor(deleter.CreateOperation(eventFor(new FlatStatementAdjusted(0m, 0))));

        command.CommandText.ShouldBe("DELETE FROM [flat_stmt].[flat_statements] WHERE [id] = @p0;");
        command.Parameters.Count.ShouldBe(1);
        command.Parameters["p0"].Value.ShouldBe(StreamId);
    }

    [Fact]
    public void delete_by_a_nested_member()
    {
        var projection = new FlatStatementProjection();
        var keyId = Guid.NewGuid();
        var members = new[]
        {
            typeof(FlatStatementEnded).GetProperty(nameof(FlatStatementEnded.Key))!,
            typeof(FlatStatementKey).GetProperty(nameof(FlatStatementKey.Id))!
        };

        var deleter = new EventDeleter<FlatStatementEnded>(projection, members);
        deleter.Compile(eventsFor(StreamIdentity.AsGuid));

        var command = commandFor(deleter.CreateOperation(eventFor(new FlatStatementEnded(new FlatStatementKey(keyId)))));
        command.Parameters["p0"].Value.ShouldBe(keyId);
    }
}
