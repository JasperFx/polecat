#nullable enable
using System.Text.Json;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using JasperFx.Events.Tags;
using Polecat.Events.Daemon;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     #1279 item 4: every path that turns a <c>pc_events</c> row into an <see cref="IEvent" /> reads through one
///     <c>PolecatEventRowReader</c>, on Weasel.Storage's <c>EventRowReaderBase</c>. These were five hand-copied loops
///     (CLAUDE.md), and each fix had to reach all five: #756, #1227, #1257, #1258 and #1259 each did.
/// </summary>
[Collection("integration")]
public class event_row_reader_tests : IntegrationContext
{
    private const string LegacyAlias = "legacy_enrolment";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private readonly Guid _streamId = Guid.NewGuid();
    private readonly StudentId _student = new(Guid.NewGuid());

    public event_row_reader_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private async Task arrangeAsync(Action<StoreOptions>? configure = null)
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "event_row_reader";
            opts.Events.EnableCorrelationId = true;
            opts.Events.EnableCausationId = true;
            opts.Events.EnableHeaders = true;
            opts.Events.EnableUserName = true;
            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.AddEventType<AssignmentSubmitted>();
            opts.Events.RegisterTagType<StudentId>("student").ForAggregate<StudentCourseEnrollment>();
            configure?.Invoke(opts);
        });

        await using var session = theStore.LightweightSession();
        session.CorrelationId = "corr-1279";
        session.CausationId = "cause-1279";
        session.SetHeader("origin", "checkout");
        session.LastModifiedBy = "alice-1279";

        var enrolled = session.Events.BuildEvent(new StudentEnrolled("Alice", "Math"));
        enrolled.WithTag(_student);
        var submitted = session.Events.BuildEvent(new AssignmentSubmitted("HW1", 90));
        submitted.WithTag(_student);
        session.Events.StartStream<StudentCourseEnrollment>(_streamId, enrolled, submitted);
        await session.SaveChangesAsync(Token);
    }

    private async Task updateSecondEventAsync(string set)
    {
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"UPDATE {theStore.Events.EventsTableName} SET {set} WHERE stream_id = @id AND version = 2;";
        cmd.Parameters.AddWithValue("@id", _streamId);
        (await cmd.ExecuteNonQueryAsync(Token)).ShouldBe(1);
    }

    /// <summary>The stream's events read through each of the five paths, by name.</summary>
    private async Task<Dictionary<string, IReadOnlyList<IEvent>>> readThroughEveryPathAsync()
    {
        await using var session = theStore.LightweightSession();
        var reads = new Dictionary<string, IReadOnlyList<IEvent>>
        {
            ["FetchStreamAsync"] = await session.Events.FetchStreamAsync(_streamId, token: Token),
            ["QueryAllRawEvents"] = await session.Events.QueryAllRawEvents()
                .Where(x => x.StreamId == _streamId).OrderBy(x => x.Sequence).ToListAsync(Token),
            ["QueryByTagsAsync"] = await session.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(_student),
                Token)
        };

        var batch = session.CreateBatchQuery();
        var batched = batch.Events.QueryByTags(new EventTagQuery().Or<StudentId>(_student));
        await batch.Execute(Token);
        reads["batched QueryByTags"] = await batched;

        // The facts share a schema, so the loader reads just this stream's range and keeps just its events
        var fetched = reads["FetchStreamAsync"];
        var loader = new PolecatEventLoader(theStore.Database.Events, theStore.Options,
            theStore.Options.ConnectionString);
        var page = await loader.LoadAsync(new EventRequest
        {
            Floor = fetched.Min(x => x.Sequence) - 1,
            HighWater = fetched.Max(x => x.Sequence),
            BatchSize = 100,
            Name = new ShardName("RowReader"),
            ErrorOptions = new ErrorHandlingOptions(),
            Runtime = null!,
            Metrics = null!
        }, Token);
        reads["async daemon loader"] = page.Where(x => x.StreamId == _streamId).ToList();

        return reads;
    }

    private static string fingerprint(IEvent e) => string.Join(" | ",
        e.Data.GetType().Name, JsonSerializer.Serialize(e.Data, e.Data.GetType()), e.Id, e.Sequence, e.Version,
        e.StreamId, e.StreamKey, e.TenantId, e.EventTypeName, e.DotNetTypeName, e.IsArchived,
        e.Timestamp.ToUnixTimeMilliseconds(), e.CorrelationId, e.CausationId, e.UserName,
        e.Headers == null ? "" : string.Join(",", e.Headers.Select(h => $"{h.Key}={h.Value}")));

    [Fact]
    public async Task every_read_path_hydrates_a_row_the_same()
    {
        await arrangeAsync();

        var reads = await readThroughEveryPathAsync();
        var expected = reads["FetchStreamAsync"].Select(fingerprint).ToList();
        expected.Count.ShouldBe(2);

        foreach (var (path, events) in reads)
        {
            events.Select(fingerprint).ToList().ShouldBe(expected, path);
        }
    }

    // A row another writer left with no dotnet_type, under an alias this deployment registers. The base stamps the
    // registered type's name, where every path used to leave DotNetTypeName null, which IEvent does not allow for.
    [Fact]
    public async Task a_row_with_no_dotnet_type_reads_back_with_its_registered_type_name()
    {
        await arrangeAsync();
        await updateSecondEventAsync("dotnet_type = NULL");

        var expected = theStore.Events.EventMappingFor(typeof(AssignmentSubmitted)).DotNetTypeName;
        foreach (var (path, events) in await readThroughEveryPathAsync())
        {
            var submitted = events.Single(x => x.Version == 2);
            submitted.Data.ShouldBeOfType<AssignmentSubmitted>(path);
            submitted.DotNetTypeName.ShouldBe(expected, path);
        }
    }

    // An upcaster that throws is a payload-shape failure like an unreadable body (#1258), so a session read reports
    // the event it failed on, as the daemon's loader always has, instead of the upcaster's own exception.
    [Fact]
    public async Task an_upcaster_that_throws_on_a_session_read_is_a_deserialization_failure_naming_the_event()
    {
        await arrangeAsync(opts =>
            opts.Events.Upcast<StudentEnrolled>(LegacyAlias, _ => throw new InvalidOperationException("boom")));
        await updateSecondEventAsync($"type = '{LegacyAlias}'");

        var sequence = (await theStore.QuerySession().Events.QueryAllRawEvents()
            .Where(x => x.StreamId == _streamId && x.Version == 1).SingleAsync(Token)).Sequence + 1;

        await using var session = theStore.LightweightSession();
        async Task shouldNameTheEvent(Func<Task> read, string path)
        {
            var ex = await Should.ThrowAsync<EventDeserializationFailureException>(read, path);
            ex.Sequence.ShouldBe(sequence, path);
            ex.EventTypeName.ShouldBe(LegacyAlias, path);
            ex.StreamId.ShouldBe(_streamId, path);
            ex.TenantId.ShouldBe(JasperFx.StorageConstants.DefaultTenantId, path);
            ex.InnerException.ShouldBeOfType<InvalidOperationException>(path).Message.ShouldBe("boom");
        }

        await shouldNameTheEvent(() => session.Events.FetchStreamAsync(_streamId, token: Token), "FetchStreamAsync");
        await shouldNameTheEvent(
            () => session.Events.QueryAllRawEvents().Where(x => x.StreamId == _streamId).ToListAsync(Token),
            "QueryAllRawEvents");
        await shouldNameTheEvent(
            () => session.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(_student), Token),
            "QueryByTagsAsync");
        await shouldNameTheEvent(async () =>
        {
            var batch = session.CreateBatchQuery();
            var queried = batch.Events.QueryByTags(new EventTagQuery().Or<StudentId>(_student));
            await batch.Execute(Token);
            await queried;
        }, "batched QueryByTags");
    }
}
