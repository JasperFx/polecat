#nullable enable
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     marten#6457 parity: Marten read <c>mt_dotnet_type</c> as a non-nullable string once a row's alias had no
///     registration, so a row another writer left with an unregistered alias and a NULL .NET type name threw
///     <c>InvalidCastException</c> rather than the <see cref="UnknownEventTypeException" /> any other unresolvable event
///     gives. Polecat's <c>dotnet_type</c> is nullable too. This pins the four session-side hydration paths CLAUDE.md
///     lists (the canonical row reader behind fetch, live aggregation and FetchForWriting; the event LINQ handler; the
///     DCB tag query; the batched DCB tag query). The daemon's loader is pinned by
///     <c>event_loader_tests.a_null_dotnet_type_still_reaches_hydration_under_a_filtered_load</c>.
/// </summary>
[Collection("integration")]
public class marten_6457_unknown_alias_with_null_dotnet_type : IntegrationContext
{
    private const string UnregisteredAlias = "rerouted_by_another_writer";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public marten_6457_unknown_alias_with_null_dotnet_type(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private async Task<(Guid streamId, StudentId tag)> arrangeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "marten_6457";
            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.AddEventType<AssignmentSubmitted>();
            opts.Events.RegisterTagType<StudentId>("student").ForAggregate<StudentCourseEnrollment>();
        });

        var streamId = Guid.NewGuid();
        var tag = new StudentId(Guid.NewGuid());

        await using (var session = theStore.LightweightSession())
        {
            var enrolled = session.Events.BuildEvent(new StudentEnrolled("Alice", "Math"));
            enrolled.WithTag(tag);
            var submitted = session.Events.BuildEvent(new AssignmentSubmitted("HW1", 90));
            submitted.WithTag(tag);
            session.Events.StartStream<StudentCourseEnrollment>(streamId, enrolled, submitted);
            await session.SaveChangesAsync(Token);
        }

        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            $"UPDATE {theStore.Events.EventsTableName} SET type = @alias, dotnet_type = NULL WHERE stream_id = @id AND version = 2;";
        cmd.Parameters.AddWithValue("@alias", UnregisteredAlias);
        cmd.Parameters.AddWithValue("@id", streamId);
        (await cmd.ExecuteNonQueryAsync(Token)).ShouldBe(1);

        return (streamId, tag);
    }

    private static async Task shouldBeUnknownAsync(Func<Task> read)
    {
        var ex = await Should.ThrowAsync<UnknownEventTypeException>(read);
        ex.Message.ShouldContain(UnregisteredAlias);
    }

    [Fact]
    public async Task every_session_read_path_reports_an_unknown_event_type_naming_the_alias()
    {
        var (streamId, tag) = await arrangeAsync();

        await using var session = theStore.LightweightSession();

        await shouldBeUnknownAsync(() => session.Events.FetchStreamAsync(streamId, token: Token));
        await shouldBeUnknownAsync(() =>
            session.Events.AggregateStreamAsync<StudentCourseEnrollment>(streamId, token: Token));
        await shouldBeUnknownAsync(() => session.Events.FetchForWriting<StudentCourseEnrollment>(streamId, Token));
        await shouldBeUnknownAsync(() =>
            session.Events.QueryAllRawEvents().Where(x => x.StreamId == streamId).ToListAsync(Token));
        await shouldBeUnknownAsync(() =>
            session.Events.QueryByTagsAsync(new EventTagQuery().Or<StudentId>(tag), Token));

        await shouldBeUnknownAsync(async () =>
        {
            var batch = session.CreateBatchQuery();
            var queried = batch.Events.QueryByTags(new EventTagQuery().Or<StudentId>(tag));
            await batch.Execute(Token);
            await queried;
        });
    }
}
