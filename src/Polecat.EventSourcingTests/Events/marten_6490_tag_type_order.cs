using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     Parity check for marten#6490: Marten's <c>mt_quick_append_events</c> takes one tag array per tag type, by
///     position in the store's tag type order, and that order can differ between two applications sharing an event
///     store. Here two stores register the same tag types in opposite orders against one schema, and the one that did
///     not create it appends an event carrying both tags. Each value has to land in its own tag type's table.
/// </summary>
public class marten_6490_tag_type_order : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Schema => theStore.Options.DatabaseSchemaName;

    [Fact]
    public async Task a_store_with_the_other_tag_type_order_writes_each_tag_into_its_own_table()
    {
        // The store that creates the schema: course, then student
        ConfigureStore(opts =>
        {
            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.RegisterTagType<CourseId>("order_course");
            opts.Events.RegisterTagType<StudentId>("order_student");
        });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        // Another application on the same schema: student, then course, and no schema changes of its own
        var otherOptions = new StoreOptions
        {
            ConnectionString = ConnectionSource.ConnectionString,
            AutoCreateSchemaObjects = AutoCreate.None,
            DatabaseSchemaName = Schema,
            UseNativeJsonType = ConnectionSource.SupportsNativeJson
        };
        otherOptions.Events.AddEventType<StudentEnrolled>();
        otherOptions.Events.RegisterTagType<StudentId>("order_student");
        otherOptions.Events.RegisterTagType<CourseId>("order_course");
        using var other = new DocumentStore(otherOptions);

        var course = new CourseId(Guid.NewGuid());
        var student = new StudentId(Guid.NewGuid());

        await using (var session = other.LightweightSession())
        {
            var e = session.Events.BuildEvent(new StudentEnrolled("Ann", "Math"));
            e.WithTag(course, student);
            session.Events.StartStream(Guid.NewGuid(), e);
            await session.SaveChangesAsync(Ct);
        }

        (await ValuesInAsync("pc_event_tag_order_course")).ShouldBe([course.Value]);
        (await ValuesInAsync("pc_event_tag_order_student")).ShouldBe([student.Value]);

        await using var query = theStore.QuerySession();
        (await query.Events.QueryByTagsAsync(new EventTagQuery().Or(course), Ct)).Count.ShouldBe(1);
        (await query.Events.QueryByTagsAsync(new EventTagQuery().Or(student), Ct)).Count.ShouldBe(1);
    }

    private async Task<List<Guid>> ValuesInAsync(string table)
    {
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"SELECT value FROM [{Schema}].[{table}]";

        var values = new List<Guid>();
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        while (await reader.ReadAsync(Ct)) values.Add(reader.GetGuid(0));
        return values;
    }
}
