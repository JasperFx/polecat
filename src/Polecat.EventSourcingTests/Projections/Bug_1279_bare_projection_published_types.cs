using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.Data.SqlClient;
using Polecat.Projections;
using Polecat.TestUtils;
using Shouldly;

namespace Polecat.Tests.Projections;

/// <summary>
///     #1279 (ported from marten#6471 / marten#6475): a bare <see cref="IProjection" /> says what it writes by
///     implementing <see cref="IPublishesTypes" />. That was honored for one registered on its own, through JasperFx's
///     <c>ProjectionWrapper</c>, and ignored for a member of a composite, whose local <c>CompositeIProjectionSource</c>
///     only adopted the storage of a <c>ProjectionBase</c>. A composite rebuild then left the member's documents in place
///     and replayed every event on top of them.
/// </summary>
public class Bug_1279_bare_projection_published_types : IAsyncLifetime
{
    private const string Schema = "composite_published_1279";
    private const string CompositeName = "Published1279";

    public async ValueTask InitializeAsync() => await DropSchemaTablesAsync(Schema);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static DocumentStore CreateStore()
    {
        return DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = Schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;

            opts.Projections.CompositeProjectionFor(CompositeName,
                composite => composite.Add(new Published1279Projection()));
        });
    }

    [Fact]
    public void the_member_reports_what_it_publishes()
    {
        using var store = CreateStore();

        var member = store.Options.Projections.All.OfType<PolecatCompositeProjection>()
            .Single(x => x.Name == CompositeName).AllProjections().Single();

        member.Options.CleanUps.OfType<DeleteDocuments>().Select(x => x.DocumentType)
            .ShouldBe([typeof(Published1279Count)]);
    }

    [Fact]
    public async Task a_rebuild_does_not_count_the_events_twice()
    {
        using var store = CreateStore();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        Guid streamId;
        await using (var session = store.LightweightSession())
        {
            streamId = session.Events.StartStream(new Published1279Happened(), new Published1279Happened()).Id;
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        using (var daemon = (IProjectionDaemon)await store.BuildProjectionDaemonAsync())
        {
            await daemon.StartAllAsync();
            await daemon.WaitForNonStaleData(TimeSpan.FromSeconds(30));
            await daemon.StopAllAsync();
        }

        (await countAsync(store, streamId)).ShouldBe(2);

        using (var daemon = (IProjectionDaemon)await store.BuildProjectionDaemonAsync())
        {
            await daemon.RebuildProjectionAsync(CompositeName, TimeSpan.FromSeconds(60),
                TestContext.Current.CancellationToken);
        }

        (await countAsync(store, streamId)).ShouldBe(2);
    }

    private static async Task<int> countAsync(IDocumentStore store, Guid id)
    {
        await using var query = store.QuerySession();
        var document = await query.LoadAsync<Published1279Count>(id, TestContext.Current.CancellationToken);
        return document.ShouldNotBeNull().Count;
    }

    private static async Task DropSchemaTablesAsync(string schema)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            DECLARE @sql nvarchar(max) = N'';
            SELECT @sql = @sql + 'ALTER TABLE [' + s.name + '].[' + t.name + '] DROP CONSTRAINT [' + fk.name + '];'
            FROM sys.foreign_keys fk
            JOIN sys.tables t ON fk.parent_object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE s.name = @schema;

            SELECT @sql = @sql + 'DROP TABLE [' + s.name + '].[' + t.name + '];'
            FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE s.name = @schema;
            EXEC sp_executesql @sql;
            """;
        cmd.Parameters.AddWithValue("@schema", schema);
        await cmd.ExecuteNonQueryAsync();
    }
}

public record Published1279Happened;

public class Published1279Count
{
    public Guid Id { get; set; }
    public int Count { get; set; }
}

public class Published1279Projection : IProjection, IPublishesTypes
{
    public IEnumerable<Type> PublishedTypes() => [typeof(Published1279Count)];

    public async Task ApplyAsync(IDocumentSession operations, IReadOnlyList<IEvent> events,
        CancellationToken cancellation)
    {
        foreach (var stream in events.Where(x => x.Data is Published1279Happened).GroupBy(x => x.StreamId))
        {
            var document = await operations.LoadAsync<Published1279Count>(stream.Key, cancellation)
                           ?? new Published1279Count { Id = stream.Key };

            document.Count += stream.Count();
            operations.Store(document);
        }
    }
}
