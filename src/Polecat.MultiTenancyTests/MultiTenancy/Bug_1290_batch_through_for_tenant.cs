using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Tests.Harness;

namespace Polecat.Tests.MultiTenancy;

public record struct Bug1290Course(Guid Value);

public record Bug1290Enrolled(string Student);

/// <summary>
///     #1290: <c>session.ForTenant(t).CreateBatchQuery()</c> handed back the parent session's batch, so every batched
///     read ran as the parent's tenant while the view's direct reads ran as <c>t</c>. Each fact reads through a batch of
///     the view and, as the control, through a batch of the parent, on a session whose own tenant is the other one.
/// </summary>
[Collection("integration")]
public class Bug_1290_batch_through_for_tenant : IntegrationContext
{
    public Bug_1290_batch_through_for_tenant(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task ConfigureAsync(string schema)
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = schema;
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.Schema.For<TenantDoc>().MultiTenanted();
            opts.Events.AddEventType<Bug1290Enrolled>();
            opts.Events.RegisterTagType<Bug1290Course>("bug1290_course");
        });
    }

    [Fact]
    public async Task a_batched_document_load_and_query_read_as_the_views_tenant()
    {
        await ConfigureAsync("bug1290_docs");

        var id = Guid.NewGuid();
        await using (var writes = theStore.LightweightSession())
        {
            writes.ForTenant("tenant-a").Store(new TenantDoc { Id = id, Name = "A" });
            writes.ForTenant("tenant-b").Store(new TenantDoc { Id = id, Name = "B" });
            await writes.SaveChangesAsync(Ct);
        }

        await using var session = theStore.LightweightSession(new SessionOptions { TenantId = "tenant-a" });

        var theirs = session.ForTenant("tenant-b").CreateBatchQuery();
        var theirLoad = theirs.Load<TenantDoc>(id);
        var theirQuery = theirs.Query<TenantDoc>().Where(x => x.Id == id).ToList();
        var theirExists = theirs.CheckExists<TenantDoc>(id);
        await theirs.Execute(Ct);

        (await theirLoad).ShouldNotBeNull().Name.ShouldBe("B");
        (await theirQuery).ShouldHaveSingleItem().Name.ShouldBe("B");
        (await theirExists).ShouldBeTrue();

        // The control: the parent's own batch still reads the parent's tenant
        var mine = session.CreateBatchQuery();
        var myLoad = mine.Load<TenantDoc>(id);
        var myQuery = mine.Query<TenantDoc>().Where(x => x.Id == id).ToList();
        await mine.Execute(Ct);

        (await myLoad).ShouldNotBeNull().Name.ShouldBe("A");
        (await myQuery).ShouldHaveSingleItem().Name.ShouldBe("A");
    }

    [Fact]
    public async Task batched_tag_and_stream_reads_read_as_the_views_tenant()
    {
        await ConfigureAsync("bug1290_events");

        var course = new Bug1290Course(Guid.NewGuid());
        var theirStream = Guid.NewGuid();

        await using (var writes = theStore.LightweightSession())
        {
            var a = writes.ForTenant("tenant-a");
            var ann = a.Events.BuildEvent(new Bug1290Enrolled("Ann"));
            ann.WithTag(course);
            a.Events.StartStream(Guid.NewGuid(), ann);

            var b = writes.ForTenant("tenant-b");
            var bob = b.Events.BuildEvent(new Bug1290Enrolled("Bob"));
            bob.WithTag(course);
            var cat = b.Events.BuildEvent(new Bug1290Enrolled("Cat"));
            cat.WithTag(course);
            b.Events.StartStream(theirStream, bob, cat);

            await writes.SaveChangesAsync(Ct);
        }

        var query = new EventTagQuery().Or<Bug1290Course>(course);

        await using var session = theStore.LightweightSession(new SessionOptions { TenantId = "tenant-a" });

        var theirs = session.ForTenant("tenant-b").CreateBatchQuery();
        var theirTagged = theirs.Events.QueryByTags(query);
        var theirEvents = theirs.Events.FetchStream(theirStream);
        var theirState = theirs.Events.FetchStreamState(theirStream);
        var theirExist = theirs.EventsExist(query);
        await theirs.Execute(Ct);

        (await theirTagged).Select(x => ((Bug1290Enrolled)x.Data).Student).ShouldBe(["Bob", "Cat"]);
        (await theirEvents).Count.ShouldBe(2);
        (await theirState).ShouldNotBeNull().Version.ShouldBe(2);
        (await theirExist).ShouldBeTrue();

        // The control: the parent's batch sees only its own tenant's event, and not the other tenant's stream
        var mine = session.CreateBatchQuery();
        var myTagged = mine.Events.QueryByTags(query);
        var myEvents = mine.Events.FetchStream(theirStream);
        await mine.Execute(Ct);

        (await myTagged).Select(x => ((Bug1290Enrolled)x.Data).Student).ShouldBe(["Ann"]);
        (await myEvents).ShouldBeEmpty();
    }
}
