using System.Reflection;
using System.Text.Json;
using Alba;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Metadata;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.Routing.Patterns;
using Microsoft.Extensions.DependencyInjection;
using Shouldly;
using Xunit;

namespace Polecat.AspNetCore.Testing;

/// <summary>
///     #1228: the paged results describe their 200 response as the envelope they stream rather than
///     <c>object</c>, and <c>StreamAggregate&lt;T&gt;</c> takes the same aggregates and session Marten's does.
/// </summary>
public class streaming_results_envelopes_and_aggregate_constraints : IAsyncLifetime
{
    private IAlbaHost _host = null!;

    public async ValueTask InitializeAsync()
    {
        _host = await AlbaHost.For(TestApp.CreateBuilder(), TestApp.Configure);

        var store = (DocumentStore)_host.Services.GetRequiredService<IDocumentStore>();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync();
        await store.Advanced.CleanAllDocumentsAsync();

        await using var session = store.LightweightSession();
        for (var i = 0; i < 5; i++)
        {
            session.Store(new StreamingIssue { Id = Guid.NewGuid(), Title = $"Issue {i}", Number = i });
        }

        await session.SaveChangesAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await _host.DisposeAsync();
    }

    [Fact]
    public void stream_paged_describes_its_200_as_the_page_envelope()
    {
        ResponseTypeFor(StreamPaged<StreamingIssue>.PopulateMetadata, 200)
            .ShouldBe(typeof(PagedResult<StreamingIssue>));
    }

    [Fact]
    public void stream_paged_by_cursor_describes_its_200_as_the_page_envelope()
    {
        ResponseTypeFor(StreamPagedByCursor<StreamingIssue>.PopulateMetadata, 200)
            .ShouldBe(typeof(CursorPagedResult<StreamingIssue>));
    }

    [Fact]
    public async Task the_paged_body_reads_back_as_the_advertised_envelope()
    {
        var result = await _host.Scenario(s =>
        {
            s.Get.Url("/api/issues/paged/2/2");
            s.StatusCodeShouldBeOk();
        });

        var page = Read<PagedResult<StreamingIssue>>(result);

        page.PageNumber.ShouldBe(2);
        page.PageSize.ShouldBe(2);
        page.TotalItemCount.ShouldBe(5);
        page.PageCount.ShouldBe(3);
        page.HasNextPage.ShouldBeTrue();
        page.HasPreviousPage.ShouldBeTrue();
        page.Items.Select(x => x.Number).ShouldBe([2, 3]);
    }

    [Fact]
    public async Task the_cursor_paged_body_reads_back_as_the_advertised_envelope()
    {
        var first = await _host.Scenario(s =>
        {
            s.Get.Url("/api/issues/paged-cursor/3");
            s.StatusCodeShouldBeOk();
        });

        var page = Read<CursorPagedResult<StreamingIssue>>(first);
        page.Items.Select(x => x.Number).ShouldBe([0, 1, 2]);
        page.NextCursor.ShouldNotBeNull();

        var second = await _host.Scenario(s =>
        {
            s.Get.Url($"/api/issues/paged-cursor/3?cursor={Uri.EscapeDataString(page.NextCursor!)}");
            s.StatusCodeShouldBeOk();
        });

        var last = Read<CursorPagedResult<StreamingIssue>>(second);
        last.Items.Select(x => x.Number).ShouldBe([3, 4]);
        last.NextCursor.ShouldBeNull();
    }

    [Fact]
    public async Task stream_aggregate_serves_an_aggregate_without_a_parameterless_constructor_from_a_document_session()
    {
        var store = _host.Services.GetRequiredService<IDocumentStore>();
        var streamId = Guid.NewGuid();

        await using (var session = store.LightweightSession())
        {
            session.Events.StartStream(streamId,
                new StreamingQuestStarted("Fellowship"),
                new StreamingMembersJoined(["Frodo", "Sam", "Merry"]));
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        var result = await _host.Scenario(s =>
        {
            s.Get.Url($"/api/positional-aggregates/{streamId}");
            s.StatusCodeShouldBeOk();
        });

        var party = Read<StreamingPositionalParty>(result);
        party.Id.ShouldBe(streamId);
        party.Name.ShouldBe("Fellowship");
        party.MemberCount.ShouldBe(3);

        await _host.Scenario(s =>
        {
            s.Get.Url($"/api/positional-aggregates/{Guid.NewGuid()}");
            s.StatusCodeShouldBe(404);
        });
    }

    [Fact]
    public void stream_aggregate_asks_only_for_a_reference_type()
    {
        // Marten's StreamAggregate<T> and FetchLatest<T> both constrain T to `class` alone.
        var parameter = typeof(StreamAggregate<>).GetGenericArguments().Single();

        parameter.GenericParameterAttributes
            .HasFlag(GenericParameterAttributes.DefaultConstructorConstraint)
            .ShouldBeFalse();
        parameter.GenericParameterAttributes
            .HasFlag(GenericParameterAttributes.ReferenceTypeConstraint)
            .ShouldBeTrue();
    }

    private static Type? ResponseTypeFor(Action<MethodInfo, EndpointBuilder> populate, int statusCode)
    {
        var builder = new RouteEndpointBuilder(_ => Task.CompletedTask, RoutePatternFactory.Parse("/"), 0);
        populate(typeof(streaming_results_envelopes_and_aggregate_constraints).GetMethod(nameof(DisposeAsync))!,
            builder);

        return builder.Metadata.OfType<IProducesResponseTypeMetadata>()
            .Single(x => x.StatusCode == statusCode).Type;
    }

    private static T Read<T>(IScenarioResult result) =>
        JsonSerializer.Deserialize<T>(result.ReadAsText(), new JsonSerializerOptions(JsonSerializerDefaults.Web))!;
}
