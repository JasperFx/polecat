using Alba;
using Microsoft.Extensions.DependencyInjection;
using Shouldly;
using Xunit;

namespace Polecat.AspNetCore.Testing;

/// <summary>
///     Alba HTTP coverage for ETag / If-None-Match → 304 conditional-request support on
///     <c>StreamOne&lt;T&gt;</c> and <c>StreamAggregate&lt;T&gt;</c> (marten#5015 parity, polecat#356).
/// </summary>
public class etag_streaming_tests : IAsyncLifetime
{
    private IAlbaHost _host = null!;

    public async ValueTask InitializeAsync()
    {
        _host = await AlbaHost.For(TestApp.CreateBuilder(), TestApp.Configure);

        var store = (DocumentStore)_host.Services.GetRequiredService<IDocumentStore>();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync();
        await store.Advanced.CleanAllDocumentsAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await _host.DisposeAsync();
    }

    private async Task<Guid> StoreIssueAsync()
    {
        var store = _host.Services.GetRequiredService<IDocumentStore>();
        var id = Guid.NewGuid();
        await using var session = store.LightweightSession();
        session.Store(new StreamingIssue { Id = id, Title = "Conditional" });
        await session.SaveChangesAsync();
        return id;
    }

    private async Task<Guid> StartQuestAsync()
    {
        var store = _host.Services.GetRequiredService<IDocumentStore>();
        var id = Guid.NewGuid();
        await using var session = store.LightweightSession();
        session.Events.StartStream(id,
            new StreamingQuestStarted("Fellowship"),
            new StreamingMembersJoined(["Frodo", "Sam"]));
        await session.SaveChangesAsync();
        return id;
    }

    // ---------- StreamOne ----------

    [Fact]
    public async Task stream_one_emits_etag_on_hit()
    {
        var id = await StoreIssueAsync();

        var result = await _host.Scenario(s =>
        {
            s.Get.Url($"/api/issues/{id}");
            s.StatusCodeShouldBe(200);
        });

        result.Context.Response.Headers.ETag.ToString().ShouldNotBeNullOrEmpty();
    }

    // ---------- StreamAggregate ----------

    [Fact]
    public async Task stream_aggregate_no_etag_when_emit_etag_false()
    {
        var id = await StartQuestAsync();

        var result = await _host.Scenario(s =>
        {
            s.Get.Url($"/api/aggregates-noetag/{id}");
            s.StatusCodeShouldBe(200);
        });

        result.Context.Response.Headers.ETag.ToString().ShouldBeEmpty();
    }

}
