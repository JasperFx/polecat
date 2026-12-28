using System.Text.Json;
using Alba;
using Microsoft.Extensions.DependencyInjection;
using Shouldly;
using Weasel.Core;
using Xunit;

namespace Polecat.AspNetCore.Testing;

/// <summary>
///     #1236: every <c>Stream*</c> result writes its JSON with the store's serializer, so a client sees one
///     casing whichever result shape an endpoint uses. <c>StreamOne</c> always sent the stored JSON;
///     <c>StreamMany</c>, <c>StreamAggregate</c>, <c>StreamEvents</c> and <c>StreamEventState</c> used to
///     serialize with <c>JsonSerializer</c>'s defaults and came out PascalCase.
/// </summary>
public abstract class stream_results_json_casing : IAsyncLifetime
{
    private readonly Action<StoreOptions>? _configure;
    private readonly JsonNamingPolicy _expected;
    private IAlbaHost _host = null!;

    protected stream_results_json_casing(Action<StoreOptions>? configure, JsonNamingPolicy expected)
    {
        _configure = configure;
        _expected = expected;
    }

    public async ValueTask InitializeAsync()
    {
        _host = await AlbaHost.For(TestApp.CreateBuilder(_configure), TestApp.Configure);

        var store = (DocumentStore)_host.Services.GetRequiredService<IDocumentStore>();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync();
    }

    public async ValueTask DisposeAsync() => await _host.DisposeAsync();

    [Fact]
    public async Task stream_one_writes_the_store_casing()
    {
        var issue = await StoreIssueAsync();

        var body = await GetJsonAsync($"/api/issues/{issue.Id}");

        ShouldHaveStoreCasing(body, nameof(StreamingIssue.Title), nameof(StreamingIssue.IsOpen),
            nameof(StreamingIssue.Number));
    }

    [Fact]
    public async Task stream_many_writes_the_store_casing()
    {
        var issue = await StoreIssueAsync();

        var body = await GetJsonAsync("/api/issues");

        body.ValueKind.ShouldBe(JsonValueKind.Array);
        var row = FindIssue(body, issue.Id);
        ShouldHaveStoreCasing(row, nameof(StreamingIssue.Title), nameof(StreamingIssue.IsOpen),
            nameof(StreamingIssue.Number));
    }

    /// <summary>
    ///     The point of the issue: the same document, read through <c>StreamOne</c> and through
    ///     <c>StreamMany</c>, has the same property names.
    /// </summary>
    [Fact]
    public async Task stream_many_rows_have_the_same_names_as_stream_one()
    {
        var issue = await StoreIssueAsync();

        var one = await GetJsonAsync($"/api/issues/{issue.Id}");
        var many = await GetJsonAsync("/api/issues");

        var row = FindIssue(many, issue.Id);
        row.EnumerateObject().Select(x => x.Name).Order()
            .ShouldBe(one.EnumerateObject().Select(x => x.Name).Order());
    }

    [Fact]
    public async Task stream_aggregate_writes_the_store_casing()
    {
        var streamId = await StartPartyAsync();

        var body = await GetJsonAsync($"/api/aggregates/{streamId}");

        ShouldHaveStoreCasing(body, nameof(StreamingQuestParty.Name), nameof(StreamingQuestParty.MemberCount));
        body.GetProperty(Name(nameof(StreamingQuestParty.MemberCount))).GetInt32().ShouldBe(2);
    }

    [Fact]
    public async Task stream_events_writes_the_store_casing()
    {
        var streamId = await StartPartyAsync();

        var body = await GetJsonAsync($"/api/streams/{streamId}/events");

        body.GetArrayLength().ShouldBe(2);
        foreach (var e in body.EnumerateArray())
        {
            ShouldHaveStoreCasing(e, nameof(JasperFx.Events.AspNetCore.EventResponse.StreamId), nameof(JasperFx.Events.AspNetCore.EventResponse.EventTypeName),
                nameof(JasperFx.Events.AspNetCore.EventResponse.Version));
        }
    }

    [Fact]
    public async Task stream_event_state_writes_the_store_casing()
    {
        var streamId = await StartPartyAsync();

        var body = await GetJsonAsync($"/api/streams/{streamId}/state");

        ShouldHaveStoreCasing(body, nameof(JasperFx.Events.AspNetCore.StreamStateResponse.Version), nameof(JasperFx.Events.AspNetCore.StreamStateResponse.IsArchived),
            nameof(JasperFx.Events.AspNetCore.StreamStateResponse.LastTimestamp));
    }

    private string Name(string member) => _expected.ConvertName(member);

    private void ShouldHaveStoreCasing(JsonElement json, params string[] members)
    {
        var names = json.EnumerateObject().Select(x => x.Name).ToArray();

        foreach (var member in members)
        {
            var expected = Name(member);
            names.ShouldContain(expected, $"expected '{expected}' in {json.GetRawText()}");

            if (expected != member)
            {
                names.ShouldNotContain(member, $"'{member}' is not the store's casing: {json.GetRawText()}");
            }
        }
    }

    private JsonElement FindIssue(JsonElement array, Guid id) =>
        array.EnumerateArray().Single(x => x.GetProperty(Name(nameof(StreamingIssue.Id))).GetGuid() == id);

    private async Task<JsonElement> GetJsonAsync(string url)
    {
        var result = await _host.Scenario(s =>
        {
            s.Get.Url(url);
            s.StatusCodeShouldBeOk();
        });

        using var document = JsonDocument.Parse(result.ReadAsText());
        return document.RootElement.Clone();
    }

    private async Task<StreamingIssue> StoreIssueAsync()
    {
        var issue = new StreamingIssue { Id = Guid.NewGuid(), Title = "Casing", IsOpen = true, Number = 7 };

        var store = _host.Services.GetRequiredService<IDocumentStore>();
        await using var session = store.LightweightSession();
        session.Store(issue);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        return issue;
    }

    private async Task<Guid> StartPartyAsync()
    {
        var streamId = Guid.NewGuid();

        var store = _host.Services.GetRequiredService<IDocumentStore>();
        await using var session = store.LightweightSession();
        session.Events.StartStream(streamId,
            new StreamingQuestStarted("Fellowship"),
            new StreamingMembersJoined(["Frodo", "Sam"]));
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        return streamId;
    }
}

/// <summary>
///     The store's default serializer, which is camelCase.
/// </summary>
public class stream_results_json_casing_with_the_default_casing() : stream_results_json_casing(null,
    JsonNamingPolicy.CamelCase);

/// <summary>
///     A store configured with snake_case: neither the default camelCase nor <c>JsonSerializer</c>'s
///     PascalCase, so only the store's own serializer can produce it. Its own schema, because the stored
///     JSON of the other test classes is camelCase.
/// </summary>
public class stream_results_json_casing_with_a_configured_casing() : stream_results_json_casing(opts =>
{
    opts.DatabaseSchemaName = "polecat_aspnetcore_snake";
    opts.ConfigureSerialization(casing: Casing.SnakeCase);
}, JsonNamingPolicy.SnakeCaseLower);
