using Alba;
using Microsoft.Extensions.DependencyInjection;
using Shouldly;
using Xunit;

namespace Polecat.AspNetCore.Testing;

public class streaming_result_types_tests : IAsyncLifetime
{
    private IAlbaHost _host = null!;

    public async ValueTask InitializeAsync()
    {
        _host = await AlbaHost.For(TestApp.CreateBuilder(), TestApp.Configure);

        // Ensure schema is created and clean documents for a fresh start
        var store = (DocumentStore)_host.Services.GetRequiredService<IDocumentStore>();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync();
        await store.Advanced.CleanAllDocumentsAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await _host.DisposeAsync();
    }

    /// <summary>
    ///     #801: StreamMany runs its query on the first read, before it sets the status or writes a byte,
    ///     so a query that fails still fails the request rather than sending a 200 with a broken body.
    /// </summary>
    [Fact]
    public async Task stream_many_fails_a_refused_query_before_writing_anything()
    {
        var ex = await Should.ThrowAsync<Exception>(() => _host.Scenario(s =>
        {
            s.Get.Url("/api/issues-refused");
            s.StatusCodeShouldBe(500);
        }));

        ex.ToString().ShouldContain("BadLinqExpressionException");
    }

}
