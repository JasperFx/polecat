using System.Net;
using System.Net.Sockets;
using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Projections;
using JasperFx.Events.Projections.Definitions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Polecat.Projections;

namespace Polecat.Tests.CommandLine;

public record ParcelWeighed(int Grams);

public partial class ParcelWeight
{
    public Guid Id { get; set; }
    public int Grams { get; set; }

    public void Apply(ParcelWeighed e) => Grams = e.Grams;
}

public partial class ParcelWeighings
{
    public Guid Id { get; set; }
    public int Count { get; set; }

    public void Apply(ParcelWeighed _) => Count++;
}

/// <summary>
///     jasperfx#1575: <c>projections fingerprint</c>, the check that runs in CI. A Polecat store answers it with its
///     inline projections as well as its async ones, and without connecting to its database.
/// </summary>
/// <remarks>
///     The "server" is a socket that never answers. A connection attempt fails, and it also stays pending on the
///     socket, so one whose exception was swallowed shows too.
/// </remarks>
public class projection_definitions_without_a_database : IDisposable
{
    private static readonly string[] Both = [nameof(ParcelWeight), nameof(ParcelWeighings)];

    private readonly string _lockFile = Path.Combine(Path.GetTempPath(), $"projections-{Guid.NewGuid():N}.lock.json");
    private readonly TcpListener _server = new(IPAddress.Loopback, 0);

    public projection_definitions_without_a_database() => _server.Start();

    public void Dispose()
    {
        _server.Stop();
        File.Delete(_lockFile);
    }

    private IHostBuilder aHost(bool withInline = true) => Host.CreateDefaultBuilder()
        .ConfigureServices(services => services.AddPolecat(opts =>
        {
            var port = ((IPEndPoint)_server.LocalEndpoint).Port;
            opts.ConnectionString =
                $"Server=127.0.0.1,{port};Database=nowhere;Integrated Security=false;User Id=nobody;Password=unused;Connect Timeout=1;Encrypt=false";
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            if (withInline) opts.Projections.Snapshot<ParcelWeight>(SnapshotLifecycle.Inline);
            opts.Projections.Snapshot<ParcelWeighings>(SnapshotLifecycle.Async);
        }));

    [Fact]
    public void the_store_lists_its_inline_projections_as_well_as_its_async_ones()
    {
        using var host = aHost().Build();
        var store = host.Services.GetServices<IEventStore>().Single();

        var definitions = store.ProjectionDefinitions();

        definitions.Select(x => x.Name).ShouldBe(Both, ignoreOrder: true);
        definitions.Single(x => x.Name == nameof(ParcelWeight))
            .Components[DefinitionKeys.Lifecycle].ShouldBe(nameof(ProjectionLifecycle.Inline));
        _server.Pending().ShouldBeFalse();
    }

    [Fact]
    public async Task write_and_check_the_lock_file_without_connecting()
    {
        (await aHost().RunJasperFxCommands(["projections", "fingerprint", "--write", _lockFile])).ShouldBe(0);

        ProjectionDefinitionLock.ReadFrom(_lockFile).Entries.Select(x => x.Definition.Name)
            .ShouldBe(Both, ignoreOrder: true);

        (await aHost().RunJasperFxCommands(["projections", "fingerprint", "--check", _lockFile])).ShouldBe(0);

        // A build whose inline projection is gone no longer matches
        (await aHost(withInline: false).RunJasperFxCommands(["projections", "fingerprint", "--check", _lockFile]))
            .ShouldNotBe(0);

        _server.Pending().ShouldBeFalse();
    }
}
