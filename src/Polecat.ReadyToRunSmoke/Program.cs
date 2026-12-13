// #1189: ReadyToRun smoke for runtime-async. See the csproj header. Run by the ReadyToRunSmoke Nuke target after
// `dotnet publish -f net11.0 -p:PublishReadyToRun=true`, with the expect-ready-to-run argument.
using System.Reflection;
using System.Reflection.PortableExecutable;
using JasperFx;
using JasperFx.Events.Projections;
using Polecat;
using Polecat.AspNetCore;
using Polecat.EntityFrameworkCore;
using Polecat.Linq;
using Polecat.Projections;
using Polecat.ReadyToRunSmoke;

var expectReadyToRun = args.Contains("expect-ready-to-run");
var failures = new List<string>();

var connectionString =
    Environment.GetEnvironmentVariable("POLECAT_TESTING_DATABASE")
    ?? "Server=localhost,11433;User Id=sa;Password=P@55w0rd;Timeout=5;MultipleActiveResultSets=True;Initial Catalog=master;Encrypt=False";

try
{
    await using var store = DocumentStore.For(opts =>
    {
        opts.ConnectionString = connectionString;
        opts.DatabaseSchemaName = "ready_to_run_smoke";
        opts.AutoCreateSchemaObjects = AutoCreate.All;
        opts.Projections.Add<TallyProjection>(ProjectionLifecycle.Inline);
    });

    await store.Advanced.Clean.CompletelyRemoveAllAsync();

    // Documents: a write, a load, a LINQ query
    var docId = Guid.NewGuid();
    await using (var session = store.LightweightSession())
    {
        session.Store(new Widget { Id = docId, Name = "ready-to-run", Size = 3 });
        session.Store(new Widget { Id = Guid.NewGuid(), Name = "other", Size = 7 });
        await session.SaveChangesAsync();
    }

    await using (var query = store.QuerySession())
    {
        var loaded = await query.LoadAsync<Widget>(docId);
        if (loaded?.Name != "ready-to-run") failures.Add($"LoadAsync returned '{loaded?.Name}'");

        var big = await query.Query<Widget>().Where(x => x.Size > 5).Select(x => x.Name).ToListAsync();
        if (big.Count != 1 || big[0] != "other") failures.Add($"LINQ returned [{string.Join(", ", big)}]");

        var total = await query.Query<Widget>().SumAsync(x => x.Size);
        if (total != 10) failures.Add($"SumAsync returned {total}");
    }

    // Events: an append with an inline projection, a fetch and a live aggregation
    var streamId = Guid.NewGuid();
    await using (var session = store.LightweightSession())
    {
        session.Events.StartStream<Tally>(streamId, new Counted(2), new Counted(5));
        await session.SaveChangesAsync();
    }

    await using (var query = store.QuerySession())
    {
        var events = await query.Events.FetchStreamAsync(streamId);
        if (events.Count != 2) failures.Add($"FetchStreamAsync returned {events.Count} events");

        var inline = await query.LoadAsync<Tally>(streamId);
        if (inline?.Total != 7) failures.Add($"the inline projection wrote {inline?.Total}");

        var live = await query.Events.AggregateStreamAsync<Tally>(streamId);
        if (live?.Total != 7) failures.Add($"AggregateStreamAsync returned {live?.Total}");
    }

    await store.Advanced.Clean.CompletelyRemoveAllAsync();
}
catch (Exception e)
{
    failures.Add(e.ToString());
}

if (expectReadyToRun)
{
    foreach (var assembly in new[]
             {
                 typeof(DocumentStore).Assembly, typeof(StreamEvents).Assembly, typeof(EfCoreDbContextFactory).Assembly
             })
    {
        var name = assembly.GetName().Name;
        using var pe = new PEReader(File.OpenRead(assembly.Location));
        var readyToRun = pe.PEHeaders.CorHeader!.ManagedNativeHeaderDirectory.Size > 0;
        if (!readyToRun) failures.Add($"{name} is not a ReadyToRun image");

        // MethodImplAttributes.Async (0x2000) marks a runtime-async method
        var runtimeAsync = assembly.GetTypes()
            .SelectMany(t => t.GetMethods(BindingFlags.DeclaredOnly | BindingFlags.Instance | BindingFlags.Static |
                                          BindingFlags.Public | BindingFlags.NonPublic))
            .Count(m => ((int)m.MethodImplementationFlags & 0x2000) != 0);

        Console.WriteLine($"{name}: ReadyToRun={readyToRun}, runtime-async methods={runtimeAsync}");

#if POLECAT_RUNTIME_ASYNC
        if (runtimeAsync == 0) failures.Add($"{name} has no runtime-async methods");
#endif
    }
}

if (failures.Count > 0)
{
    Console.Error.WriteLine("ReadyToRun smoke FAILED:");
    foreach (var failure in failures) Console.Error.WriteLine("  " + failure);
    return 1;
}

Console.WriteLine("ReadyToRun smoke passed");
return 0;

namespace Polecat.ReadyToRunSmoke
{
    public class Widget
    {
        public Guid Id { get; set; }
        public string Name { get; set; } = "";
        public int Size { get; set; }
    }

    public record Counted(int Amount);

    public class Tally
    {
        public Guid Id { get; set; }
        public int Total { get; set; }
    }

    public partial class TallyProjection : SingleStreamProjection<Tally, Guid>
    {
        public Tally Create(Counted counted) => new() { Total = counted.Amount };

        public void Apply(Counted counted, Tally tally) => tally.Total += counted.Amount;
    }
}
