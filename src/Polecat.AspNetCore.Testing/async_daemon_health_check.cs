using JasperFx;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Polecat;
using Polecat.Events.Daemon;
using Polecat.Projections;
using Polecat.TestUtils;
using Shouldly;
using Xunit;

namespace Polecat.AspNetCore.Testing;

public record LagTripStarted;

public partial class LagTrip
{
    public Guid Id { get; set; }
}

public partial class LagTripProjection: SingleStreamProjection<LagTrip, Guid>
{
    public static LagTrip Create(IEvent<LagTripStarted> e) => new() { Id = e.StreamId };
}

public partial class LagTripTally
{
    public Guid Id { get; set; }
}

/// <summary>Keeps running while <see cref="LagTripProjection" /> is stopped, so the high-water agent does too.</summary>
public partial class LagTripTallyProjection: SingleStreamProjection<LagTripTally, Guid>
{
    public static LagTripTally Create(IEvent<LagTripStarted> e) => new() { Id = e.StreamId };
}

public interface ILagStore: IDocumentStore;

/// <summary>
///     #1190 (parity with Marten's <c>AddMartenAsyncDaemonHealthCheck</c>): the projection-lag health check, driven
///     by a real daemon.
/// </summary>
/// <remarks>
///     <para>
///         A shard is made to lag by stopping it and appending past it, then waiting for the high-water mark to reach
///         the new events, so nothing here sleeps and nothing writes a progression row by hand. The clock is the one
///         thing faked, and only on the check's side.
///     </para>
///     <para>
///         The daemon is built from the store rather than hosted. A hosted coordinator restarts a stopped shard on its
///         next leadership poll, and the daemon stops its high-water agent when its last shard stops, which is why a
///         second projection keeps running beside the one that lags.
///     </para>
/// </remarks>
public class async_daemon_health_check: IAsyncLifetime
{
    private const int MaxEventLag = 5;
    private static readonly TimeSpan Generous = TimeSpan.FromSeconds(60);

    private IProjectionDaemon? _daemon;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string UniqueSchema() => "lag_hc_" + Guid.NewGuid().ToString("N")[..8];

    private static string LaggingShard => "LagTrip:All";
    private static string RunningShard => "LagTripTally:All";

    private static string DefaultName => nameof(AsyncDaemonHealthCheckExtensions.AsyncDaemonHealthCheck);

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        if (_daemon != null)
        {
            await _daemon.StopAllAsync();
            _daemon.Dispose();
        }
    }

    private static void configure(StoreOptions opts)
    {
        opts.ConnectionString = ConnectionSource.ConnectionString;
        opts.DatabaseSchemaName = UniqueSchema();
        opts.AutoCreateSchemaObjects = AutoCreate.All;
        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
        opts.Projections.Add<LagTripProjection>(ProjectionLifecycle.Async);
        opts.Projections.Add<LagTripTallyProjection>(ProjectionLifecycle.Async);
    }

    // Built, never started: no hosted daemon runs, so the one this test builds is the only one
    private static IHost buildHost(Action<IServiceCollection> configureServices) =>
        Host.CreateDefaultBuilder().ConfigureServices(configureServices).Build();

    private static async Task appendTripsAsync(IDocumentStore store, int count)
    {
        await using var session = store.LightweightSession();
        for (var i = 0; i < count; i++)
        {
            session.Events.StartStream<LagTrip>(Guid.NewGuid(), new LagTripStarted());
        }

        await session.SaveChangesAsync(Ct);
    }

    private async Task runTheDaemonAsync(IDocumentStore store)
    {
        var documentStore = (DocumentStore)store;
        await documentStore.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        _daemon = await documentStore.BuildProjectionDaemonAsync();
        await _daemon.StartAllAsync();

        await appendTripsAsync(store, 1);
        await documentStore.Database.WaitForNonStaleProjectionDataAsync(Generous);
    }

    /// <summary>
    ///     Appends while <see cref="LaggingShard" /> is stopped, and waits until the high-water mark and
    ///     <see cref="RunningShard" /> have both reached the new events. Only the stopped shard is behind after that.
    /// </summary>
    private async Task appendPastTheStoppedShardAsync(IDocumentStore store, int events)
    {
        await appendTripsAsync(store, events);

        var highest = await ((DocumentStore)store).Database.FetchHighestEventSequenceNumber(Ct);
        await _daemon!.Tracker.WaitForHighWaterMark(highest, Generous);
        await _daemon.Tracker.WaitForShardState(RunningShard, highest, Generous);
    }

    private static async Task<HealthReportEntry> probeAsync(IHost host, string name)
    {
        var report = await host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync(Ct);
        return report.Entries[name];
    }

    [Fact]
    public async Task healthy_while_every_shard_keeps_up()
    {
        using var host = buildHost(services =>
        {
            services.AddPolecat(configure);

            #region sample_polecat_async_daemon_health_check

            services.AddHealthChecks().AddPolecatAsyncDaemonHealthCheck(maxEventLag: 500);

            #endregion
        });

        var store = host.Services.GetRequiredService<IDocumentStore>();
        await runTheDaemonAsync(store);

        await appendTripsAsync(store, 10);
        await ((DocumentStore)store).Database.WaitForNonStaleProjectionDataAsync(Generous);

        var entry = await probeAsync(host, DefaultName);
        entry.Status.ShouldBe(HealthStatus.Healthy);
        entry.Tags.ShouldContain("AsyncDaemon");
    }

    [Fact]
    public async Task unhealthy_when_a_shard_falls_behind_by_the_threshold()
    {
        using var host = buildHost(services =>
        {
            services.AddPolecat(configure);
            services.AddHealthChecks().AddPolecatAsyncDaemonHealthCheck(maxEventLag: MaxEventLag);
        });

        var store = host.Services.GetRequiredService<IDocumentStore>();
        await runTheDaemonAsync(store);
        await _daemon!.StopAgentAsync(LaggingShard);

        // One event short of the threshold is still healthy
        await appendPastTheStoppedShardAsync(store, MaxEventLag - 1);
        (await probeAsync(host, DefaultName)).Status.ShouldBe(HealthStatus.Healthy);

        // At the threshold it is not, and only the stopped shard is named
        await appendPastTheStoppedShardAsync(store, 1);
        var entry = await probeAsync(host, DefaultName);
        entry.Status.ShouldBe(HealthStatus.Unhealthy);
        entry.Description.ShouldBe(
            $"Unhealthy: Async projection sequence is more than {MaxEventLag} events behind for projection(s): {LaggingShard}");

        // Restarted, the shard catches up and the check is healthy again
        await _daemon.StartAgentAsync(LaggingShard, Ct);
        await ((DocumentStore)store).Database.WaitForNonStaleProjectionDataAsync(Generous);
        (await probeAsync(host, DefaultName)).Status.ShouldBe(HealthStatus.Healthy);
    }

    [Fact]
    public async Task with_a_lag_time_unhealthy_only_once_the_shard_has_sat_still_that_long()
    {
        var clock = new SettableTimeProvider(DateTimeOffset.UtcNow);

        using var host = buildHost(services =>
        {
            // The check's clock. Polecat's daemon does not take its time from the container.
            services.AddSingleton<TimeProvider>(clock);
            services.AddPolecat(configure);

            #region sample_polecat_async_daemon_health_check_with_same_lag_time

            services.AddHealthChecks()
                .AddPolecatAsyncDaemonHealthCheck(maxEventLag: 5, maxSameLagTime: TimeSpan.FromSeconds(30));

            #endregion
        });

        var store = host.Services.GetRequiredService<IDocumentStore>();
        await runTheDaemonAsync(store);
        await _daemon!.StopAgentAsync(LaggingShard);
        await appendPastTheStoppedShardAsync(store, MaxEventLag * 2);

        // Lagging, but the first check to see it lagging only starts the clock
        (await probeAsync(host, DefaultName)).Status.ShouldBe(HealthStatus.Healthy);

        // Probed more often than the lag time, it is still counted from that first check
        clock.Advance(TimeSpan.FromSeconds(20));
        (await probeAsync(host, DefaultName)).Status.ShouldBe(HealthStatus.Healthy);

        clock.Advance(TimeSpan.FromSeconds(10));
        var entry = await probeAsync(host, DefaultName);
        entry.Status.ShouldBe(HealthStatus.Unhealthy);
        entry.Description.ShouldBe(
            $"Unhealthy: Async projection sequence is more than {MaxEventLag} events behind with same sequence for more than 00:00:30 for projection(s): {LaggingShard}");
    }

    [Fact]
    public async Task a_store_from_AddPolecatStore_gets_its_own_check()
    {
        using var host = buildHost(services =>
        {
            services.AddPolecatStore<ILagStore>(configure);

            #region sample_polecat_async_daemon_health_check_for_a_separate_store

            // Registered as "AsyncDaemonHealthCheck:ILagStore"
            services.AddHealthChecks().AddPolecatAsyncDaemonHealthCheck<ILagStore>(maxEventLag: 5);

            #endregion
        });

        var store = host.Services.GetRequiredService<ILagStore>();
        await runTheDaemonAsync(store);
        await _daemon!.StopAgentAsync(LaggingShard);
        await appendPastTheStoppedShardAsync(store, MaxEventLag);

        var entry = await probeAsync(host, AsyncDaemonHealthCheckExtensions.AsyncDaemonHealthCheckNameFor<ILagStore>());
        entry.Exception.ShouldBeNull();
        entry.Status.ShouldBe(HealthStatus.Unhealthy);
        entry.Description.ShouldNotBeNull().ShouldEndWith(LaggingShard);
        entry.Tags.ShouldContain(nameof(ILagStore));
    }

    /// <summary>
    ///     Under <c>UseTenantPartitionedEvents</c> a shard writes one row per tenant, <c>LagTrip:All:tenant</c>, and the
    ///     daemon keeps one mark per tenant, <c>HighWaterMark:tenant</c>. Each tenant's shard is measured against its
    ///     own tenant's mark. The rows are written by hand here, because what is under test is how the check reads
    ///     those names, and partitioned event tables are not something this project's tests set up.
    /// </summary>
    [Fact]
    public async Task a_per_tenant_shard_is_measured_against_its_own_tenants_mark()
    {
        using var host = buildHost(services =>
        {
            services.AddPolecat(configure);
            services.AddHealthChecks().AddPolecatAsyncDaemonHealthCheck(maxEventLag: MaxEventLag);
        });

        var store = (DocumentStore)host.Services.GetRequiredService<IDocumentStore>();
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        await using var conn = new Microsoft.Data.SqlClient.SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            INSERT INTO {store.Options.EventGraph.ProgressionTableName} (name, last_seq_id) VALUES
                ('HighWaterMark:tenant_a', 10), ('LagTrip:All:tenant_a', 9),
                ('HighWaterMark:tenant_b', 100), ('LagTrip:All:tenant_b', 0);
            """;
        await cmd.ExecuteNonQueryAsync(Ct);

        // tenant_a is one behind its own mark, and tenant_b is a hundred behind its own
        var entry = await probeAsync(host, DefaultName);
        entry.Status.ShouldBe(HealthStatus.Unhealthy);
        entry.Description.ShouldBe(
            $"Unhealthy: Async projection sequence is more than {MaxEventLag} events behind for projection(s): LagTrip:All:tenant_b");
    }

    private sealed class SettableTimeProvider(DateTimeOffset now): TimeProvider
    {
        private DateTimeOffset _now = now;

        public void Advance(TimeSpan by) => _now = _now.Add(by);

        public override DateTimeOffset GetUtcNow() => _now;
    }
}
