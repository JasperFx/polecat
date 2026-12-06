using JasperFx;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Polecat.TestUtils;
using Weasel.SqlServer;

namespace Polecat.Tests.Schema;

/// <summary>
///     #1180, the port of marten#6196 (#6194). <c>PolecatActivator</c> ran the <c>IInitialData</c> seeders after the
///     startup migration whatever happened to it, and nothing read the failure mode from
///     <c>JasperFxOptions.ActiveProfile</c>. Under <c>ContinueOnFailures</c> a replica that lost the migration lock
///     came back from the apply as if it had finished, and seeded a schema another node was still migrating. The
///     activator is now JasperFx's <c>StoreActivator</c>: the lost lock reaches it as a failure, which it logs, and
///     startup continues without seeding. Under <c>FailFast</c>, startup aborts.
/// </summary>
[Collection("integration")]
public class a_lost_migration_lock_skips_the_seeders
{
    private const string Schema = "gh1180_lost_lock";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static async Task<SqlConnection> holdTheMigrationLockAsync()
    {
        // A fresh schema, so the migration has work to do and asks for the lock
        using (var cleaner = DocumentStore.For(opts =>
               {
                   opts.ConnectionString = ConnectionSource.ConnectionString;
                   opts.DatabaseSchemaName = Schema;
                   opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
               }))
        {
            await cleaner.Advanced.Clean.CompletelyRemoveAllAsync(Token);
        }

        // Another node, mid-migration
        var holder = new SqlConnection(ConnectionSource.ConnectionString);
        await holder.OpenAsync(Token);
        (await holder.TryGetGlobalLock($"polecat:migrate:{Schema}", cancellation: Token)).ShouldBeTrue();
        return holder;
    }

    private static IHostBuilder hostWith(RecordingSeeder seeder, RecordingLoggerProvider logs,
        Action<IServiceCollection>? jasperFx = null, Action<StoreOptions>? configure = null)
        => Host.CreateDefaultBuilder()
            .ConfigureLogging(x => x.AddProvider(logs))
            .ConfigureServices(services =>
            {
                jasperFx?.Invoke(services);

                services.AddPolecat(opts =>
                    {
                        opts.ConnectionString = ConnectionSource.ConnectionString;
                        opts.DatabaseSchemaName = Schema;
                        opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
                        opts.Schema.For<LostLockTarget>();

                        // Short, so a lost lock is lost quickly
                        opts.StartupMigrationLockTimeout = TimeSpan.FromMilliseconds(250);

                        opts.InitialData.Add(seeder);
                        configure?.Invoke(opts);
                    })
                    .ApplyAllDatabaseChangesOnStartup();
            });

    [Fact]
    public async Task continue_on_failures_starts_without_seeding_when_another_node_holds_the_lock()
    {
        await using var holder = await holdTheMigrationLockAsync();

        var seeder = new RecordingSeeder();
        var logs = new RecordingLoggerProvider();

        using var host = await hostWith(seeder, logs,
                configure: opts => opts.ResourceMigrationFailureMode = ResourceMigrationFailureMode.ContinueOnFailures)
            .StartAsync(Token);

        seeder.Populated.ShouldBe(0);
        logs.Messages.ShouldContain(x => x.Level == LogLevel.Error && x.Message.Contains("Skipping initial data"));
    }

    [Fact]
    public async Task the_failure_mode_comes_from_the_jasperfx_profile()
    {
        await using var holder = await holdTheMigrationLockAsync();

        var seeder = new RecordingSeeder();
        var logs = new RecordingLoggerProvider();

        using var host = await hostWith(seeder, logs, jasperFx: services => services.AddJasperFx(opts =>
            {
                opts.Development.ResourceMigrationFailureMode = ResourceMigrationFailureMode.ContinueOnFailures;
                opts.Production.ResourceMigrationFailureMode = ResourceMigrationFailureMode.ContinueOnFailures;
            }))
            .StartAsync(Token);

        seeder.Populated.ShouldBe(0);
        host.Services.GetRequiredService<IDocumentStore>().Options.ResourceMigrationFailureMode
            .ShouldBe(ResourceMigrationFailureMode.ContinueOnFailures);
    }

    [Fact]
    public async Task fail_fast_aborts_startup_when_another_node_holds_the_lock()
    {
        await using var holder = await holdTheMigrationLockAsync();

        var seeder = new RecordingSeeder();

        await Should.ThrowAsync<Exception>(async () =>
        {
            using var host = await hostWith(seeder, new RecordingLoggerProvider()).StartAsync(Token);
        });

        seeder.Populated.ShouldBe(0);
    }

    [Fact]
    public async Task without_contention_the_migration_runs_and_the_seeders_run()
    {
        (await holdTheMigrationLockAsync()).Dispose();

        var seeder = new RecordingSeeder();

        using var host = await hostWith(seeder, new RecordingLoggerProvider(),
                configure: opts => opts.ResourceMigrationFailureMode = ResourceMigrationFailureMode.ContinueOnFailures)
            .StartAsync(Token);

        seeder.Populated.ShouldBe(1);
    }

    [Fact]
    public void the_store_setting_defaults_to_fail_fast()
    {
        new StoreOptions().ResourceMigrationFailureMode.ShouldBe(ResourceMigrationFailureMode.FailFast);
    }

    public class LostLockTarget
    {
        public Guid Id { get; set; }
    }

    private sealed class RecordingSeeder : IInitialData
    {
        public int Populated;

        public Task Populate(IDocumentStore store, CancellationToken cancellation)
        {
            Interlocked.Increment(ref Populated);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public List<(LogLevel Level, string Message)> Messages { get; } = [];

        public ILogger CreateLogger(string categoryName) => new Logger(this);

        public void Dispose()
        {
        }

        private sealed class Logger(RecordingLoggerProvider parent) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                lock (parent.Messages)
                {
                    parent.Messages.Add((logLevel, formatter(state, exception)));
                }
            }
        }
    }
}
