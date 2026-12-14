using System.Data.Common;
using JasperFx;
using Microsoft.Data.SqlClient;
using Polecat.Tests.Harness;
using Polecat.TestUtils;
using Weasel.Core.Migrations;

namespace Polecat.Tests.Schema;

public record SwallowedApplyEvent(string Name);

/// <summary>
///     #1215 (fisher#759): an explicit apply whose failure the migration logger swallowed does not let first use skip
///     the event store's check.
/// </summary>
/// <remarks>
///     <para>
///         A completed <c>ApplyAllConfiguredChangesToDatabaseAsync</c> marks the event store ensured, so the first
///         save after <c>ApplyAllDatabaseChangesOnStartup()</c> does not read the catalog again (#1095). Weasel
///         rethrows a failed statement only for a <see cref="DefaultMigrationLogger" />. With any other logger the
///         apply carries on and returns as if it had worked, so the event store was marked ensured without
///         <c>pc_streams</c>, and every later append failed with "Invalid object name" until the process restarted.
///         <c>StoreOptions.MigrationLogger</c> puts the application's logger under every database's apply.
///     </para>
///     <para>
///         An explicit apply keeps Weasel's contract, so it still swallows here. What it no longer does is vouch for
///         the schema: under such a logger, an apply that changed anything leaves the first-use checks to run.
///     </para>
/// </remarks>
public class an_explicit_apply_a_logger_swallowed_is_not_trusted : IAsyncLifetime
{
    private readonly string _schema = "eaps_" + Guid.NewGuid().ToString("N")[..10];
    private readonly SwallowingMigrationLogger _logger = new();
    private DocumentStore _store = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask InitializeAsync()
    {
        _store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = _schema;
            opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.Events.AddEventType<SwallowedApplyEvent>();
            opts.MigrationLogger = _logger;
        });

        return default;
    }

    public async ValueTask DisposeAsync()
    {
        _store.Dispose();
        await executeAsync($"""
                            DECLARE @sql nvarchar(max) = N'';
                            SELECT @sql = @sql + 'DROP SEQUENCE [{_schema}].[' + name + '];'
                            FROM sys.sequences WHERE schema_id = SCHEMA_ID('{_schema}');
                            EXEC sp_executesql @sql;
                            """);
        await TestSchema.DropSchemaTablesAsync(_schema);
    }

    [Fact]
    public async Task the_event_store_is_checked_again_on_first_use()
    {
        await blockAsync("pc_streams");

        // Swallowed by the logger, as Weasel's contract says
        await _store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);
        _logger.Failures.ShouldNotBeEmpty();

        await unblockAsync("pc_streams");

        await using var session = _store.LightweightSession();
        session.Events.StartStream(Guid.NewGuid(), new SwallowedApplyEvent("a"));
        await session.SaveChangesAsync(Ct);
    }

    /// <summary>
    ///     An object of another kind with the table's name: invisible to Weasel's look for an existing table, so the
    ///     migration still tries to CREATE it, and the CREATE fails.
    /// </summary>
    private Task blockAsync(string name) => executeAsync($"""
                                                          IF SCHEMA_ID('{_schema}') IS NULL EXEC('CREATE SCHEMA [{_schema}]');
                                                          EXEC('CREATE SEQUENCE [{_schema}].[{name}] AS int START WITH 1');
                                                          """);

    private Task unblockAsync(string name) => executeAsync($"DROP SEQUENCE [{_schema}].[{name}];");

    private static async Task executeAsync(string sql)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(Ct);
    }

    /// <summary>Records every failure and swallows it, as a logger that only reports would.</summary>
    private sealed class SwallowingMigrationLogger : IMigrationLogger
    {
        public List<Exception> Failures { get; } = [];

        public void SchemaChange(string sql)
        {
        }

        public void OnFailure(DbCommand command, Exception ex)
        {
            lock (Failures)
            {
                Failures.Add(ex);
            }
        }
    }
}
