using System.Data.Common;
using JasperFx;
using Microsoft.Data.SqlClient;
using Polecat.Schema.Identity.Sequences;
using Polecat.Tests.Harness;
using Polecat.TestUtils;
using Weasel.Core.Migrations;

namespace Polecat.Tests.Schema;

public class LoggedDdlDoc
{
    public Guid Id { get; set; }
    public string Body { get; set; } = string.Empty;
}

public class LoggedDdlNumberedDoc
{
    public int Id { get; set; }
}

public class LoggedDdlReferencedDoc
{
    public Guid Id { get; set; }
}

public class LoggedDdlReferencingDoc
{
    public Guid Id { get; set; }
    public Guid ReferencedId { get; set; }
}

public record LoggedDdlEvent(string Name);

/// <summary>
///     #1214 (fisher#755): DDL a store applies on first use goes to the database's <c>MigrationLogger</c>, the same
///     as DDL from <c>ApplyAllConfiguredChangesToDatabaseAsync</c>.
/// </summary>
/// <remarks>
///     The first-use paths used to pass Weasel no logger, and Weasel replaces a missing one with a new
///     <see cref="DefaultMigrationLogger" /> over <see cref="Console.Out" />. So a store whose logger had been pointed
///     elsewhere still printed its DDL to stdout. The logger here is a <see cref="DefaultMigrationLogger" /> over a
///     <see cref="StringWriter" />, set after the store is built as an application would, and nothing calls
///     <c>ApplyAllConfiguredChangesToDatabaseAsync</c>: every object below comes from first use.
/// </remarks>
public class first_use_ddl_goes_to_the_migration_logger : IAsyncLifetime
{
    private readonly string _schema = "fudl_" + Guid.NewGuid().ToString("N")[..10];
    private readonly StringWriter _ddl = new();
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
            opts.Schema.For<LoggedDdlDoc>().FullTextIndex(x => x.Body);
            opts.Schema.For<LoggedDdlReferencedDoc>();
            opts.Schema.For<LoggedDdlReferencingDoc>().ForeignKey<LoggedDdlReferencedDoc>(x => x.ReferencedId);
        });

        _store.Database.MigrationLogger = new DefaultMigrationLogger(_ddl);

        return default;
    }

    public async ValueTask DisposeAsync()
    {
        _store.Dispose();
        await TestSchema.DropSchemaTablesAsync(_schema);
        await _ddl.DisposeAsync();
    }

    [Fact]
    public async Task a_document_tables_ddl_goes_to_the_logger()
    {
        await using (var session = _store.LightweightSession())
        {
            session.Store(new LoggedDdlReferencedDoc { Id = Guid.NewGuid() });
            await session.SaveChangesAsync(Ct);
        }

        _ddl.ToString().ShouldContain("pc_doc_loggedddlreferenceddoc");
    }

    [Fact]
    public async Task a_full_text_indexs_ddl_goes_to_the_logger()
    {
        await using (var session = _store.LightweightSession())
        {
            session.Store(new LoggedDdlDoc { Id = Guid.NewGuid(), Body = "words to index" });
            await session.SaveChangesAsync(Ct);
        }

        // The token table and the trigger that maintains it are two migrations of their own
        _ddl.ToString().ShouldContain("CREATE TRIGGER", Case.Insensitive);
    }

    [Fact]
    public async Task a_foreign_keys_ddl_goes_to_the_logger()
    {
        await using (var session = _store.LightweightSession())
        {
            var referenced = new LoggedDdlReferencedDoc { Id = Guid.NewGuid() };
            session.Store(referenced);
            await session.SaveChangesAsync(Ct);

            session.Store(new LoggedDdlReferencingDoc { Id = Guid.NewGuid(), ReferencedId = referenced.Id });
            await session.SaveChangesAsync(Ct);
        }

        _ddl.ToString().ShouldContain("FOREIGN KEY", Case.Insensitive);
    }

    [Fact]
    public async Task the_event_stores_ddl_goes_to_the_logger()
    {
        await using (var session = _store.LightweightSession())
        {
            session.Events.StartStream(Guid.NewGuid(), new LoggedDdlEvent("a"));
            await session.SaveChangesAsync(Ct);
        }

        _ddl.ToString().ShouldContain("pc_events");
        _ddl.ToString().ShouldContain("pc_streams");
    }

    /// <remarks>Created by the document table's ensure, before the sequence is first asked for an id.</remarks>
    [Fact]
    public async Task the_hilo_tables_ddl_goes_to_the_logger_from_a_numbered_documents_first_use()
    {
        await using (var session = _store.LightweightSession())
        {
            session.Store(new LoggedDdlNumberedDoc());
            await session.SaveChangesAsync(Ct);
        }

        _ddl.ToString().ShouldContain(HiloTable.TableName);
    }

    /// <remarks>
    ///     The Hi-Lo sequence ensures <c>pc_hilo</c> itself on a path of its own, here with no document table ensured
    ///     before it.
    /// </remarks>
    [Fact]
    public async Task the_hilo_tables_ddl_goes_to_the_logger_from_the_sequence()
    {
        await _store.Advanced.ResetHiloSequenceFloor<LoggedDdlNumberedDoc>(10);

        _ddl.ToString().ShouldContain(HiloTable.TableName);
    }
}

/// <summary>
///     #1214 (fisher#758): a first-use apply that fails is not remembered as done, whatever the application's
///     <c>MigrationLogger</c> does with the failure.
/// </summary>
/// <remarks>
///     Weasel rethrows a failed statement only for a <see cref="DefaultMigrationLogger" />. Any other logger is
///     handed the failure through <see cref="IMigrationLogger.OnFailure" /> and the migration carries on, so a
///     logger that only records it let the ensure finish and remember the object as created. Each test here blocks
///     a first-use CREATE with a sequence of the same name, then checks that the save fails with the DDL's own error
///     rather than a later "invalid object name", and that once the blocker is gone the next attempt creates the
///     object rather than trusting a memo.
/// </remarks>
public class a_first_use_ddl_failure_is_not_swallowed_by_a_custom_migration_logger : IAsyncLifetime
{
    private readonly string _schema = "fudf_" + Guid.NewGuid().ToString("N")[..10];
    private readonly RecordingMigrationLogger _logger = new();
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
        });

        _store.Database.MigrationLogger = _logger;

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
    public async Task a_document_table()
    {
        await blockAsync("pc_doc_loggedddldoc");

        var failure = await Should.ThrowAsync<Exception>(() => storeDocumentAsync());
        failure.ToString().ShouldContain("There is already an object named 'pc_doc_loggedddldoc'");
        _logger.Failures.ShouldNotBeEmpty();

        await unblockAsync("pc_doc_loggedddldoc");
        await storeDocumentAsync();
    }

    [Fact]
    public async Task the_event_store()
    {
        await blockAsync("pc_streams");

        var failure = await Should.ThrowAsync<Exception>(() => startStreamAsync());
        failure.ToString().ShouldContain("There is already an object named 'pc_streams'");
        _logger.Failures.ShouldNotBeEmpty();

        await unblockAsync("pc_streams");
        await startStreamAsync();
    }

    [Fact]
    public async Task the_hilo_table()
    {
        await blockAsync(HiloTable.TableName);

        var failure = await Should.ThrowAsync<Exception>(
            () => _store.Advanced.ResetHiloSequenceFloor<LoggedDdlNumberedDoc>(10));
        failure.ToString().ShouldContain($"There is already an object named '{HiloTable.TableName}'");
        _logger.Failures.ShouldNotBeEmpty();

        await unblockAsync(HiloTable.TableName);
        await _store.Advanced.ResetHiloSequenceFloor<LoggedDdlNumberedDoc>(10);
    }

    private async Task storeDocumentAsync()
    {
        await using var session = _store.LightweightSession();
        session.Store(new LoggedDdlDoc { Id = Guid.NewGuid(), Body = "x" });
        await session.SaveChangesAsync(Ct);
    }

    private async Task startStreamAsync()
    {
        await using var session = _store.LightweightSession();
        session.Events.StartStream(Guid.NewGuid(), new LoggedDdlEvent("a"));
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
    private sealed class RecordingMigrationLogger : IMigrationLogger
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
