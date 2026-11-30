using Microsoft.Data.SqlClient;
using Polecat.Events.Schema;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Daemon;

/// <summary>
///     #1167 (jasperfx#1321, marten#6212): the storage of a rebuild by identity, shipped with the 6.0 major so the
///     schema change does not arrive in a minor. Nothing writes it yet; these pin that it is created, that an
///     existing database is migrated to it, and that it is the same whatever the configuration.
/// </summary>
public class rebuild_by_identity_storage_tests : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Schema => theStore.Options.DatabaseSchemaName;

    [Fact]
    public async Task a_new_database_gets_both_tables_and_the_progression_columns()
    {
        ConfigureStore(_ => { });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        (await ColumnsAsync(RebuildPlanTable.TableName)).ShouldBe(
            ["shard_name", "tenant_id", "ceiling", "total", "completed", "failed", "status", "started_at", "last_page_at"],
            ignoreOrder: true);

        (await ColumnsAsync(RebuildQueueTable.TableName)).ShouldBe(
            ["shard_name", "tenant_id", "ordinal", "stream_id", "status", "attempts", "last_error"],
            ignoreOrder: true);

        (await PrimaryKeyAsync(RebuildPlanTable.TableName)).ShouldBe(["shard_name", "tenant_id"]);
        (await PrimaryKeyAsync(RebuildQueueTable.TableName)).ShouldBe(["shard_name", "tenant_id", "ordinal"]);

        var progression = await ColumnsAsync(EventProgressionTable.TableName);
        progression.ShouldContain("mode");
        progression.ShouldContain("rebuild_threshold");
        (await TypeOfAsync(EventProgressionTable.TableName, "rebuild_threshold")).ShouldBe("bigint");

        // Nullable with a default, the shape Marten's and Fisher's progression tables have
        (await ScalarAsync<bool>($"SELECT is_nullable FROM sys.columns WHERE object_id = OBJECT_ID(N'[{Schema}].[{EventProgressionTable.TableName}]') AND name = N'mode'")).ShouldBeTrue();
        (await ScalarAsync<bool>($"SELECT is_nullable FROM sys.columns WHERE object_id = OBJECT_ID(N'[{Schema}].[{EventProgressionTable.TableName}]') AND name = N'rebuild_threshold'")).ShouldBeTrue();

        // Empty on a store that never rebuilds by identity
        (await ScalarAsync<int>($"SELECT COUNT(*) FROM [{Schema}].[{RebuildPlanTable.TableName}]")).ShouldBe(0);
        (await ScalarAsync<int>($"SELECT COUNT(*) FROM [{Schema}].[{RebuildQueueTable.TableName}]")).ShouldBe(0);

        await theDatabase.AssertDatabaseMatchesConfigurationAsync(Ct);
    }

    [Fact]
    public async Task a_progression_row_written_now_reads_none_and_zero()
    {
        ConfigureStore(_ => { });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        await ExecAsync($"INSERT INTO [{Schema}].[{EventProgressionTable.TableName}] (name, last_seq_id) VALUES ('Fresh:All', 5);");

        (await ScalarAsync<string>($"SELECT mode FROM [{Schema}].[{EventProgressionTable.TableName}] WHERE name = 'Fresh:All'"))
            .ShouldBe("none");
        (await ScalarAsync<long>($"SELECT rebuild_threshold FROM [{Schema}].[{EventProgressionTable.TableName}] WHERE name = 'Fresh:All'"))
            .ShouldBe(0);
    }

    /// <summary>
    ///     A database built by Polecat 5.x or 6.0.0-rc.3: no rebuild tables, and a progression table without the two
    ///     columns that already holds rows. Applying the schema adds both, and the rows it already had read
    ///     <c>'none'</c> and <c>0</c> rather than NULL: the columns are nullable, as Marten's and Fisher's are, so
    ///     only the <c>WITH VALUES</c> on their <c>ADD</c> fills those rows.
    /// </summary>
    [Fact]
    public async Task an_existing_database_is_migrated_and_its_progression_rows_read_none_and_zero()
    {
        ConfigureStore(_ => { });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        await ExecAsync($"""
                         DROP TABLE [{Schema}].[{RebuildPlanTable.TableName}];
                         DROP TABLE [{Schema}].[{RebuildQueueTable.TableName}];

                         DECLARE @sql nvarchar(max) = N'';
                         SELECT @sql += N'ALTER TABLE [{Schema}].[{EventProgressionTable.TableName}] DROP CONSTRAINT ' + QUOTENAME(dc.name) + N';'
                         FROM sys.default_constraints dc
                         INNER JOIN sys.columns c ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
                         WHERE dc.parent_object_id = OBJECT_ID(N'[{Schema}].[{EventProgressionTable.TableName}]')
                           AND c.name IN (N'mode', N'rebuild_threshold');
                         EXEC sp_executesql @sql;

                         ALTER TABLE [{Schema}].[{EventProgressionTable.TableName}] DROP COLUMN mode, rebuild_threshold;
                         INSERT INTO [{Schema}].[{EventProgressionTable.TableName}] (name, last_seq_id) VALUES ('Trips:All', 42);
                         """);

        (await ColumnsAsync(EventProgressionTable.TableName)).ShouldNotContain("mode");

        // The next start of a 6.0.0-rc.4 store against it: a new store over the same schema, which is not dropped
        ConfigureStore(_ => { });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        (await ColumnsAsync(RebuildPlanTable.TableName)).ShouldNotBeEmpty();
        (await ColumnsAsync(RebuildQueueTable.TableName)).ShouldNotBeEmpty();

        (await ScalarAsync<string>($"SELECT mode FROM [{Schema}].[{EventProgressionTable.TableName}] WHERE name = 'Trips:All'"))
            .ShouldBe("none");
        (await ScalarAsync<long>($"SELECT rebuild_threshold FROM [{Schema}].[{EventProgressionTable.TableName}] WHERE name = 'Trips:All'"))
            .ShouldBe(0);
        (await ScalarAsync<long>($"SELECT last_seq_id FROM [{Schema}].[{EventProgressionTable.TableName}] WHERE name = 'Trips:All'"))
            .ShouldBe(42);

        await theDatabase.AssertDatabaseMatchesConfigurationAsync(Ct);
    }

    [Fact]
    public async Task the_storage_is_created_whatever_the_configuration()
    {
        // As Marten and Fisher do it: two stores or two applications over one schema never disagree about it
        ConfigureStore(opts => opts.RestoreV5Defaults());
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        (await ColumnsAsync(RebuildPlanTable.TableName)).ShouldNotBeEmpty();
        (await ColumnsAsync(RebuildQueueTable.TableName)).ShouldNotBeEmpty();
        (await ColumnsAsync(EventProgressionTable.TableName)).ShouldContain("mode");

        await theDatabase.AssertDatabaseMatchesConfigurationAsync(Ct);
    }

    [Fact]
    public async Task complete_removal_drops_it()
    {
        ConfigureStore(_ => { });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        await theStore.Advanced.Clean.CompletelyRemoveAllAsync(Ct);

        (await ColumnsAsync(RebuildPlanTable.TableName)).ShouldBeEmpty();
        (await ColumnsAsync(RebuildQueueTable.TableName)).ShouldBeEmpty();
    }

    private async Task<List<string>> ColumnsAsync(string table)
    {
        var names = new List<string>();
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT c.name FROM sys.columns c WHERE c.object_id = OBJECT_ID(@table)";
        cmd.Parameters.AddWithValue("@table", $"[{Schema}].[{table}]");
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        while (await reader.ReadAsync(Ct)) names.Add(reader.GetString(0));
        return names;
    }

    private async Task<List<string>> PrimaryKeyAsync(string table)
    {
        var names = new List<string>();
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
                          SELECT c.name FROM sys.indexes i
                          INNER JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                          INNER JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                          WHERE i.object_id = OBJECT_ID(@table) AND i.is_primary_key = 1
                          ORDER BY ic.key_ordinal
                          """;
        cmd.Parameters.AddWithValue("@table", $"[{Schema}].[{table}]");
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        while (await reader.ReadAsync(Ct)) names.Add(reader.GetString(0));
        return names;
    }

    private Task<string> TypeOfAsync(string table, string column)
        => ScalarAsync<string>($"SELECT TYPE_NAME(c.user_type_id) FROM sys.columns c WHERE c.object_id = OBJECT_ID(N'[{Schema}].[{table}]') AND c.name = N'{column}'");

    private static async Task<T> ScalarAsync<T>(string sql)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return (T)(await cmd.ExecuteScalarAsync(Ct))!;
    }

    private static async Task ExecAsync(string sql)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(Ct);
    }
}
