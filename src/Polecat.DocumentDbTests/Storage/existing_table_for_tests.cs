using JasperFx;
using JasperFx.Events.Projections;
using Polecat.Projections;
using Polecat.Tests.Harness;
using Weasel.SqlServer;

namespace Polecat.Tests.Storage;

public class ExistingTableDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

public record ExistingTableTallied;

public class ExistingTableTally
{
    public Guid Id { get; set; }
    public int Count { get; set; }
}

public partial class ExistingTableTallyProjection : SingleStreamProjection<ExistingTableTally, Guid>
{
    public ExistingTableTally Create(ExistingTableTallied _) => new() { Count = 1 };

    public void Apply(ExistingTableTallied _, ExistingTableTally tally) => tally.Count++;
}

/// <summary>
///     #1204: <see cref="PolecatDatabase.ExistingTableForAsync" /> says whether a document type's table exists, by its
///     real name, without applying schema. Wolverine.Polecat's open-saga count asks it instead of rebuilding Polecat's
///     table naming rule (wolverine#6426).
/// </summary>
public class existing_table_for_tests : OneOffConfigurationsContext
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string SchemaName => GetType().Name.ToLowerInvariant();

    [Fact]
    public async Task an_existing_document_table_is_named_as_it_exists()
    {
        ConfigureStore(_ => { });

        await using (var session = theStore.LightweightSession())
        {
            session.Store(new ExistingTableDoc { Id = Guid.NewGuid(), Name = "here" });
            await session.SaveChangesAsync(Ct);
        }

        var table = await theDatabase.ExistingTableForAsync(typeof(ExistingTableDoc), Ct);

        table.ShouldNotBeNull();
        table.Schema.ShouldBe(SchemaName);
        table.Name.ShouldBe("pc_doc_existingtabledoc");
    }

    [Fact]
    public async Task a_missing_table_is_null_and_asking_never_creates_it()
    {
        // AutoCreate.All: anything that ensured storage on the way would create the table
        ConfigureStore(_ => { });

        (await theDatabase.ExistingTableForAsync(typeof(ExistingTableDoc), Ct)).ShouldBeNull();
        (await theDatabase.ExistingTableForAsync(typeof(ExistingTableDoc), Ct)).ShouldBeNull();

        (await tableExistsAsync("pc_doc_existingtabledoc")).ShouldBeFalse();
    }

    [Fact]
    public async Task a_missing_table_under_auto_create_none_is_null()
    {
        ConfigureStore(opts => opts.AutoCreateSchemaObjects = AutoCreate.None);

        (await theDatabase.ExistingTableForAsync(typeof(ExistingTableDoc), Ct)).ShouldBeNull();

        (await tableExistsAsync("pc_doc_existingtabledoc")).ShouldBeFalse();
    }

    [Fact]
    public async Task a_versioned_aggregate_is_named_with_its_version_suffix()
    {
        ConfigureStore(opts => opts.Projections.Add(
            new ExistingTableTallyProjection { Version = 3 }, ProjectionLifecycle.Inline));

        (await theDatabase.ExistingTableForAsync(typeof(ExistingTableTally), Ct)).ShouldBeNull();

        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream(Guid.NewGuid(), new ExistingTableTallied(), new ExistingTableTallied());
            await session.SaveChangesAsync(Ct);
        }

        var table = await theDatabase.ExistingTableForAsync(typeof(ExistingTableTally), Ct);

        table.ShouldNotBeNull();
        table.ShouldBe(new SqlServerObjectName(SchemaName, "pc_doc_existingtabletally_3"));
        table.Name.ShouldBe("pc_doc_existingtabletally_3");

        // Not the unversioned name the type would have without its projection
        (await tableExistsAsync("pc_doc_existingtabletally")).ShouldBeFalse();
    }

    private async Task<bool> tableExistsAsync(string tableName)
    {
        var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(*) FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE s.name = @schema AND t.name = @table;
            """;
        cmd.Parameters.AddWithValue("@schema", SchemaName);
        cmd.Parameters.AddWithValue("@table", tableName);
        return (int)(await cmd.ExecuteScalarAsync(Ct))! > 0;
    }
}
