using Polecat.Tests.Harness;

namespace Polecat.Tests.Storage;

public abstract class FkProbe
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

public class FkSubProbe : FkProbe
{
    public string Detail { get; set; } = string.Empty;
}

public class FkProbeOwner
{
    public Guid Id { get; set; }
    public Guid ProbeId { get; set; }
}

/// <summary>
///     marten#6448: a foreign key declared to a sub-class of a hierarchy referenced a table of the
///     sub-class's own, which nothing is ever stored in, so every write of a referencing document was refused.
///     A sub-class's documents live in the hierarchy's table, so that is the table the key references.
/// </summary>
[Collection("integration")]
public class foreign_key_to_a_sub_class_tests : IntegrationContext
{
    public foreign_key_to_a_sub_class_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task the_key_references_the_hierarchy_table(bool hierarchyFirst)
    {
        var schema = hierarchyFirst ? "fk_sub_class_first" : "fk_sub_class_last";
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = schema;
            if (hierarchyFirst) opts.Schema.For<FkProbe>().AddSubClass<FkSubProbe>();
            opts.Schema.For<FkProbeOwner>().ForeignKey<FkSubProbe>(x => x.ProbeId);
            if (!hierarchyFirst) opts.Schema.For<FkProbe>().AddSubClass<FkSubProbe>();
        });

        var probe = new FkSubProbe { Id = Guid.NewGuid(), Name = "probe", Detail = "sub" };
        theSession.Store(probe);
        await theSession.SaveChangesAsync(TestContext.Current.CancellationToken);

        await using (var session = theStore.LightweightSession())
        {
            session.Store(new FkProbeOwner { Id = Guid.NewGuid(), ProbeId = probe.Id });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT OBJECT_NAME(referenced_object_id) FROM sys.foreign_keys
            WHERE parent_object_id = OBJECT_ID(@owner)
            """;
        cmd.Parameters.AddWithValue("@owner", $"[{schema}].[pc_doc_fkprobeowner]");
        (await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken)).ShouldBe("pc_doc_fkprobe");

        await theDatabase.AssertDatabaseMatchesConfigurationAsync(TestContext.Current.CancellationToken);
    }
}
