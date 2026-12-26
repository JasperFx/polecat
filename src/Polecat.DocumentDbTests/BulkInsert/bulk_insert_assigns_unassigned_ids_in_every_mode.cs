using Polecat.Tests.Harness;
using Shouldly;
using Weasel.Core;

namespace Polecat.Tests.BulkInsert;

public record struct BulkStrongGuidId(Guid Value);

public class BulkStrongGuidDoc
{
    public BulkStrongGuidId Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

/// <summary>
///     marten#6439: Marten assigned an unassigned Guid id only in <see cref="BulkInsertMode.InsertsOnly" />, so
///     in the other modes every document went in under Guid.Empty and all but one were lost. Polecat assigns
///     ids before it builds any operation, whatever the mode; these pin that for each id shape.
/// </summary>
[Collection("integration")]
public class bulk_insert_assigns_unassigned_ids_in_every_mode : IntegrationContext
{
    public bulk_insert_assigns_unassigned_ids_in_every_mode(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => opts.DatabaseSchemaName = "bulk_unassigned_ids");
    }

    [Theory]
    [InlineData(BulkInsertMode.InsertsOnly)]
    [InlineData(BulkInsertMode.IgnoreDuplicates)]
    [InlineData(BulkInsertMode.OverwriteExisting)]
    public async Task guid_ids(BulkInsertMode mode)
    {
        var docs = Enumerable.Range(0, 3).Select(i => new Target { String = $"guid-{i}" }).ToList();

        await theStore.Advanced.BulkInsertAsync(docs, mode, token: TestContext.Current.CancellationToken);

        docs.ShouldAllBe(x => x.Id != Guid.Empty);
        docs.Select(x => x.Id).Distinct().Count().ShouldBe(3);

        await using var query = theStore.QuerySession();
        foreach (var doc in docs)
        {
            (await query.LoadAsync<Target>(doc.Id, TestContext.Current.CancellationToken))!.String.ShouldBe(doc.String);
        }
    }

    [Theory]
    [InlineData(BulkInsertMode.InsertsOnly)]
    [InlineData(BulkInsertMode.IgnoreDuplicates)]
    [InlineData(BulkInsertMode.OverwriteExisting)]
    public async Task hilo_ids(BulkInsertMode mode)
    {
        var docs = Enumerable.Range(0, 3).Select(i => new LongDoc { Name = $"hilo-{i}" }).ToList();

        await theStore.Advanced.BulkInsertAsync(docs, mode, token: TestContext.Current.CancellationToken);

        docs.ShouldAllBe(x => x.Id > 0);
        docs.Select(x => x.Id).Distinct().Count().ShouldBe(3);

        await using var query = theStore.QuerySession();
        foreach (var doc in docs)
        {
            (await query.LoadAsync<LongDoc>(doc.Id, TestContext.Current.CancellationToken))!.Name.ShouldBe(doc.Name);
        }
    }

    [Theory]
    [InlineData(BulkInsertMode.InsertsOnly)]
    [InlineData(BulkInsertMode.IgnoreDuplicates)]
    [InlineData(BulkInsertMode.OverwriteExisting)]
    public async Task strong_typed_guid_ids(BulkInsertMode mode)
    {
        var docs = Enumerable.Range(0, 3).Select(i => new BulkStrongGuidDoc { Name = $"strong-{i}" }).ToList();

        await theStore.Advanced.BulkInsertAsync(docs, mode, token: TestContext.Current.CancellationToken);

        docs.ShouldAllBe(x => x.Id.Value != Guid.Empty);
        docs.Select(x => x.Id).Distinct().Count().ShouldBe(3);

        await using var query = theStore.QuerySession();
        foreach (var doc in docs)
        {
            (await query.LoadAsync<BulkStrongGuidDoc>(doc.Id, TestContext.Current.CancellationToken))!.Name
                .ShouldBe(doc.Name);
        }
    }
}
