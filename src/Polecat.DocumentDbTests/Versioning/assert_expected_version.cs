using JasperFx;
using Polecat.Attributes;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Versioning;

[SoftDeleted]
public class SoftVersionedDoc : IVersioned
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public Guid Version { get; set; }
}

public class UnversionedAssertionDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
}

public class ConjoinedVersionedDoc : IVersioned
{
    public Guid Id { get; set; }
    public string Name { get; set; } = "";
    public Guid Version { get; set; }
}

/// <summary>
///     #1252 (port of marten#6379, marten#6093): AssertExpectedVersion / AssertExpectedRevision check a document at
///     commit without writing it, and throw <see cref="ConcurrencyException" /> on a mismatch.
/// </summary>
/// <remarks>
///     #1283 (jasperfx#1503): the assertion's contract is <c>GuidOptimisticConcurrencyCompliance</c>'s and
///     <c>NumericRevisionCompliance</c>'s now. What stays is the refusal of a revision assertion on a type without
///     numeric revisions.
/// </remarks>
[Collection("integration")]
public class assert_expected_version : IntegrationContext
{
    public assert_expected_version(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts =>
        {
            opts.DatabaseSchemaName = "assert_expected_version";
            opts.Schema.For<ConjoinedVersionedDoc>().MultiTenanted();
        });
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private async Task<Guid> versionOf<T>(T document) where T : notnull
    {
        await using var query = theStore.QuerySession();
        return (await query.MetadataForAsync(document, Token)).ShouldNotBeNull().GuidVersion!.Value;
    }

    private async Task persist(params object[] documents)
    {
        await using var session = theStore.LightweightSession();
        session.StoreObjects(documents);
        await session.SaveChangesAsync(Token);
    }

    // The documented usage (sample_polecat_assert_expected_version)
    [Fact]
    public async Task a_matching_version_succeeds_without_changing_the_document()
    {
        var doc = new VersionedDoc { Id = Guid.NewGuid(), Name = "stable" };
        await persist(doc);

        DateTimeOffset lastModified;
        Guid version;
        await using (var query = theStore.QuerySession())
        {
            var metadata = (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull();
            version = metadata.GuidVersion!.Value;
            lastModified = metadata.LastModified;
        }

        #region sample_polecat_assert_expected_version
        await using (var session = theStore.LightweightSession())
        {
            // Fails the whole save with a ConcurrencyException if the document has moved on since
            // it was read at this version, and writes nothing to it either way
            session.AssertExpectedVersion<VersionedDoc>(doc.Id, version);

            await session.SaveChangesAsync(Token);
        }
        #endregion

        await using (var query = theStore.QuerySession())
        {
            (await query.LoadAsync<VersionedDoc>(doc.Id, Token)).ShouldNotBeNull().Name.ShouldBe("stable");
            var metadata = (await query.MetadataForAsync(doc, Token)).ShouldNotBeNull();
            metadata.GuidVersion.ShouldBe(version);
            metadata.LastModified.ShouldBe(lastModified);
        }
    }

    [Fact]
    public async Task a_type_without_numeric_revisions_is_refused()
    {
        await using var session = theStore.LightweightSession();

        var ex = Should.Throw<InvalidOperationException>(() =>
            session.AssertExpectedRevision<VersionedDoc>(Guid.NewGuid(), 1));
        ex.Message.ShouldContain("AssertExpectedRevision");
    }

}
