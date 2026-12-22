using JasperFx;
using Polecat.Linq;
using Polecat.Tests.Harness;
using Shouldly;

namespace Polecat.Tests.Documents;

/// <summary>
/// #218: a document with a plain <c>Guid Id</c> property should get a new Guid auto-assigned when
/// the id is default (Guid.Empty), exactly like strongly typed Guid wrappers do. Previously only
/// strong-typed Guid ids were assigned, so a plain Guid id persisted as 00000000-0000-0000-0000-…
/// </summary>
[Collection("integration")]
public class plain_guid_id_assignment_tests : IntegrationContext
{
    public plain_guid_id_assignment_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await StoreOptions(opts => { opts.DatabaseSchemaName = "plain_guid_id"; });
    }

    public class User
    {
        public Guid Id { get; set; }
        public string FirstName { get; set; } = string.Empty;
        public string LastName { get; set; } = string.Empty;
    }

    public class IdentityAttributedUser
    {
        [Identity]
        public Guid Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    [Fact]
    public async Task identity_attribute_on_guid_id_is_assigned()
    {
        var doc = new IdentityAttributedUser { Name = "Attr" };

        await using var session = theStore.LightweightSession();
        session.Store(doc);
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);

        doc.Id.ShouldNotBe(Guid.Empty);
        await using var query = theStore.QuerySession();
        (await query.LoadAsync<IdentityAttributedUser>(doc.Id, TestContext.Current.CancellationToken)).ShouldNotBeNull();
    }
}
