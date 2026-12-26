using JasperFx.Events.Documents;
using Polecat.Tests.Harness;
using Polecat.Tests.Linq;

namespace Polecat.Tests.Session;

/// <summary>
///     The parity check for marten#6359. JasperFx's store-agnostic <see cref="IDocumentWriteOperations" /> declares
///     single-document <c>Insert&lt;T&gt;(T)</c> and <c>Update&lt;T&gt;(T)</c> as default members that throw
///     <see cref="NotSupportedException" />. Marten's sessions only had the params overloads, so a call through that
///     interface (and F#'s <c>session.Insert(doc)</c>) reached the throwing default. Polecat's sessions declare the
///     single-document members publicly, so each call here has to reach Polecat's own insert and update, on every
///     kind of session.
/// </summary>
[Collection("integration")]
public class insert_and_update_through_the_store_agnostic_contract : IntegrationContext
{
    public insert_and_update_through_the_store_agnostic_contract(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<string> Sessions => new() { "lightweight", "identity", "tenant" };

    private (IDocumentSession Owner, IDocumentWriteOperations Operations) Open(string kind)
    {
        return kind switch
        {
            "lightweight" => With(theStore.LightweightSession()),
            "identity" => With(theStore.IdentitySession()),
            _ => WithTenant(theStore.LightweightSession())
        };

        static (IDocumentSession, IDocumentWriteOperations) With(IDocumentSession session) => (session, session);

        // The nested tenant session implements the contract separately from the session it hangs off
        static (IDocumentSession, IDocumentWriteOperations) WithTenant(IDocumentSession session)
            => (session, ((IDocumentWriteOperations)session).ForTenant(JasperFx.StorageConstants.DefaultTenantId));
    }

    [Theory]
    [MemberData(nameof(Sessions))]
    public async Task insert_one_document(string kind)
    {
        var target = new LinqTarget { Id = Guid.NewGuid(), Name = "inserted" };

        var (owner, operations) = Open(kind);
        await using (owner)
        {
            operations.Insert(target);
            await owner.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LinqTarget>(target.Id, Ct)).ShouldNotBeNull();
    }

    [Theory]
    [MemberData(nameof(Sessions))]
    public async Task insert_refuses_an_existing_document(string kind)
    {
        var target = new LinqTarget { Id = Guid.NewGuid(), Name = "original" };
        theSession.Store(target);
        await theSession.SaveChangesAsync(Ct);

        var (owner, operations) = Open(kind);
        await using (owner)
        {
            operations.Insert(new LinqTarget { Id = target.Id, Name = "duplicate" });
            await Should.ThrowAsync<JasperFx.DocumentAlreadyExistsException>(() => owner.SaveChangesAsync(Ct));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LinqTarget>(target.Id, Ct))!.Name.ShouldBe("original");
    }

    [Theory]
    [MemberData(nameof(Sessions))]
    public async Task update_one_document(string kind)
    {
        var target = new LinqTarget { Id = Guid.NewGuid(), Name = "original" };
        theSession.Store(target);
        await theSession.SaveChangesAsync(Ct);

        var (owner, operations) = Open(kind);
        await using (owner)
        {
            operations.Update(new LinqTarget { Id = target.Id, Name = "updated" });
            await owner.SaveChangesAsync(Ct);
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LinqTarget>(target.Id, Ct))!.Name.ShouldBe("updated");
    }

    [Theory]
    [MemberData(nameof(Sessions))]
    public async Task update_refuses_a_missing_document(string kind)
    {
        var id = Guid.NewGuid();

        var (owner, operations) = Open(kind);
        await using (owner)
        {
            operations.Update(new LinqTarget { Id = id, Name = "never stored" });
            await Should.ThrowAsync<Exception>(() => owner.SaveChangesAsync(Ct));
        }

        await using var query = theStore.QuerySession();
        (await query.LoadAsync<LinqTarget>(id, Ct)).ShouldBeNull();
    }
}
