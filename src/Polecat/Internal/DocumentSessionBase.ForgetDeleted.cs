using Polecat.Storage;

namespace Polecat.Internal;

internal abstract partial class DocumentSessionBase
{
    /// <summary>
    ///     An int id names a long-keyed document, as it does on Marten's <c>Delete&lt;T&gt;(int)</c>. The storage casts
    ///     the id to the document's own id type, so the int is widened before it gets there.
    /// </summary>
    internal static object WidenIntIdForLongKey(DocumentMapping mapping, object id)
        => id is int number && mapping.InnerIdType == typeof(long) ? (long)number : id;

    /// <summary>
    ///     An identity-map session forgets a document it is deleting, as Marten's <c>Delete</c> does by ejecting it: from
    ///     the bespoke identity map, from the closed-shape item map and from the version the session tracked for it
    ///     (#959), as <c>Eject()</c> drops them. It does not go through <c>_workTracker.EjectDocument</c>, because that
    ///     would drop the delete that has just been queued as well. Without this, a load after the delete was saved still
    ///     answered from memory with the deleted document.
    /// </summary>
    /// <param name="document">The document being deleted, or null for a delete by id.</param>
    /// <param name="id">
    ///     For a delete by id, the id as the caller gave it: the inner value or a strong-typed id's wrapper, already
    ///     widened by <see cref="WidenIntIdForLongKey" />. Ignored when <paramref name="document" /> is given.
    /// </param>
    /// <param name="scope">
    ///     The storage session the delete was queued through: this session, or a <c>ForTenant</c> view's tenant scope.
    ///     The bespoke identity map belongs to this session and is tenant-blind, so a tenant scope that keeps an
    ///     identity state of its own (a store with a conjoined type, marten#4801) leaves it alone. The bespoke map
    ///     cannot hold that tenant's documents anyway, because <see cref="TenantScopedStorageSession" /> doesn't
    ///     forward to it.
    /// </param>
    internal void ForgetDeletedDocument<T>(DocumentMapping mapping, object? document, object id,
        Weasel.Storage.IStorageSession scope) where T : notnull
    {
        // The bespoke identity map is keyed by the inner value, the closed-shape one by the member's own type, a
        // strong-typed id's wrapper included
        var innerKey = document is not null ? mapping.GetId(document) : mapping.UnwrapIdentity(id, nameof(id));
        var memberKey = document is not null ? mapping.GetRawId(document)
            : mapping.IdType.IsInstanceOfType(id) ? id : mapping.WrapId(id);

        if (scope is not TenantScopedStorageSession { SharesIdentityState: false })
        {
            // A sub-class resolves to its hierarchy root's mapping, so mapping.DocumentType is the root. The bespoke
            // map holds a loaded document under the type it was asked for and under the type it turned out to be, and
            // the whole hierarchy is one table, so the id leaves the map under the root and every sub-class.
            OnHierarchyDocumentEjected(mapping.DocumentType, innerKey);
        }

        // A sub-class's storage forwards to the root's, which holds the closed-shape item map and versions for the
        // whole hierarchy, so a delete through a sub-class forgets the document there too.
        var storage = scope.StorageFor<T>();
        storage.EjectById(scope, memberKey);
        if (storage is Polecat.Storage.ClosedShape.IPolecatObjectWriteStorage polecat)
        {
            polecat.ClearTrackedVersions(scope, memberKey);
        }
    }
}
