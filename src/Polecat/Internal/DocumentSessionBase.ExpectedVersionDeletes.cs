using JasperFx.Core.Reflection;
using Polecat.Metadata;

namespace Polecat.Internal;

// #1273 (port of marten#6285): deletes that succeed only while the document is still at the Guid version or numeric
// revision the caller expects. Weasel builds, binds and checks the statement (weasel#962, through
// IDocumentStorage<T, TId>.DeleteForIdExpectedVersion / DeleteForIdExpectedRevision); Polecat supplies the table's
// columns in PolecatStorageRules. The existing Delete() and HardDelete() are untouched.
internal abstract partial class DocumentSessionBase
{
    public void DeleteExpectedVersion<T>(T entity, Guid version) where T : notnull
        => QueueExpectedVersionDeletion<T>(entity, isDocument: true, version, null, this, TenantId);

    public void DeleteExpectedVersion<T>(object id, Guid version) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, version, null, this, TenantId);

    public void DeleteExpectedVersion<T>(Guid id, Guid version) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, version, null, this, TenantId);

    public void DeleteExpectedVersion<T>(string id, Guid version) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, version, null, this, TenantId);

    public void DeleteExpectedVersion<T>(int id, Guid version) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, version, null, this, TenantId);

    public void DeleteExpectedVersion<T>(long id, Guid version) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, version, null, this, TenantId);

    public void DeleteExpectedRevision<T>(T entity, long revision) where T : notnull
        => QueueExpectedVersionDeletion<T>(entity, isDocument: true, null, revision, this, TenantId);

    public void DeleteExpectedRevision<T>(object id, long revision) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, null, revision, this, TenantId);

    public void DeleteExpectedRevision<T>(Guid id, long revision) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, null, revision, this, TenantId);

    public void DeleteExpectedRevision<T>(string id, long revision) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, null, revision, this, TenantId);

    public void DeleteExpectedRevision<T>(int id, long revision) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, null, revision, this, TenantId);

    public void DeleteExpectedRevision<T>(long id, long revision) where T : notnull
        => QueueExpectedVersionDeletion<T>(id, isDocument: false, null, revision, this, TenantId);

    /// <summary>
    ///     Queues the delete under <paramref name="tenantId" />, the session's own or a <c>ForTenant</c> scope's, and
    ///     does the bookkeeping an ordinary <c>Delete()</c> does.
    /// </summary>
    internal void QueueExpectedVersionDeletion<T>(object entityOrId, bool isDocument, Guid? version, long? revision,
        Weasel.Storage.IStorageSession scope, string tenantId) where T : notnull
    {
        assertNotDisposed();
        ArgumentNullException.ThrowIfNull(entityOrId);

        var mapping = _providers.GetProvider<T>().Mapping;

        // Name the method in the message, which the storage's own refusal cannot: it is shared by every store
        if (version.HasValue && !mapping.UseOptimisticConcurrency)
        {
            throw new InvalidOperationException(
                $"{typeof(T).FullNameInCode()} does not use Guid optimistic concurrency, so DeleteExpectedVersion "
                + "cannot check a version. Implement IVersioned or map a Guid version member, or call "
                + "DeleteExpectedRevision for a numerically revisioned type.");
        }

        if (revision.HasValue && !mapping.UseNumericRevisions)
        {
            throw new InvalidOperationException(
                $"{typeof(T).FullNameInCode()} does not use numeric revisions, so DeleteExpectedRevision cannot "
                + "check a revision. Implement IRevisioned or ILongVersioned or map an int or long version member, "
                + "or call DeleteExpectedVersion for a Guid-versioned type.");
        }

        object id;
        if (isDocument)
        {
            id = mapping.GetRawId(entityOrId);
        }
        else
        {
            // As Delete<T>(int) does, an int id is accepted for a long-keyed document
            id = entityOrId is int number && mapping.InnerIdType == typeof(long) ? (long)number : entityOrId;
        }

        var storage = (Polecat.Storage.ClosedShape.IPolecatObjectWriteStorage)scope.StorageFor<T>();

        var deletion = storage.VersionCheckedDeletionForObjectId(id, version, revision, tenantId);
        if (isDocument) deletion.Document = entityOrId;

        _workTracker.Add(new Operations.ClosedShapeOperationAdapter(deletion, scope, isDocument ? entityOrId : id,
            isDocument ? mapping.GetId(entityOrId) : id));

        // As Marten's does, an identity-map session forgets the document it is deleting: its identity map, the
        // closed-shape item map and the tracked version (#959), as Eject() drops them. Not _workTracker.EjectDocument, which would drop this delete.
        OnDocumentEjected(typeof(T), isDocument ? mapping.GetId(entityOrId) : mapping.UnwrapIdentity(id, "id"));
        if (mapping.DocumentType == typeof(T))
        {
            Weasel.Storage.IStorageSession session = this;
            var own = session.StorageFor<T>();
            // The identity map is keyed by the member's own type, a strong-typed id's wrapper included
            var key = isDocument ? mapping.GetRawId(entityOrId)
                : mapping.IdType.IsInstanceOfType(id) ? id : mapping.WrapId(id);
            own.EjectById(session, key);
            if (own is Polecat.Storage.ClosedShape.IPolecatObjectWriteStorage polecat)
            {
                polecat.ClearTrackedVersions(session, key);
            }
        }

        // The same in-memory bookkeeping as Delete(entity), marten#6313 included: an already-deleted document keeps
        // its DeletedAt
        if (isDocument && entityOrId is ISoftDeleted { Deleted: false } softDeleted
                       && mapping.DeleteStyle == DeleteStyle.SoftDelete)
        {
            softDeleted.Deleted = true;
            softDeleted.DeletedAt = DateTimeOffset.UtcNow;
        }
    }
}
