using JasperFx.Core.Reflection;
using Polecat.Internal.Operations;

namespace Polecat.Internal;

// #1252 (port of marten#6379, marten#6093): check a document's version at commit without writing it
internal abstract partial class DocumentSessionBase
{
    public void AssertExpectedVersion<T>(T entity, Guid version) where T : notnull
        => QueueExpectedVersionAssertion<T>(entity, isDocument: true, version, null, TenantId);

    public void AssertExpectedVersion<T>(object id, Guid version) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, version, null, TenantId);

    public void AssertExpectedVersion<T>(Guid id, Guid version) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, version, null, TenantId);

    public void AssertExpectedVersion<T>(string id, Guid version) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, version, null, TenantId);

    public void AssertExpectedVersion<T>(int id, Guid version) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, version, null, TenantId);

    public void AssertExpectedVersion<T>(long id, Guid version) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, version, null, TenantId);

    public void AssertExpectedRevision<T>(T entity, long revision) where T : notnull
        => QueueExpectedVersionAssertion<T>(entity, isDocument: true, null, revision, TenantId);

    public void AssertExpectedRevision<T>(object id, long revision) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, null, revision, TenantId);

    public void AssertExpectedRevision<T>(Guid id, long revision) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, null, revision, TenantId);

    public void AssertExpectedRevision<T>(string id, long revision) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, null, revision, TenantId);

    public void AssertExpectedRevision<T>(int id, long revision) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, null, revision, TenantId);

    public void AssertExpectedRevision<T>(long id, long revision) where T : notnull
        => QueueExpectedVersionAssertion<T>(id, isDocument: false, null, revision, TenantId);

    /// <summary>
    ///     Queues the check under <paramref name="tenantId" />, the session's own or a <c>ForTenant</c> scope's.
    /// </summary>
    internal void QueueExpectedVersionAssertion<T>(object entityOrId, bool isDocument, Guid? version, long? revision,
        string tenantId) where T : notnull
    {
        assertNotDisposed();
        ArgumentNullException.ThrowIfNull(entityOrId);

        var mapping = _providers.GetProvider<T>().Mapping;

        if (version.HasValue && !mapping.UseOptimisticConcurrency)
        {
            throw new InvalidOperationException(
                $"{typeof(T).FullNameInCode()} does not use Guid optimistic concurrency, so AssertExpectedVersion "
                + "cannot check a version. Implement IVersioned or map a Guid version member, or call "
                + "AssertExpectedRevision for a numerically revisioned type.");
        }

        if (revision.HasValue && !mapping.UseNumericRevisions)
        {
            throw new InvalidOperationException(
                $"{typeof(T).FullNameInCode()} does not use numeric revisions, so AssertExpectedRevision cannot "
                + "check a revision. Implement IRevisioned or ILongVersioned or map an int or long version member, "
                + "or call AssertExpectedVersion for a Guid-versioned type.");
        }

        object id;
        object rawId;
        if (isDocument)
        {
            id = mapping.GetRawId(entityOrId);
            rawId = mapping.GetId(entityOrId);
        }
        else
        {
            id = entityOrId;

            // As Marten does, an int id is accepted for a long-keyed document
            rawId = entityOrId is int number && mapping.InnerIdType == typeof(long)
                ? (long)number
                : mapping.UnwrapIdentity(entityOrId, "id");
        }

        _workTracker.Add(new ExpectedVersionAssertion(typeof(T), mapping, id, rawId, tenantId, version, revision));
    }
}
