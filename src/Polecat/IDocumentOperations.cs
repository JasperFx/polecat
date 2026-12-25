using System.Linq.Expressions;
using JasperFx.Events.Documents;

namespace Polecat;

/// <summary>
///     Extends IQuerySession with document mutation operations.
///     Operations are queued and not executed until SaveChangesAsync is called.
/// </summary>
/// <remarks>
///     #443 / jasperfx#647: also Polecat's implementation of <see cref="IDocumentWriteOperations" />,
///     the write half of the shared document contract. The split matters — a projection writes through
///     this type and must never commit, which is why <c>SaveChangesAsync</c> lives one tier up on
///     <see cref="IDocumentSession" /> / <see cref="IDocumentSessionOperations" /> rather than here.
/// </remarks>
public interface IDocumentOperations : IQuerySession, IDocumentWriteOperations
{
    /// <summary>
    ///     Store (insert or update) a document.
    /// </summary>
    void Store<T>(T document) where T : notnull;

    /// <summary>
    ///     Store multiple documents.
    /// </summary>
    new void Store<T>(params T[] documents) where T : notnull;

    /// <summary>
    ///     Store a heterogeneous collection of documents by their runtime type.
    ///     Each document is routed through the document provider for its runtime
    ///     type — there is no per-document reflection on the hot path.
    /// </summary>
    void StoreObjects(IEnumerable<object> documents);

    /// <summary>
    ///     Insert a document. Throws if a document with the same id already exists.
    /// </summary>
    void Insert<T>(T document) where T : notnull;

    /// <summary>
    ///     Update an existing document. Throws if the document does not exist.
    /// </summary>
    void Update<T>(T document) where T : notnull;

    /// <summary>
    ///     Delete a document by entity. For soft-deleted types, marks as deleted.
    /// </summary>
    new void Delete<T>(T document) where T : notnull;

    /// <summary>
    ///     Delete a document by its Guid id. For soft-deleted types, marks as deleted.
    /// </summary>
    new void Delete<T>(Guid id) where T : notnull;

    /// <summary>
    ///     Delete a document by its string id. For soft-deleted types, marks as deleted.
    /// </summary>
    new void Delete<T>(string id) where T : notnull;

    /// <summary>
    ///     Delete a document by its int id. For soft-deleted types, marks as deleted.
    /// </summary>
    void Delete<T>(int id) where T : class;

    /// <summary>
    ///     Delete a document by its long id. For soft-deleted types, marks as deleted.
    /// </summary>
    void Delete<T>(long id) where T : class;

    /// <summary>
    ///     Permanently remove a document by entity, regardless of soft-delete configuration.
    /// </summary>
    void HardDelete<T>(T document) where T : notnull;

    /// <summary>
    ///     Permanently remove a document by its Guid id, regardless of soft-delete configuration.
    /// </summary>
    void HardDelete<T>(Guid id) where T : notnull;

    /// <summary>
    ///     Permanently remove a document by its string id, regardless of soft-delete configuration.
    /// </summary>
    void HardDelete<T>(string id) where T : notnull;

    /// <summary>
    ///     Permanently remove a document by its int id, regardless of soft-delete configuration.
    /// </summary>
    void HardDelete<T>(int id) where T : class;

    /// <summary>
    ///     Permanently remove a document by its long id, regardless of soft-delete configuration.
    /// </summary>
    void HardDelete<T>(long id) where T : class;

    /// <summary>
    ///     Delete all documents matching the predicate. For soft-deleted types, marks as deleted.
    /// </summary>
    new void DeleteWhere<T>(Expression<Func<T, bool>> predicate) where T : notnull;

    /// <summary>
    ///     Permanently remove all documents matching the predicate, regardless of soft-delete configuration.
    /// </summary>
    void HardDeleteWhere<T>(Expression<Func<T, bool>> predicate) where T : notnull;

    /// <summary>
    ///     Reverse a soft delete for documents matching the given predicate.
    ///     Sets is_deleted = 0 and deleted_at = NULL.
    /// </summary>
    void UndoDeleteWhere<T>(Expression<Func<T, bool>> predicate) where T : notnull;

    /// <summary>
    ///     Access data from another tenant and apply document or event updates to this
    ///     session for a separate tenant.
    /// </summary>
    /// <exception cref="Polecat.Exceptions.InvalidTenantForDatabaseException">
    ///     The tenant's data is in a different database from this session's. A session's work commits in
    ///     one transaction on one database, so open a separate session for that tenant.
    /// </exception>
    ITenantOperations ForTenant(string tenantId);

    /// <summary>
    ///     Store an IVersioned document with an explicitly expected Guid version
    ///     for optimistic concurrency checking.
    /// </summary>
    void UpdateExpectedVersion<T>(T document, Guid version) where T : notnull;

    /// <summary>
    ///     Store an IRevisioned document with an explicitly expected int revision
    ///     for optimistic concurrency checking.
    /// </summary>
    void UpdateRevision<T>(T document, int revision) where T : notnull;

    /// <summary>
    ///     Store an ILongVersioned document with an explicitly expected long revision
    ///     for optimistic concurrency checking.
    /// </summary>
    void UpdateRevision<T>(T document, long revision) where T : notnull;

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document <paramref name="entity" /> names is still at <paramref name="version" />
    ///     without writing it, so a decision made from one document can guard a write to another. A changed, missing
    ///     or soft-deleted row throws <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedVersion<T>(T entity, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at <paramref name="version" />
    ///     without writing it, so a decision made from one document can guard a write to another. A changed, missing
    ///     or soft-deleted row throws <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedVersion<T>(object id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at <paramref name="version" />
    ///     without writing it, so a decision made from one document can guard a write to another. A changed, missing
    ///     or soft-deleted row throws <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedVersion<T>(Guid id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at <paramref name="version" />
    ///     without writing it, so a decision made from one document can guard a write to another. A changed, missing
    ///     or soft-deleted row throws <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedVersion<T>(string id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at <paramref name="version" />
    ///     without writing it, so a decision made from one document can guard a write to another. A changed, missing
    ///     or soft-deleted row throws <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedVersion<T>(int id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at <paramref name="version" />
    ///     without writing it, so a decision made from one document can guard a write to another. A changed, missing
    ///     or soft-deleted row throws <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedVersion<T>(long id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document <paramref name="entity" /> names is still at numeric revision
    ///     <paramref name="revision" /> without writing it. A changed, missing or soft-deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of work. The document type must
    ///     use numeric revisions, or this throws <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedRevision<T>(T entity, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at numeric revision
    ///     <paramref name="revision" /> without writing it. A changed, missing or soft-deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of work. The document type must
    ///     use numeric revisions, or this throws <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedRevision<T>(object id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at numeric revision
    ///     <paramref name="revision" /> without writing it. A changed, missing or soft-deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of work. The document type must
    ///     use numeric revisions, or this throws <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedRevision<T>(Guid id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at numeric revision
    ///     <paramref name="revision" /> without writing it. A changed, missing or soft-deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of work. The document type must
    ///     use numeric revisions, or this throws <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedRevision<T>(string id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at numeric revision
    ///     <paramref name="revision" /> without writing it. A changed, missing or soft-deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of work. The document type must
    ///     use numeric revisions, or this throws <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedRevision<T>(int id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1252: at <c>SaveChangesAsync</c>, check that the document of type <typeparamref name="T" /> with this <paramref name="id" /> is still at numeric revision
    ///     <paramref name="revision" /> without writing it. A changed, missing or soft-deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> and rolls back the whole unit of work. The document type must
    ///     use numeric revisions, or this throws <see cref="InvalidOperationException" />.
    /// </summary>
    void AssertExpectedRevision<T>(long id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not check expected versions at commit.");

    /// <summary>
    ///     #1273: delete the document <paramref name="entity" /> names only while it is still at Guid version <paramref name="version" />,
    ///     soft deleting it where its type soft-deletes. A changed, missing or already deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />. <c>Delete()</c> is unchanged.
    /// </summary>
    void DeleteExpectedVersion<T>(T entity, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected version.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while it is still at Guid version <paramref name="version" />,
    ///     soft deleting it where its type soft-deletes. A changed, missing or already deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />. <c>Delete()</c> is unchanged.
    /// </summary>
    void DeleteExpectedVersion<T>(object id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected version.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while it is still at Guid version <paramref name="version" />,
    ///     soft deleting it where its type soft-deletes. A changed, missing or already deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />. <c>Delete()</c> is unchanged.
    /// </summary>
    void DeleteExpectedVersion<T>(Guid id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected version.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while it is still at Guid version <paramref name="version" />,
    ///     soft deleting it where its type soft-deletes. A changed, missing or already deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />. <c>Delete()</c> is unchanged.
    /// </summary>
    void DeleteExpectedVersion<T>(string id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected version.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while it is still at Guid version <paramref name="version" />,
    ///     soft deleting it where its type soft-deletes. A changed, missing or already deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />. <c>Delete()</c> is unchanged.
    /// </summary>
    void DeleteExpectedVersion<T>(int id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected version.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while it is still at Guid version <paramref name="version" />,
    ///     soft deleting it where its type soft-deletes. A changed, missing or already deleted row throws
    ///     <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back the whole unit of
    ///     work. The document type must use Guid optimistic concurrency, or this throws
    ///     <see cref="InvalidOperationException" />. <c>Delete()</c> is unchanged.
    /// </summary>
    void DeleteExpectedVersion<T>(long id, Guid version) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected version.");

    /// <summary>
    ///     #1273: delete the document <paramref name="entity" /> names only while its numeric revision still <b>equals</b>
    ///     <paramref name="revision" />, soft deleting it where its type soft-deletes. A changed, missing or already
    ///     deleted row throws <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back
    ///     the whole unit of work. The document type must use numeric revisions, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void DeleteExpectedRevision<T>(T entity, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected revision.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while its numeric revision still <b>equals</b>
    ///     <paramref name="revision" />, soft deleting it where its type soft-deletes. A changed, missing or already
    ///     deleted row throws <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back
    ///     the whole unit of work. The document type must use numeric revisions, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void DeleteExpectedRevision<T>(object id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected revision.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while its numeric revision still <b>equals</b>
    ///     <paramref name="revision" />, soft deleting it where its type soft-deletes. A changed, missing or already
    ///     deleted row throws <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back
    ///     the whole unit of work. The document type must use numeric revisions, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void DeleteExpectedRevision<T>(Guid id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected revision.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while its numeric revision still <b>equals</b>
    ///     <paramref name="revision" />, soft deleting it where its type soft-deletes. A changed, missing or already
    ///     deleted row throws <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back
    ///     the whole unit of work. The document type must use numeric revisions, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void DeleteExpectedRevision<T>(string id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected revision.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while its numeric revision still <b>equals</b>
    ///     <paramref name="revision" />, soft deleting it where its type soft-deletes. A changed, missing or already
    ///     deleted row throws <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back
    ///     the whole unit of work. The document type must use numeric revisions, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void DeleteExpectedRevision<T>(int id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected revision.");

    /// <summary>
    ///     #1273: delete the document of type <typeparamref name="T" /> with this <paramref name="id" /> only while its numeric revision still <b>equals</b>
    ///     <paramref name="revision" />, soft deleting it where its type soft-deletes. A changed, missing or already
    ///     deleted row throws <see cref="JasperFx.ConcurrencyException" /> at <c>SaveChangesAsync</c> and rolls back
    ///     the whole unit of work. The document type must use numeric revisions, or this throws
    ///     <see cref="InvalidOperationException" />.
    /// </summary>
    void DeleteExpectedRevision<T>(long id, long revision) where T : notnull
        => throw new NotSupportedException($"{GetType().FullName} does not delete by an expected revision.");

    /// <summary>
    ///     Registers a SQL command to be executed with the underlying unit of work as part of the batched command.
    ///     The '?' character is used as a placeholder for positional parameters.
    /// </summary>
    /// <remarks>
    ///     The statement must not return a result set. A batch's result sets are matched to its
    ///     operations by what each operation declares, a queued statement is declared as returning
    ///     none, and Polecat cannot see inside the text — so rows from a <c>SELECT</c>, an
    ///     <c>OUTPUT</c> clause or a procedure would be read by the next versioned write in the same
    ///     batch as its own. <c>SaveChangesAsync</c> therefore throws and rolls back when such a
    ///     statement shares a batch with a document write.
    /// </remarks>
    void QueueSqlCommand(string sql, params object[] parameterValues);
}
