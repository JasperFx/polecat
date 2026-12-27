using Polecat.Storage;
using Weasel.Core;
using Weasel.Storage;

namespace Polecat.Internal.Operations;

/// <summary>
///     #1255: the order a save sends its document writes in, so that a foreign key between two document tables is never
///     violated inside one <c>SaveChangesAsync()</c>: a referenced document is written before what references it, and
///     deleted after it. Marten's unit of work sorts its operations the same way.
/// </summary>
/// <remarks>
///     <para>
///         <b>What it moves.</b> Only a contiguous run of keyed single-row writes and deletes (an
///         <see cref="ClosedShapeOperationAdapter" /> with a <c>DocumentId</c>), as <see cref="DocumentWriteLockOrder" />
///         moves them, and only a run that touches two or more tables with a foreign key between them. Anything else
///         (a patch, a <c>DeleteWhere</c>, a natural key or progression operation) is a fence no write is moved across,
///         because it may read what an earlier write left.
///     </para>
///     <para>
///         <b>The order.</b> The run's deletes first, the referencing tables' before the tables they reference, then its
///         writes, the referenced tables' first. Within one table, and between tables with no foreign key either way,
///         the queue order stands: the sort is stable. A table's foreign key into itself is ignored here, so its rows
///         keep the order they were queued in, which is what a parent-then-child save needs.
///     </para>
///     <para>
///         <b>When it leaves the run alone.</b> When one document is both written and deleted in the run, because moving
///         the delete ahead of the write would change what the save leaves behind, and when the tables' foreign keys
///         form a cycle, which no order satisfies.
///     </para>
///     <para>
///         As with <see cref="DocumentWriteLockOrder" />, only the copy the batch is built from is reordered.
///     </para>
/// </remarks>
internal static class DocumentWriteForeignKeyOrder
{
    /// <summary>
    ///     The run arranger is Weasel's <see cref="ForeignKeyWriteOrder" /> (weasel#972). Polecat supplies what may move,
    ///     the table each operation touches, and its conflict key: a document is its table, tenant and id.
    /// </summary>
    public static IReadOnlyList<Weasel.Storage.IStorageOperation> Arrange(
        IReadOnlyList<Weasel.Storage.IStorageOperation> operations, Func<Type, DocumentMapping> mappingFor)
        => ForeignKeyWriteOrder.Arrange(
            operations,
            isMovable: op => keyed(op) is not null,
            tableOf: op => mappingFor(op.DocumentType),
            references: mapping => mapping.ForeignKeys.Select(fk => mappingFor(fk.ReferenceDocumentType)),
            isDelete: op => op.Role() == OperationRole.Deletion,
            conflictKey: op =>
            {
                var adapter = (ClosedShapeOperationAdapter)op;
                return (mappingFor(op.DocumentType), adapter.SessionTenantId, adapter.DocumentId!);
            });

    private static ClosedShapeOperationAdapter? keyed(Weasel.Storage.IStorageOperation operation)
        => operation is ClosedShapeOperationAdapter { DocumentId: not null } adapter
           && adapter.Role() is OperationRole.Insert or OperationRole.Update or OperationRole.Upsert
               or OperationRole.Deletion
            ? adapter
            : null;
}
