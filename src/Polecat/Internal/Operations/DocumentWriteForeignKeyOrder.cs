using Polecat.Storage;
using Weasel.Core;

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
    public static IReadOnlyList<Weasel.Storage.IStorageOperation> Arrange(
        IReadOnlyList<Weasel.Storage.IStorageOperation> operations, Func<Type, DocumentMapping> mappingFor)
    {
        if (operations.Count < 2) return operations;

        List<Weasel.Storage.IStorageOperation>? arranged = null;

        var start = 0;
        while (start < operations.Count)
        {
            if (keyed(operations[start]) is null)
            {
                start++;
                continue;
            }

            var end = start + 1;
            while (end < operations.Count && keyed(operations[end]) is not null) end++;

            if (end - start > 1 && ordered(operations, start, end, mappingFor) is { } inOrder)
            {
                arranged ??= [.. operations];
                for (var i = 0; i < inOrder.Length; i++) arranged[start + i] = inOrder[i];
            }

            start = end;
        }

        return arranged ?? operations;
    }

    private static ClosedShapeOperationAdapter? keyed(Weasel.Storage.IStorageOperation operation)
        => operation is ClosedShapeOperationAdapter { DocumentId: not null } adapter
           && adapter.Role() is OperationRole.Insert or OperationRole.Update or OperationRole.Upsert
               or OperationRole.Deletion
            ? adapter
            : null;

    /// <summary>
    ///     The run [start, end) in foreign key order, or null when it needs none or must be left as queued.
    /// </summary>
    private static Weasel.Storage.IStorageOperation[]? ordered(
        IReadOnlyList<Weasel.Storage.IStorageOperation> operations, int start, int end,
        Func<Type, DocumentMapping> mappingFor)
    {
        // The run's tables, in the order they first appear. A subclass shares its root's mapping, and so its table.
        var tables = new List<DocumentMapping>();
        var tableOf = new DocumentMapping[end - start];
        for (var i = start; i < end; i++)
        {
            var mapping = mappingFor(operations[i].DocumentType);
            tableOf[i - start] = mapping;
            if (!tables.Contains(mapping)) tables.Add(mapping);
        }

        if (tables.Count < 2) return null;

        // What each table references among the run's other tables
        var references = new Dictionary<DocumentMapping, List<DocumentMapping>>();
        var anyReference = false;
        foreach (var table in tables)
        {
            var referenced = new List<DocumentMapping>();
            foreach (var foreignKey in table.ForeignKeys)
            {
                var target = mappingFor(foreignKey.ReferenceDocumentType);
                if (ReferenceEquals(target, table) || !tables.Contains(target) || referenced.Contains(target)) continue;
                referenced.Add(target);
            }

            references[table] = referenced;
            anyReference |= referenced.Count > 0;
        }

        if (!anyReference) return null;

        if (rank(tables, references) is not { } ranks) return null;

        // A document both written and deleted in the run keeps the run as queued
        var writes = new HashSet<(DocumentMapping, string, object)>();
        var deletes = new HashSet<(DocumentMapping, string, object)>();
        for (var i = start; i < end; i++)
        {
            var adapter = (ClosedShapeOperationAdapter)operations[i];
            var key = (tableOf[i - start], adapter.SessionTenantId, adapter.DocumentId!);
            var isDelete = adapter.Role() == OperationRole.Deletion;
            if ((isDelete ? writes : deletes).Contains(key)) return null;
            (isDelete ? deletes : writes).Add(key);
        }

        // Deletes first, referencing tables before referenced ones; then writes, referenced tables first
        int sortKey(int index)
        {
            var table = tableOf[index - start];
            return operations[index].Role() == OperationRole.Deletion
                ? -1 - ranks[table]
                : ranks[table];
        }

        var indexes = Enumerable.Range(start, end - start).ToArray();
        var sorted = indexes.OrderBy(sortKey).ToArray(); // OrderBy is stable

        var moved = false;
        for (var i = 0; i < sorted.Length && !moved; i++) moved = sorted[i] != indexes[i];
        if (!moved) return null;

        return sorted.Select(i => operations[i]).ToArray();
    }

    /// <summary>
    ///     Each table's place in an order where every table comes after the tables it references, or null for a cycle.
    ///     Ties keep the order the tables first appeared in.
    /// </summary>
    private static Dictionary<DocumentMapping, int>? rank(List<DocumentMapping> tables,
        Dictionary<DocumentMapping, List<DocumentMapping>> references)
    {
        var ranks = new Dictionary<DocumentMapping, int>();
        var visiting = new HashSet<DocumentMapping>();
        var next = 0;

        bool visit(DocumentMapping table)
        {
            if (ranks.ContainsKey(table)) return true;
            if (!visiting.Add(table)) return false; // a cycle

            foreach (var referenced in references[table])
            {
                if (!visit(referenced)) return false;
            }

            visiting.Remove(table);
            ranks[table] = next++;
            return true;
        }

        foreach (var table in tables)
        {
            if (!visit(table)) return null;
        }

        return ranks;
    }
}
