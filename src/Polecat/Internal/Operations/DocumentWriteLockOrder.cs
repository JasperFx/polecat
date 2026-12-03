using System.Data.SqlTypes;
using JasperFx;
using Polecat.Storage;

namespace Polecat.Internal.Operations;

/// <summary>
///     #1172: the order a save sends its document writes in, so that two sessions writing neighbouring
///     ids into one table take their locks in the same order.
/// </summary>
/// <remarks>
///     <para>
///         <b>Why the order matters.</b> An unguarded write is a <c>MERGE ... WITH (HOLDLOCK)</c>, and for a
///         key that does not exist yet <c>HOLDLOCK</c> locks the <i>gap</i> the key falls into, up to the
///         next key in the index, until the transaction commits. Ids built on a shared prefix
///         (<c>"{traceId}:{spanId}"</c>, <c>"{tenant}:{n}"</c>) put two sessions' entirely distinct keys in
///         the same gaps. Written in queue order, one session takes gap g1 and waits for g2 while the
///         other holds g2 and waits for g1: error 1205. Measured on SQL Server 2025 with eight sessions
///         each saving 200 such documents, 35 to 42 saves of 48 were the deadlock victim, and taking
///         <c>UPDLOCK</c> as well changed nothing, because a <c>MERGE</c> target is already read under an
///         update lock (the lock is <c>RangeS-U</c> with or without the hint). Sorted, 2 of 960 over ten
///         runs alone, and up to 8 of 48 inside a full parallel test run, where slower saves hold their
///         gap locks longer. This is the order the stream lock already takes its ids in
///         (<c>DocumentSessionBase.ReadStreamStatesForClosedShapeAsync</c>).
///     </para>
///     <para>
///         <b>Why it is not zero.</b> The lock a missing key takes is on the NEXT existing key, and another
///         session's uncommitted insert can become that key between two of this session's writes, so
///         sorted ids still do not give a strict order over the lock resources themselves. The captured
///         graph of a residual deadlock is four sessions queued on two <c>RangeS-U</c> keys. A 1205 here is
///         still the caller's to retry.
///     </para>
///     <para>
///         <b>What it will not move.</b> Queue order is the only thing that makes some saves work: a
///         delete that frees a unique value before a store takes it, a parent stored before a child that
///         references it, a patch or <c>DeleteWhere</c> that reads what an earlier write left. So only a
///         contiguous run of keyed single-row writes to ONE table is reordered, never a write across
///         another table's write or across any other operation, and a table with a unique index or a
///         foreign key into itself is never reordered at all. The sort is stable, so writes to one id keep
///         their order. Ids that do not compare (a strong-typed id with no ordering) are left as queued.
///     </para>
///     <para>
///         The unit of work itself is untouched: only the copy the batch is built from is reordered, so a
///         change set or listener still sees the operations as they were queued.
///     </para>
/// </remarks>
internal static class DocumentWriteLockOrder
{
    public static IReadOnlyList<Weasel.Storage.IStorageOperation> Arrange(
        IReadOnlyList<Weasel.Storage.IStorageOperation> operations, Func<Type, DocumentMapping> mappingFor)
    {
        if (operations.Count < 2) return operations;

        List<Weasel.Storage.IStorageOperation>? arranged = null;
        var reorderable = new Dictionary<DocumentMapping, bool>();

        var start = 0;
        while (start < operations.Count)
        {
            if (keyedWriteTo(operations[start], mappingFor) is not { } mapping)
            {
                start++;
                continue;
            }

            var end = start + 1;
            while (end < operations.Count && ReferenceEquals(keyedWriteTo(operations[end], mappingFor), mapping))
            {
                end++;
            }

            if (end - start > 1 && isReorderable(mapping, reorderable, mappingFor))
            {
                var run = new ClosedShapeOperationAdapter[end - start];
                for (var i = start; i < end; i++) run[i - start] = (ClosedShapeOperationAdapter)operations[i];

                if (sorted(run, mapping.TenancyStyle == TenancyStyle.Conjoined) is { } inOrder)
                {
                    arranged ??= [.. operations];
                    for (var i = 0; i < inOrder.Length; i++) arranged[start + i] = inOrder[i];
                }
            }

            start = end;
        }

        return arranged ?? operations;
    }

    /// <summary>
    ///     The table a write to one row by its id goes to, or null for anything else. A subclass in a
    ///     hierarchy shares its root's mapping, and so its table.
    /// </summary>
    private static DocumentMapping? keyedWriteTo(Weasel.Storage.IStorageOperation operation,
        Func<Type, DocumentMapping> mappingFor)
    {
        return operation is ClosedShapeOperationAdapter { DocumentId: not null } adapter
            ? mappingFor(adapter.DocumentType)
            : null;
    }

    private static bool isReorderable(DocumentMapping mapping, Dictionary<DocumentMapping, bool> known,
        Func<Type, DocumentMapping> mappingFor)
    {
        if (known.TryGetValue(mapping, out var answer)) return answer;

        answer = !mapping.Indexes.Any(x => x.IsUnique)
                 && !mapping.ForeignKeys.Any(fk =>
                     mappingFor(fk.ReferenceDocumentType).QualifiedTableName == mapping.QualifiedTableName);

        known[mapping] = answer;
        return answer;
    }

    /// <summary>
    ///     The run in primary-key order: tenant first on a conjoined table, whose key leads with it. Null
    ///     when the ids are not all of one type with an order, or the run is already in order.
    /// </summary>
    private static ClosedShapeOperationAdapter[]? sorted(ClosedShapeOperationAdapter[] run, bool conjoined)
    {
        var idType = run[0].DocumentId!.GetType();
        Comparison<object>? compareIds = idType == typeof(Guid)
            ? (a, b) => new SqlGuid((Guid)a).CompareTo(new SqlGuid((Guid)b))
            : idType == typeof(string)
                ? (a, b) => string.CompareOrdinal((string)a, (string)b)
                : typeof(IComparable).IsAssignableFrom(idType)
                    ? (a, b) => ((IComparable)a).CompareTo(b)
                    : null;

        if (compareIds is null) return null;
        for (var i = 1; i < run.Length; i++)
        {
            if (run[i].DocumentId!.GetType() != idType) return null;
        }

        int compare(ClosedShapeOperationAdapter a, ClosedShapeOperationAdapter b)
        {
            if (conjoined)
            {
                var byTenant = string.CompareOrdinal(a.SessionTenantId, b.SessionTenantId);
                if (byTenant != 0) return byTenant;
            }

            return compareIds(a.DocumentId!, b.DocumentId!);
        }

        var inOrder = true;
        for (var i = 1; i < run.Length && inOrder; i++)
        {
            inOrder = compare(run[i - 1], run[i]) <= 0;
        }

        if (inOrder) return null;

        // OrderBy is stable: two writes to one id keep the order they were queued in.
        return run.OrderBy(x => x, Comparer<ClosedShapeOperationAdapter>.Create(compare)).ToArray();
    }
}
