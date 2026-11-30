using System.Data;
using System.Data.Common;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Linq.SqlGeneration;

namespace Polecat.Events.Dcb;

/// <summary>
///     #1165 (jasperfx#1316): where a violated DCB boundary moved — the first event appended after the
///     boundary's read that its query matches, that event's type, and which of the query's tags any such
///     event carries — so a <see cref="DcbConcurrencyException" /> can name them.
/// </summary>
/// <remarks>
///     <para>
///         <b>Read only on the failure path, inside the save's own transaction.</b> The check that detects a
///         violation compares <c>pc_dcb_tag_version</c> rows, which say THAT a tag moved but not which event
///         moved it. A successful save never runs this. A failed one runs one more batch before it throws and
///         rolls back, on the connection and transaction that just lost, so the events it reads are the ones
///         the check saw.
///     </para>
///     <para>
///         <b>The first conflicting event goes through <see cref="TagConditionSql.AppendEventKeys" /></b>, the
///         body of every tag read, so it matches exactly what the boundary's query matches (event types and
///         tenancy included) whatever its size. The tags are asked about one condition at a time, which costs
///         a parameter or two each; past <see cref="MaxConditionsForTags" /> they are left empty, which the
///         contract allows, and the sequence is still reported.
///     </para>
/// </remarks>
internal static class DcbConflictDetails
{
    /// <summary>How many conditions a boundary may have for its moved tags to be worked out one by one.</summary>
    internal const int MaxConditionsForTags = 200;

    /// <summary>
    ///     Two statements: the first conflicting event's sequence and type, then the index of every condition
    ///     some conflicting event satisfies.
    /// </summary>
    public static void WriteSql(ICommandBuilder builder, EventGraph events, EventTagQuery query, string tenantId,
        long lastSeenSequence)
    {
        builder.Append("SELECT TOP (1) e.seq_id, e.type FROM (");
        TagConditionSql.AppendEventKeys(builder, events, query, tenantId);
        builder.Append($") m INNER JOIN {events.EventsTableName} e ON {events.TagToEventJoin("m", "e")}");
        builder.Append(" WHERE e.is_archived = 0 AND e.seq_id > ");
        builder.AppendParameter(lastSeenSequence, SqlDbType.BigInt);
        builder.Append(" ORDER BY e.seq_id;");

        var conditions = query.Conditions;
        if (conditions.Count == 0 || conditions.Count > MaxConditionsForTags)
        {
            // Keeps the reader's shape: a second result set, empty.
            builder.Append(" SELECT CAST(NULL AS int) WHERE 1 = 0;");
            return;
        }

        builder.Append(' ');
        for (var i = 0; i < conditions.Count; i++)
        {
            if (i > 0) builder.Append(" UNION ALL ");

            var single = EventTagQuery.FromConditions([conditions[i]]);

            builder.Append($"SELECT {i} WHERE EXISTS (SELECT 1 FROM (");
            TagConditionSql.AppendEventKeys(builder, events, single, tenantId);
            builder.Append($") m INNER JOIN {events.EventsTableName} e ON {events.TagToEventJoin("m", "e")}");
            builder.Append(" WHERE e.is_archived = 0 AND e.seq_id > ");
            builder.AppendParameter(lastSeenSequence, SqlDbType.BigInt);
            builder.Append(')');
        }

        builder.Append(';');
    }

    /// <summary>The violation, with whatever <see cref="WriteSql" /> found.</summary>
    public static async Task<DcbConcurrencyException> ReadAsync(DbDataReader reader, EventTagQuery query,
        long lastSeenSequence, CancellationToken token)
    {
        long? sequence = null;
        string? eventType = null;
        if (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            sequence = reader.GetInt64(0);
            eventType = reader.GetString(1);
        }

        var tags = new List<EventTag>();
        if (await reader.NextResultAsync(token).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                if (reader.IsDBNull(0)) continue;

                var condition = query.Conditions[reader.GetInt32(0)];
                var tag = new EventTag(condition.TagType, condition.TagValue);

                // A tag named twice in the query, under two event types, has moved once.
                if (!tags.Contains(tag)) tags.Add(tag);
            }
        }

        return new DcbConcurrencyException(query, lastSeenSequence, sequence, tags, eventType);
    }
}
