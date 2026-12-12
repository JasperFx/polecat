using JasperFx.Documents;
using Microsoft.Data.SqlClient;

namespace Polecat;

/// <summary>
///     #1162 (jasperfx#1319): per index of a document type's table, its definition, whether it is unique or
///     the primary key, its size, how often it has been read and written, and when it was last used — the
///     numbers a console needs to tell an index that earns its keep from one that only costs writes.
/// </summary>
/// <remarks>
///     <para>
///         <b>SQL Server's own counters, read as they stand.</b> <c>sys.dm_db_index_usage_stats</c> counts
///         seeks, scans, lookups and updates per index since the instance last started, which is the window
///         <see cref="DocumentIndexUsage.WindowStart" /> reports (<c>tempdb</c>'s <c>create_date</c>, which is
///         the instance's start and needs no permission to read).
///         An index nothing has touched since then has no row there, and reports zero rather than null: the
///         engine is counting, and nothing happened. Sizes come from <c>sys.dm_db_partition_stats</c>, summed
///         over partitions.
///     </para>
///     <para>
///         <b>A login without <c>VIEW DATABASE PERFORMANCE STATE</c> still gets the index list.</b> The counters and sizes
///         are null and <see cref="DocumentIndexUsage.Note" /> says why, rather than the call failing: what
///         the indexes ARE is catalog metadata any reader of the table may see.
///     </para>
///     <para>
///         Reads only, and never creates the table: a type whose table does not exist yet reports no indexes
///         and a note saying so. A sub-class reports its root's table, which is where its rows are.
///     </para>
/// </remarks>
public partial class DocumentStore
{
    private const string IndexUsageEngine = "SqlServer";

    async Task<DocumentIndexUsage?> IDocumentStoreDiagnostics.DescribeIndexUsageAsync(string documentTypeName,
        CancellationToken token)
    {
        var resolved = ResolveForDiagnostics(documentTypeName);
        if (resolved == null) return null;

        var mapping = resolved.Value.Mapping;

        return await Options.ResiliencePipeline.ExecuteAsync(static async (state, ct) =>
        {
            var (store, mapping, name) = state;

            await using var conn = store.Options.CreateConnection(store.ConnectionStringFor(null));
            await conn.OpenAsync(ct).ConfigureAwait(false);

            try
            {
                return await ReadIndexUsageAsync(conn, mapping, name, withStatistics: true, ct).ConfigureAwait(false);
            }
            catch (SqlException e) when (IsPermissionDenied(e))
            {
                return await ReadIndexUsageAsync(conn, mapping, name, withStatistics: false, ct).ConfigureAwait(false)
                    with
                    {
                        Note = "This login cannot read SQL Server's index statistics (VIEW DATABASE PERFORMANCE "
                               + "STATE, or VIEW SERVER PERFORMANCE STATE, was denied), so the indexes are listed "
                               + "without sizes or usage counts."
                    };
            }
        }, (this, mapping, documentTypeName), token).ConfigureAwait(false);
    }

    // How the dynamic management views refuse a login, measured on SQL Server 2025: 297 "The user does not have
    // permission to perform this action" and 300 "VIEW SERVER PERFORMANCE STATE permission was denied" from
    // sys.dm_db_index_usage_stats, 262 "VIEW DATABASE PERFORMANCE STATE permission denied" from
    // sys.dm_db_partition_stats.
    private static bool IsPermissionDenied(SqlException e) => e.Number is 262 or 297 or 300;

    private static async Task<DocumentIndexUsage> ReadIndexUsageAsync(SqlConnection conn,
        Storage.DocumentMapping mapping, string documentTypeName, bool withStatistics, CancellationToken token)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = IndexUsageSql(withStatistics);
        cmd.Parameters.Add(new SqlParameter("@table", System.Data.SqlDbType.NVarChar, 776)
        {
            Value = mapping.QualifiedTableName
        });

        DateTimeOffset? windowStart = null;
        var tableExists = false;
        var indexes = new List<IndexUsage>();

        await using (var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                tableExists = reader.GetInt32(0) == 1;
                windowStart = reader.IsDBNull(1) ? null : reader.GetDateTimeOffset(1);
            }

            await reader.NextResultAsync(token).ConfigureAwait(false);
            while (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                indexes.Add(new IndexUsage(
                    Name: reader.GetString(0),
                    Definition: reader.GetString(1),
                    IsUnique: reader.GetBoolean(2),
                    IsPrimaryKey: reader.GetBoolean(3),
                    SizeBytes: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    Scans: reader.IsDBNull(5) ? null : reader.GetInt64(5),
                    LastUsed: reader.IsDBNull(6) ? null : reader.GetDateTimeOffset(6),
                    WritesSinceWindowStart: reader.IsDBNull(7) ? null : reader.GetInt64(7)));
            }
        }

        // The contract orders by name, ordinally, which no collation promises.
        indexes.Sort((a, b) => string.CompareOrdinal(a.Name, b.Name));

        var note = tableExists
            ? null
            : $"The table {mapping.QualifiedTableName} has not been created yet: Polecat creates a document table "
              + "the first time the type is used, or when the schema is applied.";

        return new DocumentIndexUsage(documentTypeName, IndexUsageEngine, withStatistics ? windowStart : null, note,
            indexes);
    }

    /// <summary>
    ///     Two result sets: whether the table exists and the window start, then a row per index. The
    ///     statistics columns are NULL literals when <paramref name="withStatistics" /> is false, so a login
    ///     that may not read the dynamic management views still runs the statement.
    /// </summary>
    /// <remarks>
    ///     The engine's clocks (<c>create_date</c>, <c>last_user_*</c>) are the server's local time
    ///     with no offset, so they are given the server's current offset.
    /// </remarks>
    internal static string IndexUsageSql(bool withStatistics)
    {
        const string offset = "DATEPART(TZOFFSET, SYSDATETIMEOFFSET())";

        // tempdb is recreated every time the instance starts, so its create_date is the start, readable by any
        // login; sys.dm_os_sys_info.sqlserver_start_time says the same but needs a server-level permission.
        var window = withStatistics
            ? $"(SELECT TODATETIMEOFFSET(create_date, {offset}) FROM sys.databases WHERE name = N'tempdb')"
            : "CAST(NULL AS datetimeoffset)";

        var statistics = withStatistics
            ? $"""
               (SELECT SUM(ps.used_page_count) * CAST(8192 AS bigint) FROM sys.dm_db_partition_stats ps
                WHERE ps.object_id = i.object_id AND ps.index_id = i.index_id),
               CAST(ISNULL(us.user_seeks, 0) + ISNULL(us.user_scans, 0) + ISNULL(us.user_lookups, 0) AS bigint),
               TODATETIMEOFFSET((SELECT MAX(v) FROM (VALUES (us.last_user_seek), (us.last_user_scan), (us.last_user_lookup)) x(v)), {offset}),
               CAST(ISNULL(us.user_updates, 0) AS bigint)
               """
            : "CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS datetimeoffset), CAST(NULL AS bigint)";

        var usage = withStatistics
            ? "LEFT JOIN sys.dm_db_index_usage_stats us ON us.database_id = DB_ID() AND us.object_id = i.object_id AND us.index_id = i.index_id"
            : "";

        // The definition is rendered as the CREATE statement an operator would recognise: keys in order with
        // their direction, the INCLUDE list, and the filter of a filtered index.
        return $"""
                SELECT CASE WHEN OBJECT_ID(@table, N'U') IS NULL THEN 0 ELSE 1 END, {window};
                SELECT i.name,
                       CONCAT('CREATE ', CASE WHEN i.is_unique = 1 THEN 'UNIQUE ' ELSE '' END, i.type_desc COLLATE DATABASE_DEFAULT,
                              ' INDEX ', i.name, ' ON ', @table, ' (',
                              (SELECT STRING_AGG(CONVERT(nvarchar(max), c.name + CASE WHEN ic.is_descending_key = 1 THEN ' DESC' ELSE '' END), ', ')
                                      WITHIN GROUP (ORDER BY ic.key_ordinal)
                               FROM sys.index_columns ic
                               INNER JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                               WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0),
                              ')',
                              (SELECT ' INCLUDE (' + STRING_AGG(CONVERT(nvarchar(max), c.name), ', ') WITHIN GROUP (ORDER BY ic.index_column_id) + ')'
                               FROM sys.index_columns ic
                               INNER JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                               WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 1),
                              CASE WHEN i.has_filter = 1 THEN ' WHERE ' + i.filter_definition ELSE '' END),
                       i.is_unique, i.is_primary_key,
                       {statistics}
                FROM sys.indexes i
                {usage}
                WHERE i.object_id = OBJECT_ID(@table, N'U') AND i.type > 0 AND i.name IS NOT NULL;
                """;
    }
}
