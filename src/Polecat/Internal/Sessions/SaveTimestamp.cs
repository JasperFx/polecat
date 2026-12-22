using Microsoft.Data.SqlClient;
using Weasel.SqlServer;

namespace Polecat.Internal.Sessions;

/// <summary>
///     #1263: one timestamp for every document a save writes, as Marten's transaction timestamp gives it. The save puts
///     the server's clock in the connection's session context at the start of its document batch, and every metadata
///     stamp (<c>created_at</c>, <c>last_modified</c>, <c>deleted_at</c>) reads it from there.
/// </summary>
/// <remarks>
///     <para>
///         A save sends its writes as one <c>SqlBatch</c> of separate commands, so a T-SQL variable cannot carry the
///         value from one to the next, and SQL Server has no transaction timestamp to read instead. The session
///         context belongs to the connection, so it does.
///     </para>
///     <para>
///         <b>It never outlives the save.</b> The last command of the batch clears it, and a save that fails before
///         that clears it on its way out (<see cref="ClearAsync" />). A connection the pool hands out again has been
///         reset, which clears the session context too. Anything that writes without having set it, such as the async
///         daemon's projection batches, falls back to <c>SYSDATETIMEOFFSET()</c> per statement, as before.
///     </para>
/// </remarks>
internal static class SaveTimestamp
{
    internal const string ContextKey = "polecat.saved_at";

    /// <summary>
    ///     What a metadata stamp writes: the save's timestamp, or the statement's own clock outside a save.
    /// </summary>
    internal const string Sql =
        "ISNULL(CAST(SESSION_CONTEXT(N'" + ContextKey + "') AS datetimeoffset), SYSDATETIMEOFFSET())";

    // Terminated, because the first operation's statement can be a MERGE or begin with a CTE
    private const string SetSql =
        "DECLARE @pc_saved_at datetimeoffset = SYSDATETIMEOFFSET();\n"
        + "EXEC sp_set_session_context @key = N'" + ContextKey + "', @value = @pc_saved_at;\n";

    // Opens with a semicolon, because the last operation's statement can be a MERGE that has to be terminated
    private const string ClearSql =
        ";\nEXEC sp_set_session_context @key = N'" + ContextKey + "', @value = NULL;";

    /// <summary>Written at the start of the batch's first command, ahead of the first operation.</summary>
    internal static void WriteSet(ICommandBuilder builder) => builder.Append(SetSql);

    /// <summary>Written at the end of the batch's last command, after the last operation.</summary>
    internal static void WriteClear(ICommandBuilder builder) => builder.Append(ClearSql);

    /// <summary>
    ///     Clear it after a save that failed before its last command ran. Best effort: a connection that cannot run
    ///     this is broken, and the pool will not hand a broken connection out again.
    /// </summary>
    internal static async Task ClearAsync(SqlConnection? connection)
    {
        if (connection is not { State: System.Data.ConnectionState.Open }) return;

        try
        {
            await using var command = connection.CreateCommand();
            command.CommandText = ClearSql.TrimStart(';', '\n');
            await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Nothing to do: see the summary
        }
    }
}
