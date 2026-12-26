using Microsoft.Data.SqlClient;

namespace Polecat.TestUtils;

/// <summary>
///     Cleanup for the SQL Server logins a test creates.
/// </summary>
public static class ServerLogins
{
    /// <summary>
    ///     Drops <paramref name="login" /> and its user in the current catalog, first ending every session the
    ///     login still has on the server.
    /// </summary>
    /// <remarks>
    ///     <c>DROP LOGIN</c> is refused with Msg 15434 ("Could not drop login ... as the user is currently logged
    ///     in") while any session for the login exists, and a disposed client connection does not mean the
    ///     session is gone: SQL Server tears down a closed connection's session asynchronously, so a drop
    ///     straight after the test's last connection closes can still find it (#1202). So every remaining
    ///     session is killed, and the drop waits until the server reports none.
    /// </remarks>
    public static async Task DropAsync(string login, CancellationToken token)
    {
        await using var conn = new SqlConnection(ConnectionSource.ConnectionString);
        await conn.OpenAsync(token);

        await execAsync(conn, $"IF USER_ID(N'{login}') IS NOT NULL DROP USER [{login}];", token);

        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            var sessions = await sessionsForAsync(conn, login, token);
            if (sessions.Count == 0) break;

            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException(
                    $"Login '{login}' still has session(s) {string.Join(", ", sessions)} after 30 seconds of KILL");
            }

            foreach (var session in sessions)
            {
                try
                {
                    await execAsync(conn, $"KILL {session};", token);
                }
                // The session ended on its own between the read and the KILL. 6106: "Process ID n is not an active
                // process ID". 6107: "Only user processes can be killed", when a system task has already reused its
                // session id. Either way the login's session is gone, and the next read says so.
                catch (SqlException e) when (e.Number is 6106 or 6107)
                {
                }
            }

            await Task.Delay(50, token);
        }

        await execAsync(conn, $"IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}];", token);
    }

    private static async Task<List<int>> sessionsForAsync(SqlConnection conn, string login, CancellationToken token)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT session_id FROM sys.dm_exec_sessions WHERE login_name = @login";
        cmd.Parameters.AddWithValue("@login", login);

        var sessions = new List<int>();
        await using var reader = await cmd.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
        {
            sessions.Add(reader.GetInt16(0));
        }

        return sessions;
    }

    private static async Task execAsync(SqlConnection conn, string sql, CancellationToken token)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(token);
    }
}
