using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using Polecat.Storage;
using Xunit;

namespace Polecat.TestUtils;

/// <summary>
///     #1184: retries a fixture's setup once, in the same process, when it failed with SQL Server's error 102
///     ("Incorrect syntax near '…'") over a token that is not SQL text, and with nothing else.
/// </summary>
/// <remarks>
///     <para>
///         Every occurrence of #1184 has been SQL Server 2022 on Linux answering a multi-statement request with error
///         102 whose token is two or four bytes of something other than text (<c>'р앦'</c>, <c>'쑀'</c>, <c>'葀'</c>,
///         <c>'⑀'</c>): request framing read as statement text, not a statement Polecat or Weasel wrote. Most of them
///         came out of Weasel's batched catalog read inside <c>ApplyAllConfiguredChangesToDatabaseAsync</c>, during a
///         fixture's setup, before the fact's own body ran. It has never repeated on a rerun.
///     </para>
///     <para>
///         The match is held narrowly. The exception has to be a <see cref="SqlException" /> (itself, or the inner
///         exception of a wrapper) whose first error is number 102 and whose message is exactly "Incorrect syntax near
///         '…'." over one to four characters, none of them ASCII. A genuine syntax error in SQL that Polecat builds
///         names its own text (<c>','</c>, <c>'FROM'</c>, an identifier), so it is never retried. A failure on the
///         retry is not caught again: it propagates, and the test fails with it.
///     </para>
///     <para>
///         This sits in front of <c>build/SqlServerFramingRetryPolicy.cs</c>, which retries a whole TEST once in a
///         fresh process on the same signature. Retrying only the setup is cheaper and keeps the test's own result,
///         but it hides the occurrence from Bobcat's ledger, so every retry is logged: to the test's output when there
///         is a test, as an xUnit diagnostic message, and to standard error.
///     </para>
/// </remarks>
public static class SqlServerFramingRetry
{
    /// <summary>SQL Server's "Incorrect syntax near '%.*ls'."</summary>
    public const int SyntaxErrorNumber = 102;

    private static readonly Regex Message = new(
        @"^Incorrect syntax near '(?<token>[^']{1,4})'\.$",
        RegexOptions.CultureInvariant);

    /// <summary>
    ///     The token SQL Server quoted, when error <paramref name="number" /> with <paramref name="message" /> is
    ///     #1184's signature; otherwise null.
    /// </summary>
    public static string? FramingTokenIn(int number, string? message)
    {
        if (number != SyntaxErrorNumber || string.IsNullOrEmpty(message)) return null;

        var match = Message.Match(message);
        if (!match.Success) return null;

        var token = match.Groups["token"].Value;
        return token.All(c => c > 0x7F) ? token : null;
    }

    /// <summary>
    ///     The token SQL Server quoted, when <paramref name="exception" /> is, or wraps, #1184's
    ///     <see cref="SqlException" />; otherwise null.
    /// </summary>
    public static string? FramingTokenIn(Exception? exception)
    {
        for (var current = exception; current != null; current = current.InnerException)
        {
            if (current is SqlException sql)
            {
                var message = sql.Errors.Count > 0 ? sql.Errors[0].Message : sql.Message;
                return FramingTokenIn(sql.Number, message);
            }
        }

        return null;
    }

    /// <summary>
    ///     Run <paramref name="setUp" />, and run it once more if it failed with #1184's signature.
    /// </summary>
    /// <param name="what">What the setup does, for the log line ("applying the compliance store's schema").</param>
    public static async Task SetUpAsync(string what, Func<Task> setUp)
    {
        try
        {
            await setUp().ConfigureAwait(false);
        }
        catch (Exception ex) when (FramingTokenIn(ex) is { } token)
        {
            Log($"#1184: SQL Server reported a syntax error near '{token}' (bytes {BytesOf(token)}) while {what}, " +
                $"which is not SQL text; retrying the setup once. {ex.GetType().Name}: {ex.Message}");

            await setUp().ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     <c>ApplyAllConfiguredChangesToDatabaseAsync</c> for a fixture's setup, retried once on #1184's signature.
    /// </summary>
    public static Task ApplyAllConfiguredChangesForSetUpAsync(this PolecatDatabase database,
        CancellationToken ct = default)
        => SetUpAsync($"applying the configured schema to database '{database.Identifier}'",
            () => database.ApplyAllConfiguredChangesToDatabaseAsync(ct: ct));

    /// <summary>The UTF-16 code units of <paramref name="token" /> as the bytes on the wire, low byte first.</summary>
    public static string BytesOf(string token)
        => string.Join(" ", token.Select(c => $"{c & 0xFF:X2} {c >> 8:X2}"));

    private static void Log(string message)
    {
        var context = TestContext.Current;
        context.TestOutputHelper?.WriteLine(message);
        context.SendDiagnosticMessage(message);
        Console.Error.WriteLine(message);
    }
}
