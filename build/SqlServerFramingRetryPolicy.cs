using System.Linq;
using System.Text.RegularExpressions;
using Bobcat.Resilience;

/// <summary>
///     Retries a test once, in a fresh process, when it failed with #1184's signature and nothing else:
///     SQL Server's error 102, "Incorrect syntax near '…'", where the token is not SQL text.
/// </summary>
/// <remarks>
///     <para>
///         Every occurrence of #1184 has been a multi-statement request that SQL Server answered with a syntax
///         error whose token is two or four bytes of something other than text (<c>'р앦'</c>, <c>'忠밅'</c>,
///         <c>'葀'</c>, <c>'⑀'</c>): framing read as statement text, not a statement Polecat wrote. It is
///         intermittent, a different test each time, and has never repeated on a rerun.
///     </para>
///     <para>
///         The signature is held narrowly so that nothing else is retried. The token must be one to four
///         characters with no ASCII in them: a genuine syntax error in SQL that Polecat builds names its own text
///         (<c>','</c>, <c>'FROM'</c>, an identifier). A non-ASCII identifier that is really wrong fails again
///         on the retry, so it still goes red; one retry is all it gets.
///     </para>
///     <para>
///         The retry spends the run's ordinary budget (two attempts per test, 25 retries per run), so
///         <c>--disable-test-retry</c> turns it off too. A pass on retry is reported as flaky in the job summary
///         and the ledger, never as a clean pass, so how often #1184 happens stays visible.
///     </para>
/// </remarks>
sealed class SqlServerFramingRetryPolicy : IFailurePolicy
{
    // "Microsoft.Data.SqlClient.SqlException : Incorrect syntax near '葀'." as MTP reports it, or the same error
    // wrapped in a test's own message ("... SqlException (0x80131904): Incorrect syntax near '忠밅'."). Anchored
    // on the exception type, so an assertion that merely quotes the phrase is not taken for the server's error.
    static readonly Regex Signature = new(
        @"SqlException[^'\r\n]{0,40}?Incorrect syntax near '(?<token>[^']{1,4})'\.",
        RegexOptions.CultureInvariant);

    /// <summary>The token SQL Server quoted, when <paramref name="message" /> is #1184's error; otherwise null.</summary>
    public static string? FramingTokenIn(string? message)
    {
        if (string.IsNullOrEmpty(message)) return null;

        var match = Signature.Match(message);
        if (!match.Success) return null;

        var token = match.Groups["token"].Value;
        return token.All(c => c > 0x7F) ? token : null;
    }

    public Disposition? Decide(AttemptContext attempt)
    {
        if (attempt.Succeeded) return null;

        var token = FramingTokenIn(attempt.Failure?.Message) ?? FramingTokenIn(attempt.Exception?.Message);
        if (token is null) return null;

        // Bobcat books the retry against the budget and fails the test when the budget says no
        var bytes = string.Join(" ", token.Select(c => $"{(int)c & 0xFF:X2} {(int)c >> 8:X2}"));
        return Disposition.RetryInFreshProcess(
            $"#1184: SQL Server reported a syntax error near '{token}' (bytes {bytes}), which is not SQL text; retrying once");
    }
}
