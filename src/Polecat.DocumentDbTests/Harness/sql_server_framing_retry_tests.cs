namespace Polecat.Tests.Harness;

/// <summary>
///     #1184: the harness retries a fixture's setup once on SQL Server 2022's framing error, and on nothing else.
///     These pin how narrow the match is; no database is involved.
/// </summary>
public class sql_server_framing_retry_tests
{
    [Theory]
    [InlineData("Incorrect syntax near 'р앦'.", "р앦")] // 40 04 66 C5, the first occurrence
    [InlineData("Incorrect syntax near '쑀'.", "쑀")] // 40 C4
    [InlineData("Incorrect syntax near '葀'.", "葀")] // 40 84, 2026-12-26
    [InlineData("Incorrect syntax near '⑀'.", "⑀")] // 40 24, 2026-12-26
    public void the_framing_error_is_recognised(string message, string token)
    {
        SqlServerFramingRetry.FramingTokenIn(102, message).ShouldBe(token);
    }

    [Theory]
    [InlineData(102, "Incorrect syntax near ','.")]
    [InlineData(102, "Incorrect syntax near 'FROM'.")]
    [InlineData(102, "Incorrect syntax near 'a葀'.")] // any ASCII at all means it was text
    [InlineData(102, "Incorrect syntax near '葀葀葀葀葀'.")] // longer than the framing ever was
    [InlineData(102, "Incorrect syntax near '葀'. Expecting ID.")] // not exactly the server's message
    [InlineData(156, "Incorrect syntax near '葀'.")] // another error number
    [InlineData(102, "")]
    [InlineData(102, null)]
    public void nothing_else_is(int number, string? message)
    {
        SqlServerFramingRetry.FramingTokenIn(number, message).ShouldBeNull();
    }

    [Fact]
    public void the_bytes_are_the_wire_order()
    {
        SqlServerFramingRetry.BytesOf("р앦").ShouldBe("40 04 66 C5");
        SqlServerFramingRetry.BytesOf("葀").ShouldBe("40 84");
    }

    [Fact]
    public void an_exception_that_is_not_a_sql_exception_is_not_retried()
    {
        SqlServerFramingRetry.FramingTokenIn(new InvalidOperationException("Incorrect syntax near '葀'.")).ShouldBeNull();
    }

    [Fact]
    public async Task a_setup_that_fails_otherwise_runs_once()
    {
        var calls = 0;

        await Should.ThrowAsync<InvalidOperationException>(() => SqlServerFramingRetry.SetUpAsync("testing", () =>
        {
            calls++;
            throw new InvalidOperationException("Incorrect syntax near '葀'.");
        }));

        calls.ShouldBe(1);
    }

    [Fact]
    public async Task a_setup_that_succeeds_runs_once()
    {
        var calls = 0;

        await SqlServerFramingRetry.SetUpAsync("testing", () =>
        {
            calls++;
            return Task.CompletedTask;
        });

        calls.ShouldBe(1);
    }
}
