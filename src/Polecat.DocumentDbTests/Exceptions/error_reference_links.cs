using System.Runtime.CompilerServices;
using JasperFx;
using Microsoft.Data.SqlClient;
using Polecat.Exceptions;

namespace Polecat.Tests.Exceptions;

/// <summary>
///     #1181 (jasperfx#1341, marten#6223). Polecat's own exceptions link to their page in Polecat's error reference,
///     through <c>HelpLink</c> and as the last line of the message, and every page they link to exists.
/// </summary>
public class error_reference_links
{
    public static IEnumerable<TheoryDataRow<Exception, string>> Exceptions()
    {
        var inner = new InvalidOperationException("the original failure");

        // SqlException has no public constructor, and only its type matters here
        var sqlException = (SqlException)RuntimeHelpers.GetUninitializedObject(typeof(SqlException));

        yield return new(new SessionTransactionUnusableException(inner), "session-transaction-unusable-exception");
        yield return new(SessionTransactionUnusableException.AfterRollback(inner), "session-transaction-unusable-exception");
        yield return new(new SnapshotWithoutStreamException(typeof(string), Guid.NewGuid()), "snapshot-without-stream-exception");
        yield return new(new InvalidTenantForDatabaseException("red", "polecat_red"), "invalid-tenant-for-database-exception");
        yield return new(new KeyTooLongException("red", "an-id", sqlException), "key-too-long-exception");
        yield return new(new NativeJsonNumberException("1E+40", "Amount"), "native-json-number-exception");
        yield return new(StringIdOutsideCodePageException.ForDocument("東京", typeof(string), "pc_doc_target", 1252),
            "string-id-outside-code-page-exception");
        yield return new(StringIdOutsideCodePageException.ForStream("東京", null, "pc_streams", 1252),
            "string-id-outside-code-page-exception");
        yield return new(new TenantIdOutsideCodePageException("東京", 1252), "tenant-id-outside-code-page-exception");
        yield return new(new ColumnValueOutsideCodePageException("correlation_id", "東京", 1252),
            "column-value-outside-code-page-exception");
    }

    [Theory]
    [MemberData(nameof(Exceptions))]
    public void links_to_its_error_reference_page(Exception exception, string slug)
    {
        var link = "https://polecat.jasperfx.net/errors/" + slug;

        exception.HelpLink.ShouldBe(link);
        exception.Message.ShouldEndWith(Environment.NewLine + ExceptionHelpLink.SeeLine(link));

        // Never twice, however often the message is read
        exception.Message.ShouldBe(exception.Message);
        exception.Message.Split(ExceptionHelpLink.SeeLine(link)).Length.ShouldBe(2);

        File.Exists(Path.Combine(docsErrorsFolder(), slug + ".md")).ShouldBeTrue($"docs/errors/{slug}.md");
    }

    [Fact]
    public void every_polecat_exception_has_a_page()
    {
        // A new exception in Polecat.Exceptions gets a page and a row above, or this fails
        var linked = Exceptions().Select(x => x.Data.Item1.GetType()).ToHashSet();

        var polecatExceptions = typeof(IDocumentStore).Assembly.GetExportedTypes()
            .Where(x => x.Namespace == "Polecat.Exceptions" && typeof(Exception).IsAssignableFrom(x))
            .ToList();

        polecatExceptions.ShouldNotBeEmpty();
        polecatExceptions.Where(x => !linked.Contains(x)).ShouldBeEmpty();
    }

    private static string docsErrorsFolder()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory != null && !Directory.Exists(Path.Combine(directory.FullName, "docs", "errors")))
        {
            directory = directory.Parent;
        }

        directory.ShouldNotBeNull("Could not find docs/errors above the test's base directory");
        return Path.Combine(directory.FullName, "docs", "errors");
    }
}
