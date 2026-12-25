using System.Globalization;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

/// <summary>
///     marten#6342 parity: Marten turned numeric DCB tag values into text with the current culture on some write
///     paths, so under a culture that writes a non-ASCII minus a negative tag failed to append, and the stored text
///     disagreed with the invariant key its tag version rows were kept under. Polecat binds numeric tags natively,
///     but its <c>pc_dcb_tag_version</c> keys are text, written from .NET on one path and from SQL on another (the
///     tombstone's erasure), so this checks they still agree under those cultures.
/// </summary>
public class marten_6342_numeric_tag_values_under_other_cultures : OneOffConfigurationsContext
{
    private const string Schema = nameof(marten_6342_numeric_tag_values_under_other_cultures);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("sv-SE")]
    [InlineData("fa-IR")]
    [InlineData("ar-SA")]
    public async Task negative_numeric_tags_round_trip_under_the_culture(string cultureName)
    {
        ConfigureStore(opts =>
        {
            opts.Events.AddEventType<StudentEnrolled>();
            opts.Events.RegisterTagType<ErasureNumber>("culture_number").ForAggregate<StudentCourseEnrollment>();
            opts.Events.RegisterTagType<ErasureAccount>("culture_account").ForAggregate<StudentCourseEnrollment>();
        });
        await theDatabase.ApplyAllConfiguredChangesToDatabaseAsync(ct: Ct);

        var original = CultureInfo.CurrentCulture;
        var originalUi = CultureInfo.CurrentUICulture;
        CultureInfo.CurrentCulture = CultureInfo.CurrentUICulture = CultureInfo.GetCultureInfo(cultureName);
        try
        {
            // the culture really does write a negative number some other way than "-42"
            (-42).ToString().ShouldNotBe("-42");

            var number = new ErasureNumber(-42);
            var account = new ErasureAccount(-7_000_000_000L);
            var streamId = Guid.NewGuid();

            await using (var session = theStore.LightweightSession())
            {
                var tagged = session.Events.BuildEvent(new StudentEnrolled("Ann", "Math"));
                tagged.WithTag(number, account);
                session.Events.Append(streamId, tagged);
                await session.SaveChangesAsync(Ct);
            }

            await using (var query = theStore.QuerySession())
            {
                (await query.Events.QueryByTagsAsync(new EventTagQuery().Or<ErasureNumber>(number), Ct)).Count
                    .ShouldBe(1);
                (await query.Events.QueryByTagsAsync(new EventTagQuery().Or<ErasureAccount>(account), Ct)).Count
                    .ShouldBe(1);
            }

            // the version rows are keyed by the invariant text
            (await versionRowsAsync("-42")).ShouldBe(1);
            (await versionRowsAsync("-7000000000")).ShouldBe(1);

            // a boundary on the tag sees a concurrent append to it
            await using (var first = theStore.LightweightSession())
            {
                var boundary = await first.Events.FetchForWritingByTags<StudentCourseEnrollment>(
                    new EventTagQuery().Or<ErasureNumber>(number), Ct);

                await using (var second = theStore.LightweightSession())
                {
                    var competing = second.Events.BuildEvent(new StudentEnrolled("Bob", "Math"));
                    competing.WithTag(number);
                    second.Events.Append(Guid.NewGuid(), competing);
                    await second.SaveChangesAsync(Ct);
                }

                var late = first.Events.BuildEvent(new StudentEnrolled("Cid", "Math"));
                late.WithTag(number);
                boundary.AppendOne(late);
                await Should.ThrowAsync<Exception>(() => first.SaveChangesAsync(Ct));
            }

            // the tombstone's erasure, which computes its keys in SQL, finds the rows .NET wrote
            await using (var session = theStore.LightweightSession())
            {
                session.Events.TombstoneStream(streamId);
                await session.SaveChangesAsync(Ct);
            }

            (await versionRowsAsync("-7000000000")).ShouldBe(0);
            (await versionRowsAsync("-42")).ShouldBe(1);
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
            CultureInfo.CurrentUICulture = originalUi;
        }
    }

    private async Task<long> versionRowsAsync(string tagValue)
    {
        await using var conn = await OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            $"SELECT COUNT(*) FROM [{Schema}].[pc_dcb_tag_version] WHERE CHARINDEX(':', tag_table) = 0 AND tag_value = @value";
        cmd.Parameters.AddWithValue("@value", tagValue);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(Ct));
    }
}
