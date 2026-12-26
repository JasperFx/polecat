using JasperFx.Events;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Events;

public record ReportCreated(string Title);
public record SectionAdded(string SectionName);
public record ReportPublished;

public partial class Report
{
    public Guid Id { get; set; }
    public string Title { get; set; } = "";
    public int SectionCount { get; set; }
    public bool IsPublished { get; set; }

    public static Report Create(ReportCreated e) => new Report { Title = e.Title };
    public void Apply(SectionAdded e) => SectionCount++;
    public void Apply(ReportPublished e) => IsPublished = true;
}

// String-keyed variant of Report. Has its own Id type so the source generator
// emits a distinct `IGeneratedSyncEvolver<StringReport, string>` for it — the
// SG keys the generated evolver on the document's `Id` property type, so a
// single Report class can't double-serve Guid- and string-keyed streams the
// way it did under Polecat 3.x's FEC fallback.
public partial class StringReport
{
    public string Id { get; set; } = "";
    public string Title { get; set; } = "";
    public int SectionCount { get; set; }
    public bool IsPublished { get; set; }

    public static StringReport Create(ReportCreated e) => new StringReport { Title = e.Title };
    public void Apply(SectionAdded e) => SectionCount++;
    public void Apply(ReportPublished e) => IsPublished = true;
}

[Collection("integration")]
public class project_latest_tests : IntegrationContext
{
    public project_latest_tests(DefaultStoreFixture fixture) : base(fixture)
    {
    }

    #region sample_polecat_project_latest_example

    [Fact]
    public async Task includes_pending_events_from_start_stream()
    {
        var streamId = Guid.NewGuid();

        await using var session = theStore.LightweightSession();

        // Append events without committing
        session.Events.StartStream(streamId,
            new ReportCreated("Q1 Report"),
            new SectionAdded("Revenue"),
            new SectionAdded("Costs")
        );

        // ProjectLatest includes the pending events above
        var report = await session.Events.ProjectLatest<Report>(streamId, TestContext.Current.CancellationToken);

        report.ShouldNotBeNull();
        report.Title.ShouldBe("Q1 Report");
        report.SectionCount.ShouldBe(2);

        // SaveChangesAsync can happen later
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);
    }

    #endregion

    #region sample_polecat_project_latest_merge_example

    [Fact]
    public async Task includes_pending_events_after_committed_events()
    {
        var streamId = Guid.NewGuid();

        // First, commit some events
        await using (var session = theStore.LightweightSession())
        {
            session.Events.StartStream(streamId,
                new ReportCreated("Q1 Report"),
                new SectionAdded("Revenue")
            );
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // In a new session, append more events without committing
        await using (var session = theStore.LightweightSession())
        {
            session.Events.Append(streamId,
                new SectionAdded("Costs"),
                new SectionAdded("Outlook"),
                new ReportPublished()
            );

            // ProjectLatest merges the committed state with pending events
            var report = await session.Events.ProjectLatest<Report>(streamId, TestContext.Current.CancellationToken);

            report.ShouldNotBeNull();
            report.Title.ShouldBe("Q1 Report");
            report.SectionCount.ShouldBe(3);       // 1 committed + 2 pending
            report.IsPublished.ShouldBeTrue();      // from pending ReportPublished
        }
    }

    #endregion

}
