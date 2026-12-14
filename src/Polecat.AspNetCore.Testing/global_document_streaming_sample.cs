namespace Polecat.AspNetCore.Testing;

// Compiled sample for docs/events/projections/multi-stream-projections.md (#1223). Never run; it only has to compile.
public static class GlobalDocumentStreamingSample
{
    public static void MapSalesReport(WebApplication app)
    {
        #region sample_polecat_streaming_global_document

        // The report's stored JSON goes straight to the response, with a 404 if it doesn't exist yet
        app.MapGet("/sales-report", (IQuerySession session) =>
            new StreamOne<SalesReport>(session.Query<SalesReport>().Where(x => x.Id == SalesReport.TheReport)));

        #endregion
    }

    // Stands in for the projected global document in the docs
    public class SalesReport
    {
        public const string TheReport = "sales";

        public string Id { get; set; } = TheReport;
        public decimal TotalRevenue { get; set; }
    }
}
