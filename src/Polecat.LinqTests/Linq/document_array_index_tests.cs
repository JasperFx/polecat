using Polecat.Linq;
using Polecat.Tests.Harness;

namespace Polecat.Tests.Linq;

// gh-1014 (marten#5949, marten#5943, 23adf23e9): an index into a document's arrays and lists -- x.Values[1],
// x.Grid[1][0], x.Children[0].Name, x.Values.ElementAt(2) -- in Where, OrderBy and Select, read as a JSON path.
//
// #1283 (jasperfx#1523): every index fact here is LinqChildCollectionCompliance's now, over its own
// ComplianceIndexedDocument, with the assertions merged across Marten, Polecat and Fisher. That settled what this file
// left contradictory: an index past the end selected in a Select reads the element's default (it does not throw), and
// an index past the end sorts first, as SQL Server sorts NULL. What stays is the one predicate that isn't an index.

public class CalcIndexedDoc
{
    public Guid Id { get; set; }
    public int Number { get; set; }
    public bool[] Flags { get; set; } = [];
}

public class document_array_index_tests : OneOffConfigurationsContext
{
    private static readonly CalcIndexedDoc[] Docs = Enumerable.Range(1, 6).Select(i => new CalcIndexedDoc
    {
        Id = Guid.NewGuid(),
        Number = i,
        Flags = [i % 2 == 0, i > 3]
    }).ToArray();

    private static CancellationToken Ct => CalcQueries.Ct;

    // A bool[] on the document could not be resolved at all in Marten before #5949. Marten's other case,
    // x.Flags.Any(f => f), needs Any(predicate) over a document collection, which Polecat does not translate.
    [Fact]
    public async Task bool_collection_contains()
    {
        await using (var session = theStore.LightweightSession())
        {
            foreach (var doc in Docs) session.Store(doc);
            await session.SaveChangesAsync(Ct);
        }

        var expected = Docs.Where(x => x.Flags.Contains(true) && x.Number < 4).Select(x => x.Number).OrderBy(x => x)
            .ToList();
        expected.ShouldNotBeEmpty();
        expected.Count.ShouldBeLessThan(Docs.Length);

        await using var query = theStore.QuerySession();
        await CalcQueries.ShouldMatchAsync(
            () => query.Query<CalcIndexedDoc>().Where(x => x.Flags.Contains(true) && x.Number < 4)
                .Select(x => x.Number).ToListAsync(Ct),
            actual => actual.OrderBy(x => x).ToList().ShouldBe(expected));
    }
}
