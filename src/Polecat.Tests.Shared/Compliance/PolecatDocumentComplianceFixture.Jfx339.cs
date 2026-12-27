using System.Linq.Expressions;
using JasperFx;
using JasperFx.Events.ComplianceTests;
using JasperFx.Events.Documents;
using Microsoft.Data.SqlClient;
using Polecat.Batching;
using Weasel.Core;

namespace Polecat.Tests.Compliance;

/*
 * #1283: the capability flags and seams JasperFx 3.39 added to the document compliance fixture (jasperfx#1502,
 * #1503, #1522, #1523, #1529). A flag left false says why, in the comment beside it.
 */
public partial class PolecatDocumentComplianceFixture
{
    // ------------------------------------------------------------------ jasperfx#1503: version-checked deletes

    /// <summary>marten#6285's twin: <c>DeleteExpectedVersion</c> / <c>DeleteExpectedRevision</c> on <c>IDocumentOperations</c>.</summary>
    public override bool SupportsVersionCheckedDeletes => true;

    /// <summary>marten#6379's twin: <c>AssertExpectedVersion</c> / <c>AssertExpectedRevision</c>.</summary>
    public override bool SupportsExpectedVersionAssertions => true;

    // Cast to the operations interface, not the session class: the tenancy facts pass the scope ForTenant returned
    private static IDocumentOperations operationsOf(IDocumentWriteOperations session) => (IDocumentOperations)session;

    public override void DeleteExpectedVersion<T>(IDocumentWriteOperations session, object id, Guid version)
        => operationsOf(session).DeleteExpectedVersion<T>(id, version);

    public override void DeleteEntityExpectedVersion<T>(IDocumentWriteOperations session, T entity, Guid version)
        => operationsOf(session).DeleteExpectedVersion(entity, version);

    public override void DeleteExpectedRevision<T>(IDocumentWriteOperations session, object id, long revision)
        => operationsOf(session).DeleteExpectedRevision<T>(id, revision);

    public override void DeleteEntityExpectedRevision<T>(IDocumentWriteOperations session, T entity, long revision)
        => operationsOf(session).DeleteExpectedRevision(entity, revision);

    public override void AssertExpectedVersion<T>(IDocumentWriteOperations session, object id, Guid version)
        => operationsOf(session).AssertExpectedVersion<T>(id, version);

    public override void AssertEntityExpectedVersion<T>(IDocumentWriteOperations session, T entity, Guid version)
        => operationsOf(session).AssertExpectedVersion(entity, version);

    public override void AssertExpectedRevision<T>(IDocumentWriteOperations session, object id, long revision)
        => operationsOf(session).AssertExpectedRevision<T>(id, revision);

    // ------------------------------------------------------------------ jasperfx#1522: binary documents

    /// <summary>A binary payload can only be tested for null in LINQ; any other comparison is refused.</summary>
    public override bool RefusesBinaryPayloadComparisons => true;

    /// <summary><c>session.CreateBatchQuery()</c>.</summary>
    public override bool SupportsBatchedDocumentQueries => true;

    public override IComplianceDocumentBatch CreateDocumentBatch(IDocumentReadOperations session)
        => new PolecatComplianceDocumentBatch(((IQuerySession)session).CreateBatchQuery());

    /// <summary><c>Advanced.BulkInsertAsync</c>.</summary>
    public override bool SupportsBulkInsert => true;

    public override Task BulkInsertAsync<T>(IReadOnlyCollection<T> documents, bool overwriteExisting, string? tenantId,
        CancellationToken token)
        => RequireStore().Advanced.BulkInsertAsync(documents,
            overwriteExisting ? BulkInsertMode.OverwriteExisting : BulkInsertMode.InsertsOnly, 200,
            tenantId ?? StorageConstants.DefaultTenantId, token);

    /// <summary><c>IDocumentStore.IdentitySession()</c>.</summary>
    public override bool SupportsIdentityMapSessions => true;

    public override IDocumentSessionOperations IdentitySession() => RequireStore().IdentitySession();

    /// <summary>False, a divergence: Polecat sessions are lightweight or identity map only, with no dirty tracking.</summary>
    public override bool SupportsDirtyTrackedSessions => false;

    /// <summary>False, a divergence: Polecat has no <c>Include()</c> operator (see the LINQ docs).</summary>
    public override bool SupportsInclude => false;

    // ------------------------------------------------------------------ jasperfx#1502: reads through a tenant view

    /// <summary>
    ///     False for now. The two plain facts pass (reads through a view answer that tenant's documents, and version
    ///     tracking is per tenant), but the flag also gates three identity-map facts that fail on Polecat, a gap in how a
    ///     <c>ForTenant()</c> view keeps its identity map rather than a one-line fix:
    ///     <c>a_pending_write_is_visible_only_through_its_own_tenant_view</c> (the view's own load doesn't see what it
    ///     stored), <c>a_tenant_view_of_the_sessions_own_tenant_shares_its_identity_map</c> (a view of the session's own
    ///     tenant hands back a new instance) and <c>each_tenant_view_keeps_its_own_identity_map</c> (a Store through one
    ///     view collides with another view's instance). Turn it on with that fix.
    /// </summary>
    public override bool SupportsTenantScopedReads => false;

    // ------------------------------------------------------------------ jasperfx#1523: indexing into arrays

    /// <summary>An index past the end reads as SQL NULL, so it matches nothing.</summary>
    public override bool ReadsAnIndexPastTheEndAsMissing => true;

    /// <summary>A selected index past the end reads the element type's default.</summary>
    public override bool SelectsAnIndexPastTheEndAsDefault => true;

    /// <summary>
    ///     SQL Server sorts NULL first. Worked out from SQL Server's NULL ordering at first, and checked against the
    ///     server by <c>missing_array_element_sort_order</c> (Polecat.LinqTests), ascending and descending.
    /// </summary>
    public override ComplianceMissingValueOrder MissingArrayElementsSort => ComplianceMissingValueOrder.First;

    public override bool SupportsIndexedEnumTimestampAndGuidElements => true;

    public override bool SupportsIndexingACollectionOfAnIndexedChild => true;

    public override bool RefusesAnIndexComputedFromTheDocument => true;

    // ------------------------------------------------------------------ jasperfx#1529: C# unions

    /// <summary>#808: a union member is stored as its active case. The facts compile on .NET 11 only.</summary>
    public override bool SupportsUnionTypes => true;

    /// <summary>
    ///     Polecat's serializer camelCases member names by default (<c>JsonNamingPolicy.CamelCase</c>), so a stored key is
    ///     the member name through the store's own naming policy. JasperFx's remarks group Polecat with Marten here, but
    ///     a JSON body written with the C# names (as <see cref="OverwriteStoredJsonAsync{T}" /> is handed) reads back with
    ///     every member missing.
    /// </summary>
    public override string StoredMemberName(string memberName)
        => RequireStore().Options.Serializer is Polecat.Serialization.Serializer { Options.PropertyNamingPolicy: { } policy }
            ? policy.ConvertName(memberName)
            : memberName;

    /// <summary>An <c>UPDATE</c> of the document's data column, as an earlier version of the application wrote it.</summary>
    public override bool SupportsOverwritingStoredJson => true;

    public override async Task OverwriteStoredJsonAsync<T>(object id, string json)
    {
        var store = RequireStore();
        var table = store.Options.Providers.GetProvider<T>().Mapping.QualifiedTableName;

        await using var conn = new SqlConnection(store.Options.ConnectionString);
        await conn.OpenAsync();

        await using var cmd = conn.CreateCommand();
        // A whole-value write, never JSON_MODIFY (#907)
        cmd.CommandText = $"UPDATE {table} SET data = @json WHERE id = @id;";
        cmd.Parameters.AddWithValue("@json", json);
        cmd.Parameters.AddWithValue("@id", id);

        var rows = await cmd.ExecuteNonQueryAsync();
        if (rows == 0)
        {
            throw new InvalidOperationException($"No {typeof(T).Name} document with id {id} to overwrite");
        }
    }

    internal sealed class PolecatComplianceDocumentBatch(IBatchedQuery batch) : IComplianceDocumentBatch
    {
        public Task<T?> Load<T>(object id) where T : class
            => id switch
            {
                Guid guid => batch.Load<T>(guid),
                string text => batch.Load<T>(text),
                int number => batch.Load<T>(number),
                long number => batch.Load<T>(number),
                _ => throw new ArgumentOutOfRangeException(nameof(id),
                    $"Polecat's batched Load takes a Guid, string, int or long id, not {id.GetType().FullName}")
            };

        public Task<IReadOnlyList<T>> LoadMany<T>(params object[] ids) where T : class
        {
            if (ids.All(x => x is Guid)) return batch.LoadMany<T>(ids.Cast<Guid>().ToArray());
            if (ids.All(x => x is string)) return batch.LoadMany<T>(ids.Cast<string>().ToArray());

            throw new ArgumentOutOfRangeException(nameof(ids),
                "Polecat's batched LoadMany takes Guid or string ids, all of one type");
        }

        public Task<IReadOnlyList<T>> Query<T>(Expression<Func<T, bool>> filter) where T : class
            => batch.Query<T>().Where(filter).ToList();

        public Task<T?> FirstOrDefault<T>(Expression<Func<T, bool>> filter) where T : class
            => batch.Query<T>().Where(filter).FirstOrDefault();

        public Task ExecuteAsync(CancellationToken token) => batch.Execute(token);
    }
}
