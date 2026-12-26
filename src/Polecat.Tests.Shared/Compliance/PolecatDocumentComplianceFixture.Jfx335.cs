using System.Linq.Expressions;
using System.Reflection;
using JasperFx.Events.ComplianceTests;
using JasperFx.Events.Documents;
using Polecat.Linq;
using Polecat.Linq.Metadata;
using Polecat.Patching;
using JasperFx.Events;
using Polecat.Storage;

namespace Polecat.Tests.Compliance;

/*
 * #1250: the capability flags and seams JasperFx 3.35.0 and 3.36.0 added to the document compliance fixture
 * (jasperfx#1469, #1471, #1473, #1474, #1488). A flag left false says why, in the comment beside it.
 */
public partial class PolecatDocumentComplianceFixture
{
    // ------------------------------------------------------------------ jasperfx#1474: patching

    /// <summary>
    ///     Polecat's <c>Patch&lt;T&gt;</c> extensions hand back the shared <c>IPatchExpression&lt;T&gt;</c>, including the
    ///     element-predicate overloads.
    /// </summary>
    public override bool SupportsPatching => true;

    /// <summary>
    ///     #1270: the element-predicate overloads (<c>Remove(x =&gt; x.Children, c =&gt; ...)</c>,
    ///     <c>AppendIfNotExists(..., predicate)</c>, <c>InsertIfNotExists(..., predicate)</c>) translate the predicate
    ///     into a search over the rows of <c>OPENJSON</c> on the array.
    /// </summary>
    public override bool SupportsPatchingByElementPredicate => true;

    /// <summary>
    ///     #1267 (JasperFx 3.37.0, jasperfx#1498): a patch Remove from an array member the stored document does not have
    ///     leaves the document unchanged, the member still absent.
    /// </summary>
    public override bool PatchRemoveLeavesAnAbsentMemberAbsent => true;

    /// <summary>
    ///     #1270 (marten#6406): the predicate form of Remove honours <c>RemoveFirst</c> / <c>RemoveAll</c> as the value
    ///     form does, with the same default.
    /// </summary>
    public override bool PatchRemoveByPredicateHonoursRemoveAction => true;

    public override IPatchExpression<T> Patch<T>(IDocumentSessionOperations session, object id)
    {
        var operations = PolecatSession(session);
        return id switch
        {
            Guid guid => operations.Patch<T>(guid),
            string text => operations.Patch<T>(text),
            int number => operations.Patch<T>(number),
            long number => operations.Patch<T>(number),
            _ => throw new ArgumentOutOfRangeException(nameof(id), id, "Polecat patches by Guid, string, int or long")
        };
    }

    public override IPatchExpression<T> PatchWhere<T>(IDocumentSessionOperations session,
        Expression<Func<T, bool>> filter)
        => PolecatSession(session).Patch(filter);

    // ------------------------------------------------------------------ jasperfx#1471: identities

    /// <summary>
    ///     int, long and string strong-typed ids, the numeric ones assigned through HiLo.
    /// </summary>
    public override bool SupportsStrongTypedNumericAndStringIds => true;

    public override bool SupportsNumericIdentityAssignment => true;

    // ------------------------------------------------------------------ jasperfx#1488: foreign keys

    /// <summary>
    ///     <c>Schema.For&lt;T&gt;().ForeignKey&lt;TReferenced&gt;(x =&gt; x.Member, fk =&gt; fk.OnDelete = ...)</c>, replayed from
    ///     <see cref="DocumentComplianceConfig.ForeignKeys" />.
    /// </summary>
    public override bool SupportsDocumentForeignKeys => true;

    /// <summary>
    ///     False, a gap: a Polecat document foreign key always references another document type's table
    ///     (<c>DocumentForeignKey.ReferenceDocumentType</c>); there is no way to declare one to a table of your own.
    /// </summary>
    public override bool SupportsExternalTableForeignKeys => false;

    public override bool SupportsForeignKeyOnIdentity => true;

    /// <summary>
    ///     A SQL Server foreign key violation (error 547) reaches the caller as SqlClient's own exception.
    /// </summary>
    public override Type ForeignKeyViolationExceptionType => typeof(Microsoft.Data.SqlClient.SqlException);

    // ------------------------------------------------------------------ jasperfx#1473: LINQ

    public override bool SupportsLinqTerminators => true;

    public override ComplianceLinqTerminators LinqTerminators { get; } = new PolecatLinqTerminators();

    public override bool SupportsLinqLast => true;

    public override bool RefusesUntranslatableLinqExpressions => true;

    /// <summary>
    ///     False, a divergence: string comparisons run under the database's collation, which for SQL Server's default
    ///     (<c>SQL_Latin1_General_CP1_CI_AS</c>) is case insensitive, so <c>x.Name == "Frodo"</c> matches "frodo" too.
    /// </summary>
    public override bool SupportsCaseSensitiveStringComparison => false;

    /// <summary>
    ///     False, a gap: the <see cref="StringComparison" /> overloads of <c>StartsWith</c>, <c>Contains</c> and
    ///     <c>EndsWith</c> are refused. Only the plain overloads translate.
    /// </summary>
    public override bool SupportsStringComparisonOverloads => false;

    /// <summary>
    ///     False, a divergence, as in Marten: <c>!=</c> and negated comparisons on nullable members translate with
    ///     SQL's three-valued logic, so a row whose member is null drops out where C# would keep it.
    /// </summary>
    public override bool LinqFollowsCSharpNullSemantics => false;

    /// <summary>
    ///     False, a gap: <c>Any(predicate)</c>, <c>All(predicate)</c>, a bare <c>Any()</c> and <c>Count()</c> over a
    ///     child collection member do not translate in a WHERE clause. A collection is queried with <c>Contains</c>
    ///     and <c>IsEmpty()</c> only.
    /// </summary>
    public override bool SupportsChildCollectionOperators => false;

    public override bool SupportsLinqGroupBy => true;

    public override bool SupportsLinqJoins => true;

    public override bool SupportsDatePartMembers => true;

    public override bool ComposesRepeatedPaging => true;

    public override bool SupportsWhereAfterSelect => true;

    public override bool SupportsWhereAfterAnonymousSelect => true;

    public override bool SupportsDistinctByOnDocuments => true;

    /// <summary>
    ///     False, a gap: <c>DistinctBy</c> after a <c>Select</c> needs an anonymous-type or object-initializer
    ///     projection, and the suite projects through a record's constructor, which is refused.
    /// </summary>
    public override bool SupportsDistinctByAfterSelect => false;

    public override bool SupportsComputedAggregateSelectors => true;

    public override bool SupportsOperatorsAfterPaging => true;

    public override bool SupportsAggregatesOverOrderedOrPagedQueries => true;

    public override bool SupportsSelectManyResultSelectors => true;

    public override bool SupportsOrderingGroupsBeforeTheSelect => true;

    public override bool SupportsCountPredicatesInHaving => true;

    /// <summary>
    ///     False, a gap: a scalar aggregate (<c>Sum</c>, <c>Count</c>, ...) after a <c>GroupJoin(...).SelectMany(...)</c>
    ///     is refused with a <c>BadLinqExpressionException</c> that says to materialize the joined rows.
    /// </summary>
    public override bool SupportsAggregatesOverJoins => false;

    // ------------------------------------------------------------------ jasperfx#1488: metadata

    /// <summary>
    ///     <c>Metadata(m =&gt; m.X.MapTo(x =&gt; x.Member))</c> for every column the suite names, replayed from
    ///     <see cref="DocumentComplianceConfig.MappedMetadataMembers" />.
    /// </summary>
    public override bool SupportsMappedMetadataMembers => true;

    /// <summary>
    ///     Polecat's <c>ModifiedSince</c> / <c>ModifiedBefore</c> / <c>CreatedSince</c> / <c>CreatedBefore</c> operators.
    /// </summary>
    public override bool SupportsMetadataTimestampQueries => true;

    public override IQueryable<T> ApplyMetadataTimestampFilter<T>(IQueryable<T> query, ComplianceTimestampFilter filter,
        DateTimeOffset instant)
        => filter switch
        {
            ComplianceTimestampFilter.ModifiedSince => query.ModifiedSince(instant),
            ComplianceTimestampFilter.ModifiedBefore => query.ModifiedBefore(instant),
            ComplianceTimestampFilter.CreatedSince => query.CreatedSince(instant),
            ComplianceTimestampFilter.CreatedBefore => query.CreatedBefore(instant),
            _ => throw new ArgumentOutOfRangeException(nameof(filter))
        };

    /// <summary>
    ///     <c>IQuerySession.SetHeader</c>, read back through <c>IMetadataContext.Headers</c>.
    /// </summary>
    public override bool SupportsSessionHeaders => true;

    public override void SetSessionHeader(IDocumentSessionOperations session, string key, object value)
        => PolecatSession(session).SetHeader(key, value);

    private static void ReplayJfx335Declarations(StoreOptions options, DocumentComplianceConfig config)
    {
        var mapMetadata = typeof(PolecatDocumentComplianceFixture)
            .GetMethod(nameof(MapMetadataMember), BindingFlags.NonPublic | BindingFlags.Static)!;
        foreach (var declaration in config.MappedMetadataMembers)
        {
            mapMetadata.MakeGenericMethod(declaration.DocumentType)
                .Invoke(null, [options, declaration.Column, declaration.MemberName]);
        }

        var trackCreated = typeof(PolecatDocumentComplianceFixture)
            .GetMethod(nameof(TrackCreatedAt), BindingFlags.NonPublic | BindingFlags.Static)!;
        foreach (var type in config.CreatedTimestampTypes)
        {
            trackCreated.MakeGenericMethod(type).Invoke(null, [options]);
        }

        var addForeignKey = typeof(PolecatDocumentComplianceFixture)
            .GetMethod(nameof(AddForeignKey), BindingFlags.NonPublic | BindingFlags.Static)!;
        foreach (var declaration in config.ForeignKeys)
        {
            addForeignKey.MakeGenericMethod(declaration.DocumentType, declaration.ReferencedType)
                .Invoke(null, [options, declaration.MemberName, declaration.CascadeDeletes]);
        }
    }

    private static Expression<Func<T, object?>> MemberLambda<T>(string memberName)
    {
        var parameter = Expression.Parameter(typeof(T), "x");
        var body = Expression.Convert(Expression.PropertyOrField(parameter, memberName), typeof(object));
        return Expression.Lambda<Func<T, object?>>(body, parameter);
    }

    private static void MapMetadataMember<T>(StoreOptions options, ComplianceMetadataColumn column, string memberName)
        where T : notnull
    {
        var lambda = MemberLambda<T>(memberName);
        options.Schema.For<T>().Metadata(m =>
        {
            var expression = column switch
            {
                ComplianceMetadataColumn.LastModified => m.LastModified,
                ComplianceMetadataColumn.CreatedAt => m.CreatedAt,
                ComplianceMetadataColumn.CorrelationId => m.CorrelationId,
                ComplianceMetadataColumn.CausationId => m.CausationId,
                ComplianceMetadataColumn.LastModifiedBy => m.LastModifiedBy,
                ComplianceMetadataColumn.Headers => m.Headers,
                _ => throw new ArgumentOutOfRangeException(nameof(column), column, null)
            };

            expression.MapTo(lambda);
        });
    }

    private static void TrackCreatedAt<T>(StoreOptions options) where T : notnull
        => options.Schema.For<T>().Metadata(m => m.CreatedAt.Enabled = true);

    private static void AddForeignKey<T, TReferenced>(StoreOptions options, string memberName, bool cascadeDeletes)
        where T : notnull
        => options.Schema.For<T>().ForeignKey<TReferenced>(MemberLambda<T>(memberName), fk =>
        {
            if (cascadeDeletes)
            {
                fk.OnDelete = Weasel.Core.CascadeAction.Cascade;
            }
        });

    /// <summary>
    ///     Polecat's own asynchronous terminators, named through <see cref="PolecatQueryableExtensions" /> so the
    ///     shared contract's same-named terminators cannot be picked instead. Sum and Average have no generic overload
    ///     in Polecat, so they go straight to the provider with the <c>Queryable</c> call a synchronous one would build.
    /// </summary>
    private sealed class PolecatLinqTerminators : ComplianceLinqTerminators
    {
        public override Task<T> FirstAsync<T>(IQueryable<T> queryable, CancellationToken token)
            => PolecatQueryableExtensions.FirstAsync(queryable, token);

        public override Task<T> SingleAsync<T>(IQueryable<T> queryable, CancellationToken token)
            => PolecatQueryableExtensions.SingleAsync(queryable, token);

        public override Task<T?> SingleOrDefaultAsync<T>(IQueryable<T> queryable, CancellationToken token)
            where T : default
            => PolecatQueryableExtensions.SingleOrDefaultAsync(queryable, token);

        public override Task<long> LongCountAsync<T>(IQueryable<T> queryable, CancellationToken token)
            => PolecatQueryableExtensions.LongCountAsync(queryable, token);

        public override Task<TResult> SumAsync<T, TResult>(IQueryable<T> queryable,
            Expression<Func<T, TResult>> selector, CancellationToken token)
            => providerFor(queryable).ExecuteAsync<TResult>(
                Expression.Call(typeof(Queryable), nameof(Queryable.Sum), [typeof(T)], queryable.Expression,
                    Expression.Quote(selector)), token);

        public override Task<TResult> MinAsync<T, TResult>(IQueryable<T> queryable,
            Expression<Func<T, TResult>> selector, CancellationToken token)
            => PolecatQueryableExtensions.MinAsync(queryable, selector, token);

        public override Task<TResult> MaxAsync<T, TResult>(IQueryable<T> queryable,
            Expression<Func<T, TResult>> selector, CancellationToken token)
            => PolecatQueryableExtensions.MaxAsync(queryable, selector, token);

        public override async Task<double> AverageAsync<T, TMember>(IQueryable<T> queryable,
            Expression<Func<T, TMember>> selector, CancellationToken token)
        {
            var call = Expression.Call(typeof(Queryable), nameof(Queryable.Average), [typeof(T)], queryable.Expression,
                Expression.Quote(selector));
            var provider = providerFor(queryable);

            // Queryable.Average answers double for int, long and double, decimal for decimal and float for float
            if (call.Type == typeof(decimal)) return (double)await provider.ExecuteAsync<decimal>(call, token);
            if (call.Type == typeof(decimal?)) return (double)(await provider.ExecuteAsync<decimal?>(call, token) ?? 0m);
            if (call.Type == typeof(float)) return await provider.ExecuteAsync<float>(call, token);
            if (call.Type == typeof(float?)) return await provider.ExecuteAsync<float?>(call, token) ?? 0f;
            if (call.Type == typeof(double?)) return await provider.ExecuteAsync<double?>(call, token) ?? 0d;

            return await provider.ExecuteAsync<double>(call, token);
        }

        public override Task<T> LastAsync<T>(IQueryable<T> queryable, CancellationToken token)
            => PolecatQueryableExtensions.LastAsync(queryable, token);

        public override Task<T?> LastOrDefaultAsync<T>(IQueryable<T> queryable, CancellationToken token)
            where T : default
            => PolecatQueryableExtensions.LastOrDefaultAsync(queryable, token);

        private static IPolecatAsyncQueryProvider providerFor<T>(IQueryable<T> queryable)
            => queryable.Provider as IPolecatAsyncQueryProvider ?? throw new InvalidOperationException(
                "Expected a Polecat queryable from session.Query<T>()");
    }
}
