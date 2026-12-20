using System.Linq.Expressions;
using Polecat.Batching;
using Polecat.Linq;
using Polecat.Linq.Members;
using Polecat.Linq.Parsing;
using Polecat.Linq.SqlGeneration;
using Polecat.Serialization;

namespace Polecat.Internal.Batching;

internal class BatchedQueryable<T> : IBatchedQueryable<T> where T : class
{
    private readonly BatchedQuery _batch;
    private readonly DocumentProvider _provider;
    private readonly StoreOptions _options;
    private readonly string _tenantId;

    /// <summary>polecat#1048: the batch's session's tenant scope.</summary>
    internal SessionTenantScope? TenantScope { get; init; }
    private readonly ISerializer _serializer;
    private readonly List<Expression<Func<T, bool>>> _predicates = [];

    public BatchedQueryable(BatchedQuery batch, DocumentProvider provider, StoreOptions options,
        string tenantId, ISerializer serializer)
    {
        _batch = batch;
        _provider = provider;
        _options = options;
        _tenantId = tenantId;
        _serializer = serializer;
    }

    public IBatchedQueryable<T> Where(Expression<Func<T, bool>> predicate)
    {
        _predicates.Add(predicate);
        return this;
    }

    public Task<IReadOnlyList<T>> ToList()
    {
        var statement = BuildStatement();
        var item = new QueryListBatchItem<T>(statement, _serializer, WholeDocumentSelector(statement));
        _batch.AddItem(item);
        return item.Result;
    }

    public Task<int> Count()
    {
        var statement = BuildStatement();
        var item = new QueryCountBatchItem(statement);
        _batch.AddItem(item);
        return item.Result;
    }

    public Task<bool> Any()
    {
        var statement = BuildStatement();
        var item = new QueryAnyBatchItem(statement);
        _batch.AddItem(item);
        return item.Result;
    }

    public Task<T?> FirstOrDefault()
    {
        var statement = BuildStatement();
        var item = new QueryFirstOrDefaultBatchItem<T>(statement, _serializer, WholeDocumentSelector(statement));
        _batch.AddItem(item);
        return item.Result;
    }

    /// <summary>
    ///     Port of marten#6351: a batched query for whole documents reads the same columns and materializes through
    ///     the same closed-shape selector as <c>session.Query&lt;T&gt;()</c>, rather than deserializing the bare
    ///     <c>data</c> column. That is what puts an <see cref="JasperFx.IBinaryDocument" />'s payload, and every
    ///     mapped metadata member, back on the document.
    /// </summary>
    private Func<Weasel.Storage.ISelector<T>> WholeDocumentSelector(Statement statement)
    {
        var clause = _batch.QueryOnlySelectClauseFor<T>();
        statement.SelectColumns = string.Join(", ", clause.SelectFields());
        var session = _batch.StorageSession;
        return () => (Weasel.Storage.ISelector<T>)clause.BuildSelector(session);
    }

    private Statement BuildStatement()
    {
        var memberFactory = new MemberFactory(_options, _provider.Mapping);
        var whereParser = new WhereClauseParser(memberFactory);

        var statement = new Statement
        {
            FromTable = _provider.Mapping.QualifiedTableName,
            SelectColumns = "data"
        };

        // Apply Where predicates
        foreach (var predicate in _predicates)
        {
            var fragment = whereParser.Parse(predicate.Body);
            statement.Wheres.Add(fragment);
        }

        statement.Wheres.AddRange(ImplicitFilters.For(_provider.Mapping, typeof(T), _tenantId, scope: TenantScope));

        return statement;
    }
}
