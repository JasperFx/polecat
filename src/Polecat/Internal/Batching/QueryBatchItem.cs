using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Polecat.Linq.SqlGeneration;
using Polecat.Serialization;
using Weasel.SqlServer;

namespace Polecat.Internal.Batching;

[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: deserializes batch query results via ISerializer.FromJson. T is preserved by IBatch.Query<T>() registration on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.FromJson is annotated RDC. AOT consumers supply a source-generator-backed impl.")]
internal class QueryListBatchItem<T> : IBatchQueryItem where T : class
{
    private readonly TaskCompletionSource<IReadOnlyList<T>> _tcs = new();
    private readonly Statement _statement;
    private readonly ISerializer _serializer;
    private readonly Func<Weasel.Storage.ISelector<T>>? _selector;

    public QueryListBatchItem(Statement statement, ISerializer serializer,
        Func<Weasel.Storage.ISelector<T>>? selector = null)
    {
        _statement = statement;
        _serializer = serializer;
        _selector = selector;
    }

    public Task<IReadOnlyList<T>> Result => _tcs.Task;

    public void Fail(Exception failure) => _tcs.FailWith(failure);

    public void WriteSql(ICommandBuilder builder)
    {
        _statement.Apply(builder);
        builder.Append(";\n");
    }

    public async Task ReadResultSetAsync(DbDataReader reader, CancellationToken token)
    {
        var results = new List<T>();
        var selector = _selector?.Invoke();
        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            if (selector != null)
            {
                results.Add(await selector.ResolveAsync(reader, token).ConfigureAwait(false));
                continue;
            }

            var json = reader.GetString(0); // data column
            var doc = _serializer.FromJson<T>(json);
            results.Add(doc);
        }

        _tcs.SetResult(results);
    }
}

internal class QueryCountBatchItem : IBatchQueryItem
{
    private readonly TaskCompletionSource<int> _tcs = new();
    private readonly Statement _statement;

    public QueryCountBatchItem(Statement statement)
    {
        _statement = statement;
        _statement.SelectColumns = "COUNT(*)";
    }

    public Task<int> Result => _tcs.Task;

    public void Fail(Exception failure) => _tcs.FailWith(failure);

    public void WriteSql(ICommandBuilder builder)
    {
        _statement.Apply(builder);
        builder.Append(";\n");
    }

    public async Task ReadResultSetAsync(DbDataReader reader, CancellationToken token)
    {
        if (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            _tcs.SetResult(reader.GetInt32(0));
        }
        else
        {
            _tcs.SetResult(0);
        }
    }
}

internal class QueryAnyBatchItem : IBatchQueryItem
{
    private readonly TaskCompletionSource<bool> _tcs = new();
    private readonly Statement _statement;

    public QueryAnyBatchItem(Statement statement)
    {
        _statement = statement;
        _statement.SelectColumns = "1";
        _statement.Limit = 1;
        _statement.IsExistsWrapper = true;
    }

    public Task<bool> Result => _tcs.Task;

    public void Fail(Exception failure) => _tcs.FailWith(failure);

    public void WriteSql(ICommandBuilder builder)
    {
        _statement.Apply(builder);
        builder.Append(";\n");
    }

    public async Task ReadResultSetAsync(DbDataReader reader, CancellationToken token)
    {
        if (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            _tcs.SetResult(reader.GetInt32(0) == 1);
        }
        else
        {
            _tcs.SetResult(false);
        }
    }
}

[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: deserializes the first matching batch query result via ISerializer.FromJson. T is preserved by IBatch.Query<T>() registration on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.FromJson is annotated RDC. AOT consumers supply a source-generator-backed impl.")]
internal class QueryFirstOrDefaultBatchItem<T> : IBatchQueryItem where T : class
{
    private readonly TaskCompletionSource<T?> _tcs = new();
    private readonly Statement _statement;
    private readonly ISerializer _serializer;
    private readonly Func<Weasel.Storage.ISelector<T>>? _selector;

    public QueryFirstOrDefaultBatchItem(Statement statement, ISerializer serializer,
        Func<Weasel.Storage.ISelector<T>>? selector = null)
    {
        _statement = statement;
        _serializer = serializer;
        _selector = selector;
        _statement.Limit = 1;
    }

    public Task<T?> Result => _tcs.Task;

    public void Fail(Exception failure) => _tcs.FailWith(failure);

    public void WriteSql(ICommandBuilder builder)
    {
        _statement.Apply(builder);
        builder.Append(";\n");
    }

    public async Task ReadResultSetAsync(DbDataReader reader, CancellationToken token)
    {
        if (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            if (_selector != null)
            {
                _tcs.SetResult(await _selector().ResolveAsync(reader, token).ConfigureAwait(false));
                return;
            }

            var json = reader.GetString(0);
            _tcs.SetResult(_serializer.FromJson<T>(json));
        }
        else
        {
            _tcs.SetResult(null);
        }
    }
}
