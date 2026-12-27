using System.Data.Common;
using JasperFx.Events;
using Polecat.Internal;
using Weasel.Core;
using Weasel.SqlServer;
using Weasel.Storage.Flattened;

namespace Polecat.Projections.Flattened;

/// <summary>
///     A storage operation that executes a flat table MERGE or DELETE statement.
/// </summary>
internal class FlatTableSqlOperation : Polecat.Internal.IStorageOperation, Weasel.Storage.NoDataReturnedCall
{
    private readonly string _sql;
    private readonly IEvent _source;
    private readonly IFlatTableParameterSetter[] _parameterSetters;

    public FlatTableSqlOperation(string sql, IEvent source, IFlatTableParameterSetter[] parameterSetters,
        OperationRole role)
    {
        _sql = sql;
        _source = source;
        _parameterSetters = parameterSetters;
        _role = role;
    }

    private readonly OperationRole _role;

    public Type DocumentType => typeof(object);
    public OperationRole Role() => _role;

    public void ConfigureCommand(ICommandBuilder builder)
    {
        builder.Append(_sql);

        // @p0 is the key and @p1..@pN follow the column maps that read the event, in the order
        // the shared builder numbered them. A null value binds as DBNull.
        var parameters = new Dictionary<string, object?>(_parameterSetters.Length);
        for (var i = 0; i < _parameterSetters.Length; i++)
        {
            parameters[$"p{i}"] = _parameterSetters[i].ValueFor(_source) ?? DBNull.Value;
        }

        builder.AddParameters(parameters);
    }

    public Task PostprocessAsync(DbDataReader reader, IList<Exception> exceptions, CancellationToken token) => Task.CompletedTask;
}
