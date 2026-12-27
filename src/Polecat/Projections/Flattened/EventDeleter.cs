using System.Reflection;
using JasperFx.Events;
using Polecat.Internal;
using Weasel.Core;
using Weasel.Storage.Flattened;

namespace Polecat.Projections.Flattened;

/// <summary>
///     Handles DELETE operations for a flat table when a specific event type is received.
/// </summary>
internal class EventDeleter<TEvent> : IFlatTableEventHandler
{
    private readonly FlatTableProjection _parent;
    private readonly MemberInfo[]? _pkMembers;
    private string? _compiledSql;
    private IFlatTableParameterSetter? _primaryKeySetter;

    public EventDeleter(FlatTableProjection parent, MemberInfo[]? pkMembers)
    {
        _parent = parent;
        _pkMembers = pkMembers;
    }

    public void Compile(Events.EventGraph events)
    {
        _primaryKeySetter = _pkMembers != null
            ? SqlServerFlatTableValues.Setter<TEvent>(_pkMembers)
            : FlatTableParameterSetters.ForStream(events.StreamIdentity);

        _compiledSql = FlatTableStatementBuilder.Delete(SqlServerFlatTableDialect.Instance, _parent.Table);
    }

    public FlatTableSqlOperation CreateOperation(IEvent e)
    {
        if (_compiledSql == null || _primaryKeySetter == null)
            throw new InvalidOperationException("EventDeleter has not been compiled.");

        return new FlatTableSqlOperation(_compiledSql, e, [_primaryKeySetter], OperationRole.Deletion);
    }
}
