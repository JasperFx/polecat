using System.Linq.Expressions;
using System.Reflection;
using JasperFx.Events;
using Polecat.Internal;
using Weasel.Core;
using Weasel.SqlServer.Tables;
using Weasel.Storage.Flattened;

namespace Polecat.Projections.Flattened;

/// <summary>
///     Configures column mappings for a single event type in a FlatTableProjection.
///     At compile time, generates a MERGE SQL statement and parameter setter array.
/// </summary>
/// <remarks>
///     #1279: the column maps, the parameter setters and the statement composition are Weasel.Storage's
///     shared flat-table code (weasel#568). What stays here is what only Polecat can supply: the
///     <see cref="Table.ColumnExpression" /> the mapping methods return, SQL Server's column types and
///     strong-typed-id binding (<see cref="SqlServerFlatTableValues" />), the <c>MERGE</c>
///     (<see cref="SqlServerFlatTableDialect" />) and the storage operation it runs in.
/// </remarks>
public class StatementMap<TEvent> : IFlatTableEventHandler
{
    private readonly FlatTableProjection _parent;
    private readonly List<IColumnMap> _columnMaps = new();

    // One per map whose RequiresInput is true, in declaration order, which is the order the shared
    // builder numbers their parameters in (@p1..@pN; @p0 is the key).
    private readonly List<IFlatTableParameterSetter> _parameterSetters = new();
    private readonly IFlatTableParameterSetter? _explicitKeySetter;
    private string? _compiledSql;
    private IFlatTableParameterSetter[]? _compiledSetters;

    public StatementMap(FlatTableProjection parent, MemberInfo[]? pkMembers)
    {
        _parent = parent;

        if (pkMembers != null)
        {
            _explicitKeySetter = SqlServerFlatTableValues.Setter<TEvent>(pkMembers);
        }
    }

    /// <summary>
    ///     Map an event property to a table column (direct value assignment).
    /// </summary>
    public Table.ColumnExpression Map<TValue>(Expression<Func<TEvent, TValue>> members,
        string? columnName = null)
    {
        return add(new MemberMap(columnName ?? defaultColumnName(members), typeof(TValue)),
            SqlServerFlatTableValues.Setter(members));
    }

    /// <summary>
    ///     Increment a column by the event property value.
    /// </summary>
    public Table.ColumnExpression Increment<TValue>(Expression<Func<TEvent, TValue>> members,
        string? columnName = null)
    {
        return add(new IncrementMemberMap(columnName ?? defaultColumnName(members), typeof(TValue)),
            SqlServerFlatTableValues.Setter(members));
    }

    /// <summary>
    ///     Increment a column by 1 (no event parameter needed).
    /// </summary>
    public Table.ColumnExpression Increment(string columnName)
    {
        return add(new IncrementMap(columnName));
    }

    /// <summary>
    ///     Decrement a column by the event property value.
    /// </summary>
    public Table.ColumnExpression Decrement<TValue>(Expression<Func<TEvent, TValue>> members,
        string? columnName = null)
    {
        return add(new DecrementMemberMap(columnName ?? defaultColumnName(members), typeof(TValue)),
            SqlServerFlatTableValues.Setter(members));
    }

    /// <summary>
    ///     Decrement a column by 1 (no event parameter needed).
    /// </summary>
    public Table.ColumnExpression Decrement(string columnName)
    {
        return add(new DecrementMap(columnName));
    }

    /// <summary>
    ///     Set a column to a literal string value.
    /// </summary>
    public Table.ColumnExpression SetValue(string columnName, string value)
    {
        return add(new SetStringValueMap(columnName, value));
    }

    /// <summary>
    ///     Set a column to a literal integer value.
    /// </summary>
    public Table.ColumnExpression SetValue(string columnName, int value)
    {
        return add(new SetIntValueMap(columnName, value));
    }

    void IFlatTableEventHandler.Compile(Events.EventGraph events)
    {
        Compile(events);
    }

    FlatTableSqlOperation IFlatTableEventHandler.CreateOperation(IEvent e)
    {
        return CreateOperation(e);
    }

    internal void Compile(Events.EventGraph events)
    {
        // If no explicit PK setter, default to stream ID
        var keySetter = _explicitKeySetter ?? FlatTableParameterSetters.ForStream(events.StreamIdentity);

        var upsert = FlatTableStatementBuilder.Upsert(SqlServerFlatTableDialect.Instance, _parent.Table,
            typeof(TEvent), _columnMaps);

        _compiledSql = upsert.Sql;
        _compiledSetters = [keySetter, .._parameterSetters];
    }

    internal FlatTableSqlOperation CreateOperation(IEvent e)
    {
        if (_compiledSql == null || _compiledSetters == null)
            throw new InvalidOperationException("StatementMap has not been compiled.");

        return new FlatTableSqlOperation(_compiledSql, e, _compiledSetters, OperationRole.Upsert);
    }

    private Table.ColumnExpression add(IColumnMap map, IFlatTableParameterSetter? setter = null)
    {
        _columnMaps.Add(map);
        if (setter != null) _parameterSetters.Add(setter);

        // Matched case-insensitively, so "Amount" and "amount" are one column rather than duplicate DDL
        // (#45), and declared with Polecat's type map rather than Weasel.SqlServer's.
        var table = _parent.Table;
        var column = FlatTableStatementBuilder.ResolveColumn(table, map, SqlServerFlatTableValues.ColumnType);
        return new Table.ColumnExpression(table, (TableColumn)column);
    }

    // The innermost member's name alone, snake-cased: x => x.Shipping.City maps to "city". Weasel's
    // FlatTableMembers.DefaultColumnName would join the whole path ("shipping_city"), which would move
    // an existing projection's data to a new column, so it is deliberately not used here.
    private static string defaultColumnName<TValue>(Expression<Func<TEvent, TValue>> members)
    {
        return FlatTableMembers.SnakeCase(FlatTableMembers.MemberOf(members).Name);
    }
}
