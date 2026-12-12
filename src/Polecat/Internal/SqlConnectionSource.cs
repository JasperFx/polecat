using Microsoft.Data.SqlClient;

namespace Polecat.Internal;

/// <summary>
///     #1206: a connection string and the store's connection callback
///     (<see cref="StoreOptions.ConfigureConnections" />), so that code making its own connections, often inside a
///     static callback given its state as a tuple, applies the callback without reaching for the options.
/// </summary>
/// <remarks>
///     Deliberately not a record: a record's <c>ToString()</c> would print the connection string, password and all.
/// </remarks>
internal readonly struct SqlConnectionSource
{
    public SqlConnectionSource(string connectionString, Action<SqlConnection>? configure)
    {
        ConnectionString = connectionString;
        Configure = configure;
    }

    public string ConnectionString { get; }

    public Action<SqlConnection>? Configure { get; }

    /// <summary>A new, unopened connection with the callback applied.</summary>
    public SqlConnection Create() => Create(ConnectionString, Configure);

    /// <summary>The same connection string with another callback, or another string with the same callback.</summary>
    public SqlConnectionSource WithConnectionString(string connectionString) => new(connectionString, Configure);

    public static SqlConnection Create(string connectionString, Action<SqlConnection>? configure)
    {
        var connection = new SqlConnection(connectionString);
        configure?.Invoke(connection);
        return connection;
    }

    public override string ToString() => nameof(SqlConnectionSource);
}
