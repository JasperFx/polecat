using Microsoft.Data.SqlClient;

namespace Polecat.TestUtils;

/// <summary>
///     Centralizes the SQL Server connection string for integration tests.
///     Uses the POLECAT_TESTING_DATABASE environment variable if set,
///     otherwise falls back to the local Docker Compose instance.
/// </summary>
public static class ConnectionSource
{
    /// <summary>
    ///     #1184: <c>POLECAT_TESTING_INTROSPECTION_BUDGET</c>, when set, caps how many parameters one of a
    ///     store migration's batched catalog reads carries, so fewer statements go in one request. The
    ///     supervised runner sets it on the edge leg (<c>--edge-introspection-budget</c> in build/SupervisedTests.cs).
    ///     Read here because every test reaches this class before it builds a store.
    /// </summary>
    static ConnectionSource()
    {
        if (Environment.GetEnvironmentVariable("POLECAT_TESTING_INTROSPECTION_BUDGET") is not { Length: > 0 } raw) return;

        Polecat.Storage.SchemaIntrospectionBudget.ParameterBudget = int.TryParse(raw, out var budget) && budget > 0
            ? budget
            : throw new InvalidOperationException(
                $"POLECAT_TESTING_INTROSPECTION_BUDGET is '{raw}', which is not a positive number of parameters.");
    }

    public static readonly string ConnectionString =
        Environment.GetEnvironmentVariable("POLECAT_TESTING_DATABASE")
        ?? "Server=localhost,11433;User Id=sa;Password=P@55w0rd;Timeout=5;MultipleActiveResultSets=True;Initial Catalog=master;Encrypt=False";

    /// <summary>
    ///     The catalog this test process is pointed at — "master" by default, or whatever
    ///     POLECAT_TESTING_DATABASE names.
    /// </summary>
    public static string DatabaseName { get; } =
        new SqlConnectionStringBuilder(ConnectionString).InitialCatalog;

    /// <summary>
    ///     A connection string for a different database on the same server.
    /// </summary>
    /// <remarks>
    ///     Use this rather than <c>ConnectionString.Replace("Initial Catalog=master", ...)</c>.
    ///     String replacement only works while the catalog happens to be "master": point
    ///     POLECAT_TESTING_DATABASE at anything else and the replace silently matches nothing,
    ///     so the "other" database quietly resolves to the current one and the test asserts
    ///     against itself.
    /// </remarks>
    public static string ConnectionStringFor(string databaseName) =>
        new SqlConnectionStringBuilder(ConnectionString) { InitialCatalog = databaseName }.ConnectionString;

    /// <summary>Connection string for the server's own <c>master</c> catalog, for DDL.</summary>
    public static string MasterConnectionString { get; } = ConnectionStringFor("master");

    /// <summary>
    ///     A database name unique to this test process, so several processes can run the same
    ///     test class at once without fighting over one database.
    /// </summary>
    /// <remarks>
    ///     Databases created by a test are siblings of the process's own database, not children
    ///     of it — so pointing each process at its own catalog does NOT isolate them. Anything a
    ///     test creates on the server has to carry the process's scope in its name, which is what
    ///     this does: <c>Scoped("tenant_a")</c> gives "master_tenant_a" locally and
    ///     "polecat_core_w3_tenant_a" under the supervised runner (build/SupervisedTests.cs).
    /// </remarks>
    public static string Scoped(string name) => $"{DatabaseName}_{name}";

    private static bool? _supportsNativeJson;
    private static bool? _supportsVector;

    /// <summary>
    ///     Detects whether the connected SQL Server instance supports the native json data type
    ///     (SQL Server 2025+). Returns false for Azure SQL Edge and older versions.
    /// </summary>
    public static bool SupportsNativeJson
    {
        get
        {
            if (_supportsNativeJson.HasValue) return _supportsNativeJson.Value;
            _supportsNativeJson = DetectNativeJsonSupport();
            return _supportsNativeJson.Value;
        }
    }

    private static bool DetectNativeJsonSupport()
    {
        using var conn = new SqlConnection(ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM sys.types WHERE name = 'json'";
        var result = cmd.ExecuteScalar();
        return result != null && (int)result > 0;
    }

    /// <summary>
    ///     Detects whether the connected instance has the <c>VECTOR</c> type (SQL Server 2025+).
    ///     Returns false for Azure SQL Edge and older versions, exactly as
    ///     <see cref="SupportsNativeJson" /> does — the CI matrix runs an `edge` lane that has
    ///     neither.
    /// </summary>
    public static bool SupportsVector
    {
        get
        {
            if (_supportsVector.HasValue) return _supportsVector.Value;
            _supportsVector = DetectVectorSupport();
            return _supportsVector.Value;
        }
    }

    private static bool DetectVectorSupport()
    {
        using var conn = new SqlConnection(ConnectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM sys.types WHERE name = 'vector'";
        var result = cmd.ExecuteScalar();
        return result != null && (int)result > 0;
    }
}
