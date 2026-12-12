using Microsoft.Data.SqlClient;

namespace Polecat.Internal;

/// <summary>
///     Creates SqlConnection instances from a connection string.
/// </summary>
public class ConnectionFactory
{
    /// <summary>
    ///     Errors that make <c>Open()</c> worth retrying. This list governs the CONNECTION OPEN and
    ///     nothing else: in Microsoft.Data.SqlClient, <see cref="SqlConnection.RetryLogicProvider" />
    ///     is consulted only by <c>Open()</c>/<c>OpenAsync()</c>, while command execution is retried
    ///     only when <c>SqlCommand.RetryLogicProvider</c> is set — which Polecat never does.
    /// </summary>
    /// <remarks>
    ///     #652: 1205 (deadlock victim) used to be listed here explicitly, and it was inert and
    ///     misleading twice over. You cannot be chosen as a deadlock victim while opening a
    ///     connection, and a deadlock raised by an exclusive append is a COMMAND failure, which this
    ///     provider never sees — every <c>SqlCommand</c> carries its own provider, defaulted to one
    ///     try, and assigning <c>Connection</c> does not change that. The code implied five attempts
    ///     where there had only ever been one.
    ///     <para>
    ///         SqlClient's own baseline list also carries 1205 and 1222, for the same non-reason, so
    ///         dropping the local entry alone would have left the claim standing. Both are filtered
    ///         out below. 1204 ("no more lock resources") stays: that is server-wide lock-memory
    ///         exhaustion rather than contention for a row, and retrying an OPEN through it is what
    ///         SqlClient intends.
    ///     </para>
    ///     <para>
    ///         Polecat does not retry a deadlock or a lock timeout internally, and deliberately so: by
    ///         the time 1205 is raised the transaction is already rolled back, so anything worth
    ///         calling a retry is a replay of the whole unit of work, not of one command. The contract
    ///         is that you get <see cref="JasperFx.Events.StreamLockedException" /> and retry the command at
    ///         the application layer — e.g. a Wolverine
    ///         <c>OnException&lt;StreamLockedException&gt;().RetryWithCooldown(...)</c> policy. See
    ///         <c>docs/events/appending.md</c>.
    ///     </para>
    ///     The remaining entries do real work, but only for the open.
    /// </remarks>
    internal static readonly int[] TransientSqlErrors =
    [
        -2,     // timeout
        20,     // transport-level error
        64,     // login failed (transient)
        ..SqlConfigurableRetryFactory.BaselineTransientErrors.Where(x => x is not (1205 or 1222))
    ];

    private readonly string _connectionString;
    private readonly StoreOptions? _options;

    public ConnectionFactory(string connectionString) : this(connectionString, null)
    {
    }

    /// <summary>
    ///     #1206: a factory whose connections get <paramref name="options" />' connection callback
    ///     (<see cref="StoreOptions.ConfigureConnections" />), read when each connection is made.
    /// </summary>
    internal ConnectionFactory(string connectionString, StoreOptions? options)
    {
        _connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
        _options = options;
    }

    public string ConnectionString => _connectionString;

    /// <summary>
    ///     The database this factory connects to.
    /// </summary>
    internal string DatabaseName => new SqlConnectionStringBuilder(_connectionString).InitialCatalog;

    /// <summary>
    ///     Do these two connect to one database? Going by the server and the catalog, because two
    ///     connection strings can differ in everything else. Answering no when the answer was yes costs a
    ///     clear refusal and the opposite costs a silent write to the wrong place, so the catalog has to
    ///     match exactly: on a case-sensitive server, names that differ in case are two databases.
    /// </summary>
    internal bool ConnectsToSameDatabaseAs(ConnectionFactory other)
    {
        var mine = new SqlConnectionStringBuilder(_connectionString);
        var theirs = new SqlConnectionStringBuilder(other._connectionString);

        return string.Equals(mine.DataSource, theirs.DataSource, StringComparison.OrdinalIgnoreCase)
               && string.Equals(mine.InitialCatalog, theirs.InitialCatalog, StringComparison.Ordinal);
    }

    private string? _withoutMars;

    /// <summary>
    ///     Create a new SqlConnection. Caller is responsible for opening and disposing it.
    /// </summary>
    public SqlConnection Create() => create(_connectionString);

    /// <summary>
    ///     #1090: a connection for Polecat's own synchronous work, such as reserving a block of Hi-Lo ids from a
    ///     synchronous <c>Store()</c>, opened without MARS. See <see cref="WithoutMars" />.
    /// </summary>
    internal SqlConnection CreateForSynchronousWork() => create(_withoutMars ??= WithoutMars(_connectionString));

    /// <summary>
    ///     #1090: <paramref name="connectionString" /> with <c>MultipleActiveResultSets</c> turned off.
    /// </summary>
    /// <remarks>
    ///     SqlClient's managed network layer (Linux and macOS) completes a synchronous read on a MARS connection
    ///     through the thread pool, so a thread blocked on one waits for the pool to hand it a second thread. When a
    ///     burst of synchronous callers holds the pool's threads, that wait lasts until the pool injects more. A
    ///     connection string that already has MARS off comes back as it is, so it keeps using the same pool;
    ///     otherwise these connections have a pool of their own.
    /// </remarks>
    internal static string WithoutMars(string connectionString)
    {
        var builder = new SqlConnectionStringBuilder(connectionString);
        if (!builder.MultipleActiveResultSets) return connectionString;

        builder.MultipleActiveResultSets = false;
        return builder.ConnectionString;
    }

    private SqlConnection create(string connectionString)
    {
        var connection = SqlConnectionSource.Create(connectionString, _options?.ConnectionConfiguration);

        var options = new SqlRetryLogicOption()
        {
            // Tries 5 times before throwing an exception
            NumberOfTries = 5,
            // Preferred gap time to delay before retry
            DeltaTime = TimeSpan.FromSeconds(1),
            // Maximum gap time for each delay time before retry
            MaxTimeInterval = TimeSpan.FromSeconds(20),
            TransientErrors = TransientSqlErrors
        };

        connection.RetryLogicProvider = SqlConfigurableRetryFactory.CreateExponentialRetryProvider(options);

        return connection;
    }
}
