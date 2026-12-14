using System.Data.Common;
using System.Runtime.ExceptionServices;
using Weasel.Core.Migrations;

namespace Polecat.Internal;

/// <summary>
///     The logger a first-use schema apply hands Weasel: the owning database's <c>MigrationLogger</c>, made to
///     fail loudly whatever that logger does with a failure (#1214).
/// </summary>
/// <remarks>
///     <para>
///         The first-use paths (a document table, the event store, <c>pc_hilo</c>, the master tenant table) used
///         to pass Weasel no logger, and Weasel replaces a missing one with a new
///         <see cref="DefaultMigrationLogger" /> over <see cref="Console.Out" />. So their DDL went to stdout
///         whatever the application had set. They now pass the database's logger, read at apply time so a
///         logger set after the store is built still applies.
///     </para>
///     <para>
///         That alone would open a hole. Weasel's <c>SqlServerMigrator</c> rethrows a failed statement only
///         when the logger is a <see cref="DefaultMigrationLogger" />. For any other logger it calls
///         <see cref="IMigrationLogger.OnFailure" /> and carries on, so a custom logger that records the
///         failure and returns would let the ensure finish and remember the table as created. The next
///         command would then fail on a missing table rather than with the DDL's own error, and nothing
///         would try the DDL again. A first-use apply has nobody to hand a partial result to, so a failure
///         there is fatal: the application's logger is told, then the failure is thrown.
///     </para>
///     <para>
///         A <see cref="DefaultMigrationLogger" /> is passed through as it is, so its failure handling and
///         the exceptions it surfaces stay exactly what Weasel gives it.
///     </para>
/// </remarks>
internal sealed class FirstUseMigrationLogger : IMigrationLogger
{
    private readonly IMigrationLogger _inner;

    private FirstUseMigrationLogger(IMigrationLogger inner)
    {
        _inner = inner;
    }

    /// <summary>
    ///     The logger to apply first-use DDL with, for a database whose logger is <paramref name="logger" />.
    ///     Null means Weasel's own default, as before.
    /// </summary>
    internal static IMigrationLogger? For(IMigrationLogger? logger) => logger switch
    {
        null => null,
        DefaultMigrationLogger => logger,
        FirstUseMigrationLogger => logger,
        _ => new FirstUseMigrationLogger(logger)
    };

    /// <inheritdoc cref="For(IMigrationLogger?)" />
    internal static IMigrationLogger? For(IDatabaseWithMigrationLogger? database) => For(database?.MigrationLogger);

    public void SchemaChange(string sql) => _inner.SchemaChange(sql);

    public void OnFailure(DbCommand command, Exception ex)
    {
        _inner.OnFailure(command, ex);
        ExceptionDispatchInfo.Capture(ex).Throw();
    }

    public void DestructiveChange(string description) => _inner.DestructiveChange(description);

    public void WithheldDrop(string description) => _inner.WithheldDrop(description);
}
