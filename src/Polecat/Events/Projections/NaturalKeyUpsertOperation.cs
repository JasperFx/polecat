using System.Data.Common;
using JasperFx.Core.Exceptions;
using JasperFx.Events;
using Microsoft.Data.SqlClient;
using Polecat.Internal;
using Weasel.Core;
using Weasel.SqlServer;

namespace Polecat.Events.Projections;

/// <summary>
///     Storage operation that upserts a natural key → stream id mapping
///     using SQL Server MERGE statement. For conjoined tenancy, includes
///     tenant_id in the match condition and insert columns.
/// </summary>
/// <remarks>
///     <para>
///         #549 / jasperfx#764: a key already mapped to a <em>different live</em> stream is REFUSED,
///         not repointed. The <c>WHEN MATCHED</c> arm used to overwrite the stream column
///         unconditionally, which left the original stream in place but unreachable by the identifier
///         it was created with, and reported nothing. Of the two failure modes the silent one is
///         worse, so the matched arm is now conditional and a matched-but-untouched row raises
///         <see cref="DuplicateNaturalKeyException" />.
///     </para>
///     <para>
///         Two neighbouring behaviours are deliberately NOT refusals and both still work. Re-asserting
///         the SAME mapping is idempotent — every key-carrying event on a stream rewrites its own row,
///         so the guard has to let a stream match itself. And a row whose stream was ARCHIVED is
///         claimable: the ruling protects a key mapped to a <em>live</em> stream, and an archived
///         stream has already dropped out of the lookup, so <c>is_archived = 1</c> is an alternative
///         way for the matched arm to fire. Renaming a key on its own stream is handled a step
///         earlier by <see cref="NaturalKeyRetireOperation" />, which is what legitimately frees an
///         identifier for a later stream.
///     </para>
/// </remarks>
internal class NaturalKeyUpsertOperation : Polecat.Internal.IStorageOperation, IExceptionTransform,
    Weasel.Storage.NoDataReturnedCall, Polecat.Internal.Operations.IKeyedWrite
{
    // #935
    string? Polecat.Internal.Operations.IKeyedWrite.TenantId => _tenantId;
    object? Polecat.Internal.Operations.IKeyedWrite.Key => _naturalKeyValue;

    /// <summary>
    ///     User-defined SQL error number the guard raises. Above the 50000 floor <c>THROW</c>
    ///     requires, and carries the issue number so a stray occurrence in a log is traceable.
    /// </summary>
    internal const int DuplicateNaturalKeyErrorNumber = 51549;

    private readonly string _tableName;
    private readonly object _naturalKeyValue;
    private readonly object _streamId;
    private readonly bool _isGuidStream;
    private readonly bool _isConjoined;
    private readonly string? _tenantId;
    private readonly Type _aggregateType;
    private readonly bool _unicode; // #935

    public NaturalKeyUpsertOperation(string tableName, object naturalKeyValue, object streamId, bool isGuidStream,
        Type aggregateType, bool isConjoined = false, string? tenantId = null, bool unicode = false)
    {
        _tableName = tableName;
        _naturalKeyValue = naturalKeyValue;
        _streamId = streamId;
        _isGuidStream = isGuidStream;
        _aggregateType = aggregateType;
        _isConjoined = isConjoined;
        _tenantId = tenantId;
        _unicode = unicode;
    }

    public Type DocumentType => typeof(object);
    public OperationRole Role() => OperationRole.Upsert;

    public void ConfigureCommand(ICommandBuilder builder)
    {
        var streamColumn = _isGuidStream ? "stream_id" : "stream_key";

        // The matched arm fires only for this stream's own row, or for a row whose stream is already
        // archived. Anything else is a second claimant on a live key, and the MERGE leaves it
        // untouched -- so @@ROWCOUNT is zero and the guard below turns that into a refusal.
        var matchedArm =
            $"WHEN MATCHED AND (target.{streamColumn} = source.{streamColumn} OR target.is_archived = 1) "
            + $"THEN UPDATE SET {streamColumn} = source.{streamColumn}, is_archived = 0";

        // Detected in SQL rather than by reading a MERGE OUTPUT row back in PostprocessAsync,
        // deliberately. It was first written that way because the flush loop used to advance the
        // reader once per queued operation, and a reading operation landed on a neighbour's result
        // set and reported a conflict for a key that never had one (#831 is what that same walk went
        // on to do to every versioned document write). Weasel's OperationBatchExecutor walk (#831) has fixed it, but
        // the guard is still the better shape: @@ROWCOUNT needs no result set at all, it is read in
        // the same batch that set it, and it keeps this operation a NoDataReturnedCall.
        //
        // #1262: the refusal names the stream that holds the key. The row is read back under the MERGE's lock, so it
        // is the one the MERGE refused to touch, and its id rides the THROW's message for TryTransform to read.
        void writeGuard(Action<ICommandBuilder> writeKeyMatch)
        {
            builder.Append($"""

                IF @@ROWCOUNT = 0
                BEGIN
                    DECLARE @pc_nk_existing nvarchar(1000) = (SELECT TOP 1 CAST({streamColumn} AS nvarchar(1000)) FROM {_tableName} WHERE 
                """);
            writeKeyMatch(builder);
            builder.Append($"""
                );
                    DECLARE @pc_nk_message nvarchar(2048) = CONCAT(N'{ExistingStreamMessagePrefix}', @pc_nk_existing);
                    THROW {DuplicateNaturalKeyErrorNumber}, @pc_nk_message, 1;
                END;
                """);
        }

        // HOLDLOCK on both branches: two sessions first-writing the same natural key would
        // otherwise both probe, both miss, and both insert against the unique key. See #500.
        // The same lock is what makes the #549 refusal sound -- the matched row cannot change
        // between the MERGE testing it and the guard reading @@ROWCOUNT.
        if (_isConjoined)
        {
            builder.Append($"""
                MERGE {_tableName} WITH (UPDLOCK, HOLDLOCK) AS target
                USING (VALUES (
                """);
            builder.AppendParameter(_naturalKeyValue);
            builder.Append(", ");
            builder.AppendParameter(_tenantId!, Polecat.Storage.KeyColumns.DbType(_unicode));
            builder.Append(", ");
            builder.AppendParameter(_streamId, _streamId is string ? Polecat.Storage.KeyColumns.DbType(_unicode) : null);
            builder.Append($"""
                , 0)) AS source (natural_key_value, tenant_id, {streamColumn}, is_archived)
                ON target.natural_key_value = source.natural_key_value AND target.tenant_id = source.tenant_id
                {matchedArm}
                WHEN NOT MATCHED THEN INSERT (natural_key_value, tenant_id, {streamColumn}, is_archived) VALUES (source.natural_key_value, source.tenant_id, source.{streamColumn}, source.is_archived);
                """);
            writeGuard(b =>
            {
                b.Append("natural_key_value = ");
                b.AppendParameter(_naturalKeyValue);
                b.Append(" AND tenant_id = ");
                b.AppendParameter(_tenantId!, Polecat.Storage.KeyColumns.DbType(_unicode));
            });
        }
        else
        {
            builder.Append($"""
                MERGE {_tableName} WITH (UPDLOCK, HOLDLOCK) AS target
                USING (VALUES (
                """);
            builder.AppendParameter(_naturalKeyValue);
            builder.Append(", ");
            builder.AppendParameter(_streamId, _streamId is string ? Polecat.Storage.KeyColumns.DbType(_unicode) : null);
            builder.Append($"""
                , 0)) AS source (natural_key_value, {streamColumn}, is_archived)
                ON target.natural_key_value = source.natural_key_value
                {matchedArm}
                WHEN NOT MATCHED THEN INSERT (natural_key_value, {streamColumn}, is_archived) VALUES (source.natural_key_value, source.{streamColumn}, source.is_archived);
                """);
            writeGuard(b =>
            {
                b.Append("natural_key_value = ");
                b.AppendParameter(_naturalKeyValue);
            });
        }
    }

    public Task PostprocessAsync(DbDataReader reader, IList<Exception> exceptions, CancellationToken token)
        => Task.CompletedTask;

    /// <summary>
    ///     Turn the guard's SQL error into the shared
    ///     <see cref="DuplicateNaturalKeyException" />, which is what a store-agnostic caller — and
    ///     <c>NaturalKeyCompliance.a_second_stream_cannot_claim_a_live_natural_key</c> — catches.
    /// </summary>
    /// <remarks>
    ///     #1262: <see cref="DuplicateNaturalKeyException.ExistingStreamId" /> is the stream the guard read back after
    ///     the MERGE left the row alone, carried on the THROW's message. It is null only if that message does not
    ///     have it. The key is the UNWRAPPED value, because NaturalKeyDefinition.Unwrap runs before the operation is
    ///     queued.
    /// </remarks>
    public bool TryTransform(Exception original, out Exception? transformed)
    {
        if (original is SqlException { Number: DuplicateNaturalKeyErrorNumber } sql)
        {
            transformed = new DuplicateNaturalKeyException(_aggregateType, _naturalKeyValue,
                existingStreamFrom(sql), _streamId);
            return true;
        }

        transformed = null;
        return false;
    }

    /// <summary>
    ///     #1262: what the guard puts in front of the existing stream's id in its THROW message.
    /// </summary>
    internal const string ExistingStreamMessagePrefix = "Natural key already mapped to a different live stream: ";

    private object? existingStreamFrom(SqlException exception)
    {
        var error = exception.Errors.Cast<SqlError>()
            .FirstOrDefault(e => e.Number == DuplicateNaturalKeyErrorNumber);
        var message = error?.Message ?? exception.Message;

        var at = message.IndexOf(ExistingStreamMessagePrefix, StringComparison.Ordinal);
        if (at < 0) return null;

        var text = message[(at + ExistingStreamMessagePrefix.Length)..];
        if (text.Length == 0) return null;

        if (!_isGuidStream) return text;

        return Guid.TryParse(text, out var id) ? id : null;
    }
}
