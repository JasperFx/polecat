using System.Data;
using System.Data.Common;
using JasperFx;
using Polecat.Storage;
using Weasel.Core;
using Weasel.SqlServer;

namespace Polecat.Internal.Operations;

/// <summary>
///     #1252 (port of marten#6379): a commit-time check that a document is still at the expected Guid version or
///     numeric revision. The statement is a SELECT, so the row's version and last-modified timestamp stay unchanged,
///     and it returns a row, so this is not a <see cref="Weasel.Storage.NoDataReturnedCall" />.
/// </summary>
internal sealed class ExpectedVersionAssertion : IStorageOperation
{
    private readonly object _id;
    private readonly object _rawId;
    private readonly string _tableName;
    private readonly bool _softDelete;
    private readonly bool _conjoined;
    private readonly bool _unicodeKeys;
    private readonly string _tenantId;
    private readonly Guid? _expectedVersion;
    private readonly long? _expectedRevision;

    public ExpectedVersionAssertion(Type documentType, DocumentMapping mapping, object id, object rawId,
        string tenantId, Guid? expectedVersion, long? expectedRevision)
    {
        DocumentType = documentType;
        _id = id;
        _rawId = rawId;
        _tableName = mapping.QualifiedTableName;
        _softDelete = mapping.DeleteStyle == DeleteStyle.SoftDelete;
        _conjoined = mapping.TenancyStyle == TenancyStyle.Conjoined;
        _unicodeKeys = mapping.UnicodeKeys;
        _tenantId = tenantId;
        _expectedVersion = expectedVersion;
        _expectedRevision = expectedRevision;
    }

    public Type DocumentType { get; }

    public object? DocumentId => _id;

    public OperationRole Role() => OperationRole.Other;

    public void ConfigureCommand(ICommandBuilder builder)
    {
        builder.Append($"SELECT d.id FROM {_tableName} AS d WHERE d.id = ");
        builder.AppendParameter(_rawId, SqlParameterCollectionExtensions.BindingForKey(_rawId, _unicodeKeys));

        if (_expectedVersion.HasValue)
        {
            builder.Append(" AND d.guid_version = ");
            builder.AppendParameter(_expectedVersion.Value, SqlDbType.UniqueIdentifier);
        }
        else
        {
            builder.Append(" AND d.version = ");
            builder.AppendParameter(_expectedRevision!.Value, SqlDbType.BigInt);
        }

        if (_softDelete)
        {
            builder.Append(" AND d.is_deleted = 0");
        }

        if (_conjoined)
        {
            // varchar, or nvarchar under UseUnicodeKeys, of the fixed key size (#363 / #935), as every tenant filter
            builder.Append(" AND ");
            new Polecat.Linq.SqlGeneration.TenantFilter(_tenantId, _unicodeKeys).Apply(builder);
        }
    }

    public async Task PostprocessAsync(DbDataReader reader, IList<Exception> exceptions, CancellationToken token)
    {
        if (!await reader.ReadAsync(token).ConfigureAwait(false))
        {
            exceptions.Add(new ConcurrencyException(DocumentType, _id));
        }
    }
}
