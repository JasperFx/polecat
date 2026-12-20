using System.Data.Common;
using JasperFx;
using Weasel.Storage;

namespace Polecat.Storage;

/// <summary>
///     Port of marten#6351: the <see cref="IDocumentMetadataBinder{TDoc}" /> for the <c>binary_data</c> column of a
///     document that implements <see cref="IBinaryDocument" />. Writes <see cref="IBinaryDocument.BinaryData" /> to the
///     column on every insert, update, upsert, overwrite and bulk load, and puts the column's bytes back on the
///     document after the selector has deserialized the JSON.
/// </summary>
/// <remarks>
///     A copy of Marten's <c>DocumentBinaryDataBinder&lt;TDoc&gt;</c>. It uses nothing but Weasel.Storage abstractions:
///     the parameter type goes through <see cref="IStorageDialect.SetParameterType" />, whose
///     <see cref="StorageColumnType.Binary" /> arm is <c>varbinary</c> here, so it could move to Weasel.Storage as it is.
/// </remarks>
internal sealed class DocumentBinaryDataBinder<TDoc>: IDocumentMetadataBinder<TDoc>
    where TDoc : notnull
{
    private readonly IStorageDialect _dialect;

    public DocumentBinaryDataBinder(string columnName, IStorageDialect dialect)
    {
        ColumnName = columnName;
        _dialect = dialect;
    }

    public string ColumnName { get; }

    public string ValueSql => "?";

    public void BindParameter(DbParameter parameter, TDoc document, IStorageSession session)
    {
        // SqlClient sizes an unsized varbinary parameter from the value and sends anything over 8000 bytes as
        // varbinary(max), so the column's full 2 GB range binds without a declared size.
        _dialect.SetParameterType(parameter, StorageColumnType.Binary);
        parameter.Value = (object?)((IBinaryDocument)document).BinaryData ?? DBNull.Value;
    }

    public void Apply(DbDataReader reader, int columnOrdinal, TDoc document, IStorageSession session)
    {
        // Assigned either way, so a document whose stored payload is NULL reads back with null rather than with
        // whatever a constructor or initializer put there.
        ((IBinaryDocument)document).BinaryData = reader.IsDBNull(columnOrdinal)
            ? null
            : reader.GetFieldValue<byte[]>(columnOrdinal);
    }

    public BulkColumnValue GetBulkValue(TDoc document)
    {
        var bytes = ((IBinaryDocument)document).BinaryData;
        return bytes is null
            ? BulkColumnValue.TypedNull(StorageColumnType.Binary)
            : new BulkColumnValue(bytes, StorageColumnType.Binary);
    }
}
