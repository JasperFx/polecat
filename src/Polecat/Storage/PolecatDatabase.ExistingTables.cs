using Weasel.Core;
using Weasel.SqlServer;

namespace Polecat.Storage;

// #1204: whether a document type's table exists in this database, without applying any schema
public partial class PolecatDatabase
{
    /// <summary>
    ///     #1204: the qualified name of <paramref name="documentType" />'s table as it exists in this database, or
    ///     null when the table is not there. Never creates or changes anything, whatever
    ///     <see cref="StoreOptions.AutoCreateSchemaObjects" /> says. Mirrors Marten's
    ///     <c>IMartenDatabase.ExistingTableFor(Type)</c>.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The name is the one Polecat maps the type to, read back from the catalog: the store's schema and
    ///         <c>pc_doc_{type name}</c>, with the <c>_{version}</c> suffix of an aggregate whose projection is above
    ///         version 1. A subclass in a document hierarchy answers with its parent's table.
    ///     </para>
    ///     <para>
    ///         It answers for this database only. On a store with a database per tenant, ask the tenant's database,
    ///         e.g. <c>await store.Options.Tenancy!.FindDatabaseAsync(tenantId)</c>, which never provisions a tenant.
    ///         <see cref="DocumentStore.Database" /> is the default tenant's.
    ///     </para>
    /// </remarks>
    /// <param name="documentType">The document type, as passed to <c>session.Store()</c> or <c>Query&lt;T&gt;()</c>.</param>
    /// <param name="token">Cancels the catalog read.</param>
    public async Task<DbObjectName?> ExistingTableForAsync(Type documentType, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(documentType);

        var mapping = _options.Providers.GetProvider(documentType).Mapping;

        return await executeAsync(static async (state, ct) =>
        {
            var (database, schemaName, tableName) = state;

            await using var conn = database.Connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();

            // sys.tables, not OBJECT_ID: the name comes back as the catalog spells it, and a view or synonym of
            // the same name is not a document table
            cmd.CommandText = """
                SELECT s.name, t.name
                FROM sys.tables t
                JOIN sys.schemas s ON s.schema_id = t.schema_id
                WHERE s.name = @schema AND t.name = @table;
                """;
            cmd.Parameters.AddWithValue("@schema", schemaName);
            cmd.Parameters.AddWithValue("@table", tableName);

            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false)) return null;

            return (DbObjectName?)new SqlServerObjectName(reader.GetString(0), reader.GetString(1));
        }, (this, mapping.DatabaseSchemaName, mapping.TableName), token).ConfigureAwait(false);
    }
}
