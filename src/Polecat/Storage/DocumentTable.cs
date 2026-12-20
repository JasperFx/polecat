using Polecat.Metadata;
using Weasel.SqlServer;
using Weasel.SqlServer.Tables;
using Weasel.SqlServer.Tables.Partitioning;

namespace Polecat.Storage;

/// <summary>
///     Weasel table definition for a document type.
///     Table name follows the pattern: pc_doc_{lowercase_type_name}, with _{version} for the document of a
///     projection above version 1 (see DocumentMapping.TableNameFor)
/// </summary>
internal partial class DocumentTable : AdditiveTable
{
    /// <param name="mapping">The document type's mapping.</param>
    /// <param name="includeForeignKeys">
    ///     False to declare everything except the foreign-key CONSTRAINTS — the computed columns they
    ///     sit on are still declared. #684: <see cref="Internal.DocumentTableEnsurer" /> builds the table
    ///     this way for its first pass, because a constraint cannot be created before the table it
    ///     references exists and that pass migrates one table at a time. See the remarks there.
    /// </param>
    public DocumentTable(DocumentMapping mapping, bool includeForeignKeys = true)
        : base(new SqlServerObjectName(mapping.DatabaseSchemaName, mapping.TableName))
    {
        if (mapping.TenancyStyle == TenancyStyle.Conjoined)
        {
            AddColumn(JasperFx.StorageConstants.TenantIdColumn, mapping.StoreOptions.KeyText()).AsPrimaryKey().NotNull();
        }

        // #296: strongly-typed ids persist their INNER primitive value (ValueTypeIdentification
        // unwraps to TInner on write and reads GetFieldValue<TInner> on read), so the id column
        // must be the inner type — uniqueidentifier/int/bigint — NOT varchar(250) derived from the
        // wrapper type. A varchar id column trips InvalidCastException in the shared writeable
        // selectors on any Lightweight/IdentityMap database read of a wrapper-id document.
        // #935: nvarchar(250) for a string id under UseUnicodeKeys.
        AddColumn("id", mapping.IdSqlType).AsPrimaryKey().NotNull();

        AddColumn("data", mapping.JsonColumnType).NotNull();

        // Always bigint (Decision D2): natively carries ILongVersioned (long) revisions, with
        // IRevisioned (int) values fitting and downcast on read. No default constraint — every
        // write sets version explicitly (INSERT => 1, UPDATE => version + 1), and a default would
        // both be dead weight and block the in-place int->bigint widening of pre-D2 tables
        // (handled in DocumentTableEnsurer.WidenVersionColumnIfNeededAsync).
        AddColumn("version", "bigint").NotNull();

        AddColumn("last_modified", "datetimeoffset")
            .NotNull()
            .DefaultValueByExpression("SYSDATETIMEOFFSET()");

        AddColumn("created_at", "datetimeoffset")
            .NotNull()
            .DefaultValueByExpression("SYSDATETIMEOFFSET()");

        AddColumn("dotnet_type", mapping.StoreOptions.KeyText(500)).AllowNulls();

        // #241: opt-in document metadata columns (correlation_id / causation_id / last_modified_by /
        // headers), enabled via the .Metadata(...) DSL or metadata attributes (#243).
        foreach (var column in mapping.EnabledMetadataColumns)
        {
            var columnType = column.Name == "headers" ? mapping.JsonColumnType : mapping.StoreOptions.KeyText();
            AddColumn(column.Name, columnType).AllowNulls();
        }

        // Sub-class hierarchy discriminator
        if (mapping.IsHierarchy())
        {
            AddColumn("doc_type", mapping.StoreOptions.KeyText()).NotNull().DefaultValueByString("base");
        }

        // Soft delete columns
        if (mapping.DeleteStyle == DeleteStyle.SoftDelete)
        {
            AddColumn("is_deleted", "bit").NotNull().DefaultValue(0);
            AddColumn("deleted_at", "datetimeoffset").AllowNulls();
        }

        // Guid-based optimistic concurrency
        if (mapping.UseOptimisticConcurrency)
        {
            AddColumn("guid_version", "uniqueidentifier").NotNull().DefaultValueByExpression("NEWID()");
        }

        // marten#6351: the payload of an IBinaryDocument, kept out of the JSON. Nullable, so an existing table
        // gets it through the ordinary additive migration and its rows load with null bytes. The SELECTs name
        // their columns from the binder plan, where SqlServerDocumentStorageDescriptorBuilder adds this one last.
        if (mapping.StoresBinaryData)
        {
            AddColumn(DocumentMapping.BinaryDataColumn, "varbinary(max)").AllowNulls();
        }

        // #234: single-tenant (non-conjoined) tables do NOT carry a tenant_id column, matching
        // Marten — every document lives under the default tenant implicitly, so the whole runtime
        // tenant_id if/then (schema column, write binder, load filter, LINQ filter, metadata query)
        // stays off for single-tenant stores. Conjoined tenancy adds tenant_id to the primary key
        // above. Existing single-tenant tables keep their (now-unmodeled) tenant_id column via the
        // additive CreateDeltaAsync override (#267) — it is defaulted, so INSERTs that omit it still
        // succeed — so this is purely additive with no destructive migration.

        // Managed per-tenant partitioning (#335): the conjoined table is physically partitioned by
        // the store's shared tenant-ordinal strategy (one pc_tenant_partitions registry per
        // database). SQL Server requires the partition column in the clustered index, so
        // tenant_ordinal joins the primary key after (tenant_id, id) — reads still prefix-seek on
        // (tenant_id, id); every write resolves the ordinal server-side from the registry.
        if (mapping.TenantPartitioned)
        {
            if (mapping.Partitioning is not null)
            {
                throw new NotSupportedException(
                    $"Document '{mapping.DocumentType.Name}' cannot combine PartitionByRange with the " +
                    "store's managed tenant partitioning — a SQL Server table supports only one " +
                    "partition scheme. Opt the type out via " +
                    "Policies.ForDocument<T>(p => p.DisableTenantPartitioning = true) to keep the " +
                    "custom RANGE partitioning.");
            }

            AddColumn(DocumentMapping.TenantOrdinalColumn, "int").NotNull().AsPrimaryKey();
            this.PartitionByManagedTenants(mapping.StoreOptions.EventGraph.TenantPartitionManager);
        }
        // Declarative SQL Server RANGE partitioning (#211). The partition column must be part of the
        // table's unique (clustered) index, so a promoted member joins the primary key.
        else if (mapping.Partitioning is { } partitioning)
        {
            if (mapping.TenancyStyle == TenancyStyle.Conjoined)
            {
                throw new NotSupportedException(
                    "RANGE partitioning of document tables on a caller-chosen member is supported for " +
                    $"single-tenant tables only, but '{mapping.DocumentType.Name}' uses conjoined " +
                    "tenancy. Conjoined tables can instead be partitioned per tenant via " +
                    "StoreOptions.Policies.PartitionMultiTenantedDocumentsUsingPolecatManagement() (#335).");
            }

            if (partitioning.RequiresDuplicatedColumn)
            {
                AddColumn(partitioning.ColumnName, partitioning.SqlDataType).AsPrimaryKey().NotNull();
            }

            // #386: a rolling time window derives its boundaries from the policy and the clock, so the
            // manager IS the partitioning strategy — the same instance every DocumentTable rebuild hands
            // to Weasel, which is how ManagedRangePartitions.ResolveManagedTables (reference identity)
            // finds the tables it owns during the roll-forward/retention pass.
            if (partitioning.RollingWindow is { } rollingWindow)
            {
                this.PartitionByRollingWindow(rollingWindow);
            }
            else
            {
                var range = PartitionByRange(partitioning.ColumnName, partitioning.SqlDataType);
                foreach (var boundary in partitioning.Boundaries)
                {
                    range.AddBoundary(boundary);
                }
            }
        }

        // #684: the declared computed columns, secondary indexes and foreign keys. Last, because a
        // computed column must not join the primary key and the partitioning branches above are what
        // decide the key. See DocumentTable.DeclaredObjects.cs.
        AddDeclaredSchemaObjects(mapping, includeForeignKeys);
    }
}
