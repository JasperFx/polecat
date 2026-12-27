using System.Runtime.CompilerServices;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using JasperFx;
using JasperFx.Core;
using JasperFx.Core.Reflection;
using Polecat.Attributes;
using Polecat.Internal;
using Polecat.Metadata;
using Polecat.Schema.Identity.Sequences;
using Polecat.Storage.Metadata;
using Weasel.Core.Identity;
using Weasel.Core.Sequences;
using Polecat.Patching;
using System.Text.Json;

namespace Polecat.Storage;

/// <summary>
///     Discovers and caches metadata about a document type: ID property, table name, ID accessors.
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: AddSubClassHierarchy uses Assembly.GetTypes() to discover subclasses; document hierarchies are part of the registered surface and AOT consumers must preserve subclass types via their JsonSerializerContext / per-type registration.")]
[UnconditionalSuppressMessage("Trimming", "IL2070:DynamicallyAccessedMembers",
    Justification = "Class-level: reflects PublicProperties on the document Type (FindIdProperty, DiscoverIndexAttributes). The document type is preserved at the registration boundary (Schema.For<T>()), where T flows in from caller code that trimming sees.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: the id accessors close JasperFx's LambdaBuilder / ValueTypeInfo generic converters over the runtime document + id types via MakeGenericMethod once per document type at registration — the same FEC accessor helpers and runtime generic-closing Marten's closed-shape storage / ProviderGraph use. AOT consumers supply a source-generator-backed serializer per the AOT publishing guide; the reflective serialize path is already the gating RUC/RDC surface.")]
internal class DocumentMapping
{
    // The same set that bounds what a strong-typed-id wrapper may wrap — an id and a wrapper's inner
    // value have to be storable in exactly the same column types.
    private static readonly System.Collections.Frozen.FrozenSet<Type> SupportedIdTypes = ValueTypes.SupportedInnerTypes;

    private readonly PropertyInfo _idProperty;
    private readonly Type _documentType;

    // #273 Phase 2: FEC-compiled id accessors built once per document type at construction, replacing
    // per-call PropertyInfo.GetValue/SetValue on the Store/Load/assign hot paths. _idGetter/_idSetter
    // read/write the raw (possibly wrapper) id member; the wrap/unwrap delegates are non-null only for
    // strongly-typed-id documents.
    private readonly Func<object, object?> _idGetter;
    private readonly Action<object, object> _idSetter;
    private readonly Func<object, object>? _idUnwrapper;
    private readonly Func<object, object>? _idWrapper;

    // #273: the shared Weasel.Core.Identity generation strategy for this document type, wrapped in a
    // non-generic adapter. Null for externally-assigned ids (string) that Polecat never auto-generates.
    private readonly IIdentityAssigner? _identityAssigner;

    public DocumentMapping(Type documentType, StoreOptions options)
    {
        _documentType = documentType;
        StoreOptions = options;

        _idProperty = FindIdProperty(documentType)
            ?? throw new InvalidOperationException(
                // #1283 (jasperfx#1527): worded as Marten and Fisher word it, "no identity member"
                $"Document type '{documentType.FullName}' has no identity member. It must have a public property named 'Id' " +
                "or a property marked with [Identity] of type Guid, string, int, long, or DateOnly, or a strong-typed " +
                "identifier (a struct) wrapping one of those." + explainUnusableId(documentType));

        IdType = _idProperty.PropertyType;

        // Unwrap Nullable<T> for strongly-typed ID detection (e.g., PaymentId? -> PaymentId)
        var idTypeToCheck = Nullable.GetUnderlyingType(IdType) ?? IdType;

        if (!SupportedIdTypes.Contains(idTypeToCheck))
        {
            // Check for strongly typed ID wrapper (e.g., record struct OrderId(Guid Value))
            ValueTypeId = TryResolveValueTypeId(idTypeToCheck);
            if (ValueTypeId == null)
            {
                throw new InvalidOperationException(
                    $"Document type '{documentType.FullName}' has an Id property of type '{IdType.Name}', " +
                    "but only Guid, string, int, long, DateOnly, and value type wrappers around those types are supported.");
            }
        }

        IsNumericId = InnerIdType == typeof(int) || InnerIdType == typeof(long);

        // Compile the id accessor delegates once, now that _idProperty and ValueTypeId are settled.
        (_idGetter, _idSetter) = BuildRawIdAccessors(_idProperty);
        if (ValueTypeId != null)
        {
            (_idUnwrapper, _idWrapper) = BuildStrongTypedIdConverters(ValueTypeId);
        }

        // Resolve the shared Weasel.Core.Identity generation strategy for this id shape.
        _identityAssigner = BuildIdentityAssigner();

        // Read HiloSequenceAttribute if present on numeric ID types
        if (IsNumericId)
        {
            var attr = documentType.GetCustomAttribute<HiloSequenceAttribute>();
            if (attr != null)
            {
                HiloSettings = new HiloSettings();
                if (attr.MaxLo > 0) HiloSettings.MaxLo = attr.MaxLo;
                if (attr.SequenceName != null) HiloSettings.SequenceName = attr.SequenceName;
            }
        }

        var tableName = TableNameFor(documentType, options);
        QualifiedTableName = Internal.SqlEscaping.QualifiedName(options.DatabaseSchemaName, tableName);
        TableName = tableName;
        DatabaseSchemaName = options.DatabaseSchemaName;
        DotNetTypeName = $"{documentType.FullName}, {documentType.Assembly.GetName().Name}";
        // #682: per-type, with Events.TenancyStyle as the fallback -- see StoreOptions.TenancyStyleFor.
        TenancyStyle = options.TenancyStyleFor(documentType);
        JsonColumnType = options.JsonColumnType;

        // Discover and register attribute-based indexes
        DiscoverIndexAttributes(documentType);

        // Correlation id, causation id, last modified by and headers are stored for every document only when
        // the store opts in; off by default, as in Polecat 5 and Marten 10 (#1134, marten#6144). A document's
        // own attributes and its Schema.For<T>().Metadata(...) config still win either way.
        if (options.Policies.EnableDocumentMetadataByDefault)
        {
            foreach (var column in Metadata.OptInColumns())
            {
                column.Enabled = true;
            }
        }

        // #243: discover attribute-based document metadata mappings ([CorrelationIdMetadata], etc.)
        DiscoverMetadataAttributes(documentType);

        // Detect soft delete: [SoftDeleted] attribute, ISoftDeleted interface, or policy
        if (documentType.GetCustomAttribute<SoftDeletedAttribute>() != null
            || typeof(ISoftDeleted).IsAssignableFrom(documentType)
            || options.Policies.IsSoftDeleted(documentType))
        {
            DeleteStyle = DeleteStyle.SoftDelete;
        }

        // #421: ISoftDeleted declares both `Deleted` and `DeletedAt`, so implementing it maps both
        // columns onto their members and they are populated on load. Previously deleted_at had no
        // member-mapping config at all and its binder was write-only, so a type implementing the
        // interface loaded back with DeletedAt at default -- null where the column holds a real
        // timestamp -- while Deleted looked right, which is what made it read as populated.
        // Mirrors Marten's SoftDeletedPolicy. ??= so an explicit [SoftDeletedMetadata] / [IsSoftDeletedMetadata] /
        // [SoftDeletedAtMetadata] attribute (discovered just above) or the fluent DSL wins.
        if (typeof(ISoftDeleted).IsAssignableFrom(documentType))
        {
            Metadata.IsSoftDeleted.Member ??= documentType.GetProperty(nameof(ISoftDeleted.Deleted));
            Metadata.SoftDeletedAt.Member ??= documentType.GetProperty(nameof(ISoftDeleted.DeletedAt));
        }

        // Detect optimistic concurrency: IVersioned (Guid), IRevisioned (int), or ILongVersioned (long)
        if (typeof(IVersioned).IsAssignableFrom(documentType))
        {
            UseOptimisticConcurrency = true;
        }
        else if (typeof(IRevisioned).IsAssignableFrom(documentType))
        {
            UseNumericRevisions = true;
        }
        else if (typeof(ILongVersioned).IsAssignableFrom(documentType))
        {
            UseNumericRevisions = true;
            UseLongRevisions = true;
        }

        // #720: ...or a [VersionMetadata]-attributed member. The fluent DSL's equivalent is merged
        // later, so DocumentProviderRegistry calls this again after the merge.
        ResolveMappedConcurrencyMode();
    }

    /// <summary>
    ///     #720 — a version member declared through <c>Metadata(m =&gt; m.Version.MapTo(...))</c> or
    ///     <c>[VersionMetadata]</c> selects the concurrency mode from its own CLR type, exactly as the
    ///     marker interfaces select it from theirs: <see cref="Guid" /> is optimistic concurrency,
    ///     <see cref="int" /> is a 32-bit revision, <see cref="long" /> a 64-bit one.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Polecat has no <c>Schema.For&lt;T&gt;().UseOptimisticConcurrency(true)</c> switch — the
    ///         member <em>is</em> the declaration. Before #720 a mapped version member selected no mode
    ///         at all, so neither storage binder was built and the mapping was wholly inert: an offered
    ///         API (<see cref="Metadata.MetadataColumnExpression{T}.MapTo" /> is public and documented as
    ///         mirroring Marten's) that could not be turned on. Nothing can have depended on the old
    ///         behaviour, because the old behaviour was nothing.
    ///     </para>
    ///     <para>
    ///         A marker interface wins: it is the more specific declaration, and it is what
    ///         <c>CaptureExpectedRevision</c> and <c>StoreForConcurrency</c> consult first. Mapping the
    ///         version column on a type that already implements one therefore only redirects where the
    ///         value is read from and written to, which is what it meant before this change too.
    ///     </para>
    /// </remarks>
    internal void ResolveMappedConcurrencyMode()
    {
        if (UseOptimisticConcurrency || UseNumericRevisions) return;

        var member = Metadata.Version.Member;
        if (member is null) return;

        var memberType = member.GetRawMemberType();
        if (memberType == typeof(Guid))
        {
            UseOptimisticConcurrency = true;
        }
        else if (memberType == typeof(int))
        {
            UseNumericRevisions = true;
        }
        else if (memberType == typeof(long))
        {
            UseNumericRevisions = true;
            UseLongRevisions = true;
        }
        else
        {
            throw new InvalidOperationException(
                $"Document type '{_documentType.FullNameInCode()}' maps the version metadata column onto " +
                $"'{member.Name}', whose type is {memberType?.FullNameInCode() ?? "unknown"}. A mapped version " +
                "member declares the concurrency mode from its own type, so it must be Guid (optimistic " +
                "concurrency), int (32-bit revision) or long (64-bit revision).");
        }
    }

    public Type DocumentType => _documentType;
    public Type IdType { get; }

    /// <summary>
    ///     #223: resolves an index JSON path (e.g. "$.serviceName", "$.address.city") back to the
    ///     CLR member type so a computed-column index can be typed from the member rather than
    ///     defaulting every column to varchar(250). Nullable types are unwrapped. Returns null when
    ///     the path can't be walked to a simple property (caller falls back to varchar(250)).
    /// </summary>
    internal Type? ResolveClrMemberType(string jsonPath)
    {
        if (!jsonPath.StartsWith("$.", StringComparison.Ordinal)) return null;

        var current = _documentType;
        foreach (var segment in JsonPathHelper.SplitPath(jsonPath[2..]))
        {
            // #507: match on the SERIALIZED name, not the CLR name. An index path segment is
            // whatever the serializer writes, which for a [JsonPropertyName] member is the alias and
            // bears no relation to the property name — "bucket_label" never matches "Label" however
            // it is cased. Resolving to null here is not loud: the caller falls back to a default SQL
            // type, so the computed column is silently mistyped rather than refused.
            // The CLR-name comparison is kept as a fallback so a path written by hand (JsonPaths and
            // SqlTypeByPath are both settable) still resolves the way it always did.
            // #510: match under the store's ACTUAL policy. Hardcoding CamelCase here would fail to
            // resolve a snake_case path, and the caller answers an unresolved member by falling back
            // to a default SQL type — a silently mistyped column rather than a refused one.
            var props = current.GetProperties(BindingFlags.Public | BindingFlags.Instance);
            var prop = Array.Find(props,
                           p => string.Equals(SerializedNames.SegmentFor(p, StoreOptions), segment,
                               StringComparison.Ordinal))
                       ?? Array.Find(props,
                           p => string.Equals(p.Name, segment, StringComparison.OrdinalIgnoreCase));
            if (prop == null) return null;
            current = prop.PropertyType;
        }

        var resolved = Nullable.GetUnderlyingType(current) ?? current;

        // A strong-typed-id wrapper serializes as its inner value, so the computed column is typed
        // from that. This has to agree with MemberFactory, which types the predicate the same way —
        // if the two disagree the predicate stops matching the persisted column and the index dies.
        return ValueTypes.TryResolve(resolved, allowReferenceTypes: true)?.SimpleType ?? resolved;
    }

    /// <summary>
    ///     The unwrapped inner type for SQL column mapping.
    ///     For strongly typed IDs (e.g., OrderId wrapping Guid), returns the inner type.
    ///     For plain IDs, returns IdType.
    /// </summary>
    public Type InnerIdType => ValueTypeId?.SimpleType ?? IdType;

    /// <summary>
    ///     The identity type a <c>SingleStreamProjection&lt;TDoc, TId&gt;</c> over this document closes
    ///     over: <see cref="IdType" /> with any <see cref="Nullable{T}" /> unwrapped.
    /// </summary>
    /// <remarks>
    ///     #1135: an aggregate whose id is a nullable strong-typed id (<c>OrderId? Id</c>) was refused at
    ///     registration, because the projection was closed over <c>Nullable&lt;OrderId&gt;</c> and its
    ///     identity source cannot treat <c>Nullable&lt;T&gt;</c> as a value type. Marten's
    ///     <c>DocumentMapping.IdType</c> reports the member type with the nullable already unwrapped, so its
    ///     projections close over <c>OrderId</c>. <see cref="IdType" /> itself keeps the declared type,
    ///     which the document storage depends on.
    /// </remarks>
    internal Type AggregateIdType => Nullable.GetUnderlyingType(IdType) ?? IdType;

    /// <summary>
    ///     Non-null when the Id property is a strongly typed value wrapper.
    /// </summary>
    public ValueTypeInfo? ValueTypeId { get; }

    // #273 phase E1: surfaced for the closed-shape registration layer.
    internal StoreOptions StoreOptions { get; }

    /// <summary>#935: whether this store's key and metadata columns are <c>nvarchar</c>.</summary>
    internal bool UnicodeKeys => StoreOptions.Advanced.UseUnicodeKeys;

    /// <summary>
    ///     The SQL type of the id column: the inner type of a strongly-typed id (#296), and a string id's
    ///     <c>varchar(250)</c>, or <c>nvarchar(250)</c> under <see cref="AdvancedOptions.UseUnicodeKeys" />.
    /// </summary>
    internal string IdSqlType => DocumentTable.SqlTypeForIdentity(InnerIdType, UnicodeKeys);
    internal PropertyInfo IdMember => _idProperty;

    /// <summary>
    ///     True when the Id property uses a strongly typed wrapper.
    /// </summary>
    public bool IsStrongTypedId => ValueTypeId != null;

    public bool IsNumericId { get; }
    public HiloSettings? HiloSettings { get; set; }
    public string TableName { get; }
    public string QualifiedTableName { get; }
    public string DatabaseSchemaName { get; }
    public string DotNetTypeName { get; }
    public TenancyStyle TenancyStyle { get; }
    public string JsonColumnType { get; }
    public DeleteStyle DeleteStyle { get; } = DeleteStyle.Remove;

    /// <summary>
    ///     When true, uses Guid-based optimistic concurrency (IVersioned interface).
    /// </summary>
    public bool UseOptimisticConcurrency { get; private set; }

    /// <summary>
    ///     When true, uses numeric revision tracking (IRevisioned int or ILongVersioned long interface).
    /// </summary>
    public bool UseNumericRevisions { get; private set; }

    /// <summary>
    ///     When true, the numeric revision is tracked as a 64-bit long (ILongVersioned) rather than a
    ///     32-bit int (IRevisioned). Only meaningful when <see cref="UseNumericRevisions" /> is true.
    ///     Recommended for MultiStreamProjection-derived views where Version is the global event sequence.
    /// </summary>
    public bool UseLongRevisions { get; private set; }

    /// <summary>
    ///     Registered subclass types for this document hierarchy.
    /// </summary>
    public List<SubClassMapping> SubClasses { get; } = new();

    /// <summary>
    ///     Custom indexes configured for this document type.
    /// </summary>
    public List<DocumentIndex> Indexes { get; } = new();

    /// <summary>
    ///     #1056 (marten#6019): add a declared index, refusing one whose name another index on this
    ///     document already has.
    /// </summary>
    /// <remarks>
    ///     Weasel creates each index only if one by that name is missing and compares indexes by name, so a
    ///     second index with the same name was never created, and nothing said so: the table, the migration
    ///     and the assert all looked fine. That was harmless for the same member declared twice and lost the
    ///     index outright when two different indexes shared a name.
    /// </remarks>
    internal void AddIndex(DocumentIndex index)
    {
        var name = index.GetIndexName(TableName);
        if (Indexes.Any(x => x.GetIndexName(TableName).Equals(name, StringComparison.OrdinalIgnoreCase))
            || JsonIndexes.Any(x => x.GetIndexName(TableName).Equals(name, StringComparison.OrdinalIgnoreCase)))
        {
            var members = index.MemberChains is { Length: > 0 }
                ? string.Join(", ", index.MemberChains.Select(chain => string.Join(".", chain.Select(m => m.Name))))
                : string.Join(", ", index.JsonPaths);

            throw new InvalidOperationException(
                $"Document type {DocumentType.FullNameInCode()} already has an index named '{name}', so Index() over {members} cannot add another one with the same name. " +
                "Declare the index once, or give a genuinely second index its own name with x => x.IndexName = \"...\"");
        }

        Indexes.Add(index);
    }

    /// <summary>
    ///     Native SQL Server 2025 JSON indexes (<c>CREATE JSON INDEX</c>) configured for this document
    ///     type. The SQL Server analog of Marten's whole-body <c>GinIndexJsonData</c>.
    /// </summary>
    public List<JsonIndex> JsonIndexes { get; } = new();

    /// <summary>
    ///     marten#6450: add a declared JSON index, refusing one whose name, set in its own configuration
    ///     callback, another index on this document already has. The table model keeps the first index of a
    ///     name, so the JSON index was silently left out of the table and the schema still matched.
    /// </summary>
    internal void AddJsonIndex(JsonIndex index)
    {
        var name = index.GetIndexName(TableName);
        if (Indexes.Any(x => x.GetIndexName(TableName).Equals(name, StringComparison.OrdinalIgnoreCase)))
        {
            throw new InvalidOperationException(
                $"Document type {DocumentType.FullNameInCode()} already has an index named '{name}', so JsonIndex() cannot add another one with the same name. " +
                "Give the JSON index its own name with x => x.IndexName = \"...\", or leave the name unset");
        }

        JsonIndexes.Add(index);
    }

    /// <summary>
    ///     Embedding members declared with <c>Schema.For&lt;T&gt;().VectorIndex(...)</c>, each a
    ///     persisted computed <c>VECTOR(n)</c> column over the JSON. See <see cref="VectorIndex" />.
    /// </summary>
    public List<VectorIndex> VectorIndexes { get; } = new();

    /// <summary>
    ///     Members declared full-text searchable. See <see cref="FullText.FullTextIndex" /> for why
    ///     this is an index Polecat owns rather than SQL Server's own engine.
    /// </summary>
    public List<FullText.FullTextIndex> FullTextIndexes { get; } = new();

    /// <summary>
    ///     The full-text indexes as declared — one per <c>FullTextIndex(...)</c> call, each holding the
    ///     members of that call — in declaration order (#1163).
    /// </summary>
    internal IReadOnlyList<FullText.FullTextIndexGroup> FullTextGroups =>
        FullTextIndexes.Select(x => x.Group).Distinct().ToList();

    /// <summary>
    ///     #243: document metadata configuration (opt-in columns + member mappings), populated from
    ///     metadata attributes and the <c>Schema.For&lt;T&gt;().Metadata(...)</c> DSL.
    /// </summary>
    public DocumentMetadataConfig Metadata { get; } = new();

    /// <summary>
    ///     #241: the opt-in metadata columns enabled for this document type
    ///     (correlation_id / causation_id / last_modified_by / headers).
    /// </summary>
    public IEnumerable<MetadataColumn> EnabledMetadataColumns => Metadata.OptInColumns().Where(c => c.Enabled);

    /// <summary>#241: ", correlation_id, ..." fragment for INSERT column lists.</summary>
    public string MetadataInsertColumns => string.Concat(EnabledMetadataColumns.Select(c => $", {c.Name}"));

    /// <summary>#241: ", @correlation_id, ..." fragment for INSERT value lists.</summary>
    public string MetadataInsertValues => string.Concat(EnabledMetadataColumns.Select(c => $", @{c.Name}"));

    /// <summary>#241: ", correlation_id = @correlation_id, ..." fragment for UPDATE SET clauses.</summary>
    public string MetadataUpdateSet => string.Concat(EnabledMetadataColumns.Select(c => $", {c.Name} = @{c.Name}"));

    /// <summary>
    ///     Foreign key constraints configured for this document type.
    /// </summary>
    public List<DocumentForeignKey> ForeignKeys { get; } = new();

    /// <summary>
    ///     #1288, the port of marten#6449 / marten#6458: add a configured foreign key, keeping an identical second
    ///     declaration once and refusing one that resolves to the same constraint name with different settings.
    /// </summary>
    /// <remarks>
    ///     Declaring the same key twice is ordinary in composed configuration (two modules, or a shared convention
    ///     plus a per-type registration), and the table model has always kept one key per name. But it kept the
    ///     FIRST, so a second declaration with another cascade action, another referenced document or another
    ///     member under the same explicit name was dropped without a word. Names are compared the way Weasel
    ///     pairs keys with the catalog, ignoring case.
    /// </remarks>
    internal void AddForeignKey(DocumentForeignKey foreignKey)
    {
        var name = foreignKey.ConstraintNameFor(TableName);
        var existing = ForeignKeys.FirstOrDefault(x =>
            x.ConstraintNameFor(TableName).Equals(name, StringComparison.OrdinalIgnoreCase));

        if (existing == null)
        {
            ForeignKeys.Add(foreignKey);
            return;
        }

        if (existing.DeclaresTheSameKeyAs(foreignKey)) return;

        throw new InvalidOperationException(
            $"Document type {DocumentType.FullNameInCode()} already has a foreign key named '{existing.ConstraintNameFor(TableName)}' that is configured differently. " +
            $"Existing: {describe(existing)}. New: {describe(foreignKey)}. " +
            "Declare the foreign key once with all of its settings, or give a genuinely second foreign key its own name with fk => fk.ConstraintName = \"...\"");

        string describe(DocumentForeignKey key)
        {
            var reference = new DocumentMapping(key.ReferenceDocumentType, StoreOptions);
            return $"{key.JsonPath} ({DocumentIndex.ColumnNameForPath(key.JsonPath)}) references " +
                   $"{reference.DatabaseSchemaName}.{reference.TableName}(id) for {key.ReferenceDocumentType.Name}, " +
                   $"on delete {key.OnDelete}";
        }
    }

    /// <summary>
    ///     Declarative SQL Server RANGE partitioning for this document's table, or null when the table
    ///     is not partitioned. Configured via <see cref="DocumentMappingExpression{T}.PartitionByRange" />.
    /// </summary>
    public DocumentPartitioning? Partitioning { get; set; }

    /// <summary>True when a promoted partition column must be written on every upsert.</summary>
    public bool HasPartitionColumn => Partitioning is { RequiresDuplicatedColumn: true };

    /// <summary>
    ///     True when this document's table is physically partitioned per tenant through the store's
    ///     shared managed tenant partitioning (#335): conjoined tenancy + the store-wide policy
    ///     (<see cref="StorePolicies.PartitionMultiTenantedDocumentsUsingPolecatManagement" />) with
    ///     no per-type opt-out. The table gains a <c>tenant_ordinal</c> int primary-key column whose
    ///     value is resolved server-side from <c>pc_tenant_partitions</c> on every write.
    /// </summary>
    public bool TenantPartitioned =>
        TenancyStyle == TenancyStyle.Conjoined && StoreOptions.Policies.IsTenantPartitioned(DocumentType);

    /// <summary>The partition column every managed-tenant-partitioned table carries (#335).</summary>
    public const string TenantOrdinalColumn = "tenant_ordinal";

    /// <summary>
    ///     The <c>varbinary(max)</c> column holding the payload of a document that implements
    ///     <see cref="IBinaryDocument" /> (port of marten#6351, where it is <c>mt_binary bytea</c>).
    /// </summary>
    public const string BinaryDataColumn = "binary_data";

    /// <summary>
    ///     True when the document type implements <see cref="IBinaryDocument" />, so its payload is stored in
    ///     the <see cref="BinaryDataColumn" /> column rather than in the JSON. The opt-in is the interface
    ///     itself; there is no policy (marten#6351).
    /// </summary>
    public bool StoresBinaryData => typeof(IBinaryDocument).IsAssignableFrom(_documentType);

    /// <summary>
    ///     #1075: a tenant-partitioned table's primary key is <c>(tenant_id, id, tenant_ordinal)</c>, so a
    ///     foreign key to one has to carry <c>tenant_ordinal</c> too, and only a tenant-partitioned table has
    ///     that column. Throws when this document references a tenant-partitioned document without being
    ///     partitioned itself.
    /// </summary>
    internal void AssertForeignKeysFitTenantPartitioning()
    {
        if (TenantPartitioned) return;

        foreach (var fk in ForeignKeys)
        {
            var reference = new DocumentMapping(fk.ReferenceDocumentType, StoreOptions);
            if (!reference.TenantPartitioned) continue;

            throw new NotSupportedException(
                $"Document '{DocumentType.Name}' has a foreign key to '{reference.DocumentType.Name}', whose " +
                "table is partitioned per tenant by " +
                "Policies.PartitionMultiTenantedDocumentsUsingPolecatManagement(), but " +
                $"'{DocumentType.Name}' is not partitioned that way " +
                (TenancyStyle == TenancyStyle.Conjoined
                    ? $"(Policies.ForDocument<{DocumentType.Name}>(p => p.DisableTenantPartitioning = true)). "
                    : "(it is not multi-tenanted). ") +
                "The referenced table's primary key includes tenant_ordinal, which only a tenant-partitioned " +
                "table has. Partition both document types, or opt the referenced type out as well with " +
                $"Policies.ForDocument<{reference.DocumentType.Name}>(p => p.DisableTenantPartitioning = true).");
        }
    }

    /// <summary>SQL fragment appended to an INSERT column list for the partition column (or empty).</summary>
    public string PartitionInsertColumns => HasPartitionColumn ? $", {Partitioning!.ColumnName}" : string.Empty;

    /// <summary>SQL fragment appended to an INSERT VALUES list for the partition column (or empty).</summary>
    public string PartitionInsertValues => HasPartitionColumn ? ", @partition_value" : string.Empty;

    /// <summary>SQL fragment appended to an UPDATE SET clause for the partition column (or empty).</summary>
    public string PartitionUpdateSet =>
        HasPartitionColumn ? $", {Partitioning!.ColumnName} = @partition_value" : string.Empty;

    /// <summary>
    ///     The table name without its <c>pc_doc_</c> prefix: the lower-cased type name, plus the projection version
    ///     suffix when there is one. It is what Marten calls the document alias, and what the diagnostics report.
    /// </summary>
    internal string TableAlias => TableName.StartsWith(TablePrefix, StringComparison.Ordinal)
        ? TableName[TablePrefix.Length..]
        : TableName;

    private const string TablePrefix = "pc_doc_";

    /// <summary>
    ///     The bare table name for a document type: <c>pc_doc_{type}</c>, with a <c>_{version}</c> suffix when the
    ///     type is the document of an aggregate projection whose <c>Version</c> is above 1.
    /// </summary>
    /// <remarks>
    ///     #1089, as Marten's <c>ProjectionVersionAliasPolicy</c>: a new version of a projection rebuilds into its
    ///     own table, so it neither applies every event a second time on top of the old version's documents nor
    ///     writes over the documents the old version is still serving during a blue/green deploy.
    /// </remarks>
    internal static string TableNameFor(Type documentType, StoreOptions options)
    {
        var tableName = TablePrefix + documentType.Name.ToLowerInvariant();

        if (options.Projections.TryFindAggregate(documentType, out var projection) && projection.Version > 1)
        {
            tableName += "_" + projection.Version;
        }

        return tableName;
    }

    /// <summary>
    ///     The alias used in the doc_type discriminator column for the base type.
    /// </summary>
    public string Alias { get; set; } = "base";

    /// <summary>
    ///     True when this mapping has subclasses registered, or the document type is abstract/interface.
    /// </summary>
    public bool IsHierarchy() =>
        SubClasses.Count > 0
        || _documentType.IsAbstract
        || _documentType.IsInterface;

    /// <summary>
    ///     Get the doc_type alias for a given runtime type.
    /// </summary>
    public string AliasFor(Type subclassType)
    {
        if (subclassType == _documentType) return Alias;
        var sub = SubClasses.FirstOrDefault(x => x.DocumentType == subclassType);
        if (sub == null)
            throw new ArgumentOutOfRangeException(nameof(subclassType),
                $"Type '{subclassType.Name}' is not a registered subclass of '{_documentType.Name}'.");
        return sub.Alias;
    }

    /// <summary>
    ///     Resolve a doc_type alias back to its .NET type.
    /// </summary>
    public Type TypeFor(string alias)
    {
        if (string.Equals(alias, Alias, StringComparison.OrdinalIgnoreCase)) return _documentType;
        var sub = SubClasses.FirstOrDefault(x =>
            string.Equals(x.Alias, alias, StringComparison.OrdinalIgnoreCase));
        if (sub == null)
            throw new ArgumentOutOfRangeException(nameof(alias),
                $"Unknown doc_type alias '{alias}' for document type '{_documentType.Name}'.");
        return sub.DocumentType;
    }

    /// <summary>
    ///     Register a subclass type.
    /// </summary>
    public void AddSubClass(Type subclassType, string? alias = null)
    {
        if (!_documentType.IsAssignableFrom(subclassType))
            throw new ArgumentException(
                $"Type '{subclassType.Name}' does not inherit from '{_documentType.Name}'.");

        if (SubClasses.Any(x => x.DocumentType == subclassType)) return;

        // marten#6351: the serializer leaves IBinaryDocument.BinaryData out of the JSON for every type that
        // implements the interface, so a sub-class that implements it under a root that does not would have
        // nowhere to keep its bytes: the root's table has no binary_data column. Refuse that rather than drop them.
        if (!StoresBinaryData && typeof(IBinaryDocument).IsAssignableFrom(subclassType))
        {
            throw new InvalidOperationException(
                $"{subclassType.FullNameInCode()} implements {nameof(IBinaryDocument)}, but the root of its document hierarchy, {_documentType.FullNameInCode()}, does not. The binary payload is stored in a column on the root's table, so implement {nameof(IBinaryDocument)} on {_documentType.FullNameInCode()} instead.");
        }

        SubClasses.Add(new SubClassMapping(subclassType, alias));
    }

    /// <summary>
    ///     Auto-discover and register all subclasses from the base type's assembly.
    /// </summary>
    public void AddSubClassHierarchy()
    {
        var assembly = _documentType.Assembly;
        foreach (var type in assembly.GetTypes())
        {
            if (type != _documentType && _documentType.IsAssignableFrom(type) && !type.IsAbstract)
            {
                AddSubClass(type);
            }
        }
    }

    /// <summary>
    ///     Returns the unwrapped inner ID value for SQL parameters.
    ///     For strongly typed IDs, extracts the inner value (e.g., OrderId → Guid).
    /// </summary>
    public object GetId(object document)
    {
        var raw = _idGetter(document)
            ?? throw new InvalidOperationException(
                $"Document of type '{_documentType.Name}' has a null Id.");

        return _idUnwrapper != null ? _idUnwrapper(raw) : raw;
    }

    /// <summary>
    ///     Returns the raw (possibly wrapped) ID value from the document.
    ///     Used for identity map keys where wrapper type matters.
    /// </summary>
    public object GetRawId(object document)
    {
        return _idGetter(document)
            ?? throw new InvalidOperationException(
                $"Document of type '{_documentType.Name}' has a null Id.");
    }

    /// <summary>
    ///     Sets the ID on a document. For strongly typed IDs, wraps the inner value first.
    /// </summary>
    public void SetId(object document, object id)
    {
        if (_idWrapper != null)
        {
            // If id is already the wrapper type (e.g., PaymentId), set it directly
            var wrapperType = Nullable.GetUnderlyingType(IdType) ?? IdType;
            if (id.GetType() == wrapperType)
            {
                _idSetter(document, id);
                return;
            }

            // Wrap the inner value (e.g., Guid → OrderId) then set
            _idSetter(document, _idWrapper(id));
        }
        else
        {
            _idSetter(document, id);
        }
    }

    /// <summary>
    ///     #273: generate and assign an id if the document doesn't have one, via the shared
    ///     Weasel.Core.Identity strategy for this id shape. No-op for externally-assigned (string) ids.
    /// </summary>
    /// <summary>
    ///     The compiled (FEC) raw id setter — used by the closed-shape storage layer's
    ///     IIdentitySetter implementation (#273 phase E1).
    /// </summary>
    internal void SetRawId(object document, object id) => _idSetter(document, id);

    /// <summary>
    ///     Wraps a raw inner id value (Guid/string/int/long) into the strongly-typed wrapper when
    ///     this mapping uses one; pass-through otherwise (#273 E2a load bridge).
    /// </summary>
    internal object WrapId(object rawId) => _idWrapper is not null ? _idWrapper(rawId) : rawId;

    /// <summary>
    ///     polecat#472: reduces a runtime-typed identity to the inner scalar (Guid/string/int/long)
    ///     that every load, delete and identity-map path here already carries, accepting either the
    ///     declared id type — the strong-typed wrapper, when there is one — or that inner scalar.
    ///     <para>
    ///     This is what lets <c>IQuerySession.LoadAsync&lt;T&gt;(object)</c> be *literally the same
    ///     call* as the typed overload rather than a parallel path: the identity map is keyed on the
    ///     unwrapped value (see <see cref="GetId" />), so a wrapper handed straight down would miss
    ///     entries the typed overload put there and hand back a second instance of the same document.
    ///     </para>
    /// </summary>
    /// <exception cref="ArgumentException">
    ///     <paramref name="id" /> is neither the declared id type nor the inner scalar it wraps.
    /// </exception>
    internal object UnwrapIdentity(object id, string parameterName)
    {
        var declared = Nullable.GetUnderlyingType(IdType) ?? IdType;
        var supplied = id.GetType();

        if (supplied == declared) return _idUnwrapper is not null ? _idUnwrapper(id) : id;
        if (supplied == InnerIdType) return id;

        var accepted = IsStrongTypedId
            ? $"'{declared.FullName}' or the '{InnerIdType.Name}' it wraps"
            : $"'{declared.Name}'";

        throw new ArgumentException(
            $"'{supplied.FullName}' is not a valid identity for document type '{_documentType.FullName}', "
            + $"whose id is {accepted}.", parameterName);
    }

    /// <summary>
    ///     #919: the string this id is stored as, strong-typed or not, or null if it isn't stored as one.
    ///     Unlike <see cref="UnwrapIdentity" /> this doesn't judge the value, because it's asked on the way
    ///     past by paths that have their own opinion of an id of the wrong type.
    /// </summary>
    internal string? StringKeyOf(object id)
    {
        if (id is string key) return key;
        if (_idUnwrapper == null || InnerIdType != typeof(string)) return null;

        return id.GetType() == (Nullable.GetUnderlyingType(IdType) ?? IdType) ? _idUnwrapper(id) as string : null;
    }

    public void AssignIdIfMissing(object document, ISequenceSource sequences)
        => _identityAssigner?.AssignIfMissing(document, sequences);

    /// <summary>
    ///     Picks and constructs the Weasel.Core.Identity strategy matching this document's id shape:
    ///     strong-typed wrapper → ValueTypeIdentification; Guid → SequentialGuidIdentification in SQL Server order;
    ///     int / long → Hi-Lo; string (externally assigned) → none.
    /// </summary>
    [RequiresUnreferencedCode("Closes the generic Weasel.Core.Identity strategy over the document + id types.")]
    private IIdentityAssigner? BuildIdentityAssigner()
    {
        // All four branches go through Weasel's Identifications factory, so "which strategy fits
        // which id shape" lives in one place instead of being duplicated here and in Marten.
        //
        // ⚠️ #733: the three non-value-type branches closed the generic HERE until Weasel 9.42.0,
        // and why they had to is worth keeping. Weasel's Close() helper does MakeGenericType +
        // Activator.CreateInstance from inside Weasel's own assembly, and ILC did not root the closed
        // instantiation's CONSTRUCTORS for it — so natively the type resolved and then had no usable
        // ctor:
        //
        //   MissingMethodException: No parameterless constructor defined for type
        //   'Weasel.Core.Identity.SequentialGuidIdentification`1[DeadLetterEvent]'
        //
        // The same two calls made from here worked, because the typeof() and the Activator call sat
        // in the assembly ILC was rooting from. weasel#694 roots them properly, with
        // [DynamicDependency(PublicConstructors, typeof(Strategy<>))] on each factory — DAM on the
        // open generic carries to the closed instantiation.
        //
        // All three move together rather than one at a time, because there was no safe subset: which
        // exception a consumer got depended on what else its own assembly happened to reference. From
        // Polecat, ForSequentialGuid looked fine and was not — a consumer that constructs the same
        // strategy itself roots the canonical body by accident, leaving only the trimmed ctor
        // metadata to fail on, while one that does not gets NotSupportedException from
        // MakeGenericType a layer earlier.
        //
        // ValueTypeId still MUST be Weasel's: ValueTypeIdentification<,,> takes the WRAPPED PRIMITIVE
        // as a type argument — Guid, int — so closing it is a value-type instantiation Native AOT
        // cannot build at all, and ForValueType branches to a reflective strategy on
        // IsDynamicCodeSupported for exactly that (weasel#690).
        if (ValueTypeId != null)
        {
            return CreateAssigner(_documentType, ValueTypeId.OuterType,
                Identifications.ForValueType(_documentType, _idProperty, ValueTypeId, _documentType,
                    SequentialGuid.SqlServerOrder));
        }

        if (IdType == typeof(Guid))
        {
            return CreateAssigner(_documentType, typeof(Guid),
                Identifications.ForSequentialGuid(_documentType, _idProperty, SequentialGuid.SqlServerOrder));
        }

        if (IdType == typeof(int))
        {
            return CreateAssigner(_documentType, typeof(int),
                Identifications.ForHiloInt(_documentType, _idProperty, _documentType));
        }

        if (IdType == typeof(long))
        {
            return CreateAssigner(_documentType, typeof(long),
                Identifications.ForHiloLong(_documentType, _idProperty, _documentType));
        }

        // #1239: a DateOnly id is always assigned. Nothing generates one, and Weasel's strategy refuses default(DateOnly).
        if (IdType == typeof(DateOnly))
        {
            return CreateAssigner(_documentType, typeof(DateOnly),
                Identifications.ForAssignedDateOnly(_documentType, _idProperty));
        }

        // string ids are externally assigned in Polecat — no auto-generation.
        return null;
    }

    [RequiresUnreferencedCode("Closes IdentityAssigner<TDoc,TId> over the document + id types.")]
    private static IIdentityAssigner CreateAssigner(Type documentType, Type idType, IIdentification identification)
    {
        // #733: resolved in Weasel 9.41.0. idType is routinely a VALUE type (Guid, int, long), and
        // MakeGenericType cannot close an instantiation with a value-type argument under Native AOT
        // -- only all-reference-type ones share a canonical body. weasel#689 added a non-generic
        // IIdentification facade for exactly this, and FacadeIdentityAssigner explains why a
        // statically-referenced interface is the one shape that works (reflection does not: the
        // trimmer removes the metadata you would reflect over).
        if (!RuntimeFeature.IsDynamicCodeSupported)
        {
            return new FacadeIdentityAssigner(identification);
        }

        var assignerType = typeof(IdentityAssigner<,>).MakeGenericType(documentType, idType);
        return (IIdentityAssigner)Activator.CreateInstance(assignerType, identification)!;
    }

    // JasperFx's LambdaBuilder / ValueTypeInfo generate the FEC accessor delegates (the same helpers
    // Marten's closed-shape storage uses), but they are typed-generic — LambdaBuilder.GetProperty
    // requires TTarget to be the property's declaring type. DocumentMapping is non-generic, so each
    // builder closes a small generic bridge over the runtime types via MakeGenericMethod (the same
    // runtime generic-closing Marten's ProviderGraph performs) and adapts the typed delegate to object.

    /// <summary>
    ///     Builds boxed get/set delegates for a document's id property via JasperFx's LambdaBuilder,
    ///     replacing per-call reflection.
    /// </summary>
    [RequiresUnreferencedCode("Closes LambdaBuilder over the document + id types via MakeGenericMethod.")]
    private static (Func<object, object?> getter, Action<object, object> setter) BuildRawIdAccessors(
        PropertyInfo property)
    {
        // #733: MakeGenericMethod cannot close an instantiation ILC did not precompile, so under
        // Native AOT this threw before any document was read or written -- from DocumentMapping's
        // CONSTRUCTOR, which every document type goes through.
        //
        // ⚠️ The fallback is NOT a reimplementation of the fast path, and that matters: the fast
        // path exists only to avoid per-call reflection. PropertyInfo.GetValue/SetValue reads and
        // writes the same property with the same semantics, just slower -- so there is no second
        // behaviour to keep in step, which is what makes this safe to branch on rather than a
        // divergence waiting to happen. Same shape as JasperFx's own LambdaBuilder and
        // ValueTypeInfo fallbacks (jasperfx#942).
        if (!RuntimeFeature.IsDynamicCodeSupported) return RawIdAccessorsByReflection(property);

        var closed = typeof(DocumentMapping)
            .GetMethod(nameof(RawIdAccessors), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(property.DeclaringType!, property.PropertyType);
        return ((Func<object, object?>, Action<object, object>))closed.Invoke(null, [property])!;
    }

    /// <summary>
    ///     The AOT path's id accessors (#733). <c>internal</c> so a test can hold it beside the fast
    ///     path and assert the two agree — the JIT suite never reaches it otherwise, because it is
    ///     behind <see cref="RuntimeFeature.IsDynamicCodeSupported" />.
    /// </summary>
    internal static (Func<object, object?> getter, Action<object, object> setter) RawIdAccessorsByReflection(
        PropertyInfo property)
    {
        return (document => property.GetValue(document),
            (document, value) => property.SetValue(document, value));
    }

    [RequiresUnreferencedCode("Delegates to LambdaBuilder.GetProperty / SetProperty.")]
    private static (Func<object, object?>, Action<object, object>) RawIdAccessors<TDoc, TId>(PropertyInfo property)
        where TDoc : notnull
    {
        var getter = LambdaBuilder.GetProperty<TDoc, TId>(property);
        var setter = LambdaBuilder.SetProperty<TDoc, TId>(property)!;
        return (
            document => getter((TDoc)document),
            (document, value) => setter((TDoc)document, (TId)value));
    }

    /// <summary>
    ///     Builds boxed unwrap (wrapper → inner) and wrap (inner → wrapper) delegates for a
    ///     strongly-typed id via JasperFx's <see cref="ValueTypeInfo"/> converters.
    /// </summary>
    [RequiresUnreferencedCode("Closes ValueTypeInfo converters over the wrapper + inner types via MakeGenericMethod.")]
    /// <summary>
    ///     #674: a function that wraps a raw stream id (Guid/string/int/long) into
    ///     <paramref name="idType" />'s strongly-typed wrapper, or null when <paramref name="idType" />
    ///     is already the raw scalar.
    /// </summary>
    /// <remarks>
    ///     Exists so the <em>aggregation</em> path can assign a strong-typed identity without a
    ///     <see cref="DocumentMapping" /> in hand — a live-aggregated type has no document storage, so
    ///     there is no mapping to ask. It deliberately routes through the same
    ///     <see cref="BuildStrongTypedIdConverters" /> the instance path uses rather than resolving the
    ///     wrapper again: one place decides how a wrapper is constructed, and
    ///     <see cref="ValueTypes.TryResolve" /> already caches the resolution.
    /// </remarks>
    internal static Func<object, object>? TryBuildIdWrapper(Type idType)
    {
        var underlying = Nullable.GetUnderlyingType(idType) ?? idType;
        if (SupportedIdTypes.Contains(underlying)) return null;

        var valueType = TryResolveValueTypeId(underlying);
        return valueType == null ? null : BuildStrongTypedIdConverters(valueType).wrapper;
    }

    private static (Func<object, object> unwrapper, Func<object, object> wrapper) BuildStrongTypedIdConverters(
        ValueTypeInfo valueType)
    {
        // #733 / #736. ⚠️ jasperfx#942 taught ValueTypeInfo.CreateWrapper / UnWrapper to fall back to
        // reflection under Native AOT -- and that alone does NOT help here, which is the part #736
        // gets wrong when it says "these Polecat call sites now work in a native image". Both are
        // GENERIC methods, and Polecat reaches them through its own MakeGenericMethod below. A fix
        // inside a callee cannot help a caller that cannot close the generic to call it.
        //
        // So the AOT path composes the same reflection members jasperfx#942's own fallback uses --
        // ValueTypeInfo.ValueProperty, Ctor and Builder, all public -- rather than waiting for a
        // non-generic overload upstream. One wrapping rule, expressed twice over the same metadata.
        if (!RuntimeFeature.IsDynamicCodeSupported) return StrongTypedIdConvertersByReflection(valueType);

        var closed = typeof(DocumentMapping)
            .GetMethod(nameof(StrongTypedIdConverters), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(valueType.OuterType, valueType.SimpleType);
        return ((Func<object, object>, Func<object, object>))closed.Invoke(null, [valueType])!;
    }

    /// <summary>
    ///     The AOT path's strong-typed id converters (#733), over the same <see cref="ValueTypeInfo" />
    ///     members jasperfx#942's own fallback uses. <c>internal</c> for the same reason as
    ///     <see cref="RawIdAccessorsByReflection" />.
    /// </summary>
    internal static (Func<object, object> unwrapper, Func<object, object> wrapper)
        StrongTypedIdConvertersByReflection(ValueTypeInfo valueType)
    {
        return (
            outer => valueType.ValueProperty.GetValue(outer)!,
            inner => valueType.Ctor != null
                ? valueType.Ctor.Invoke([inner])
                : valueType.Builder!.Invoke(null, [inner])!);
    }

    [RequiresUnreferencedCode("Delegates to ValueTypeInfo.UnWrapper / CreateWrapper.")]
    private static (Func<object, object>, Func<object, object>) StrongTypedIdConverters<TOuter, TInner>(
        ValueTypeInfo valueType)
    {
        var unwrapper = valueType.UnWrapper<TOuter, TInner>();   // Func<TOuter, TInner>
        var wrapper = valueType.CreateWrapper<TOuter, TInner>(); // Func<TInner, TOuter>
        return (
            outer => unwrapper((TOuter)outer)!,
            inner => wrapper((TInner)inner)!);
    }

    public static PropertyInfo? FindIdProperty(Type type)
    {
        // Polecat#135 (jasperfx#335): delegate to the lifted, side-effect-free
        // JasperFx.DocumentIdentity.FindIdMember. We pass Polecat's own valid-id-type
        // predicate (canonical scalars + strong-typed-id wrappers via TryResolveValueTypeId)
        // so strong-typed-id "Id" members are recognized as candidates — the shared helper's
        // default ValidIdTypes set is scalar-only and would skip them. The result is filtered
        // to PropertyInfo to preserve Polecat's property-only contract (both call sites need
        // PropertyInfo for .PropertyType / .SetValue); the shared helper also finds fields,
        // which Polecat does not use.
        return DocumentIdentity.FindIdMember(type, IsValidIdType) as PropertyInfo;
    }

    /// <summary>
    ///     #1179 (marten#6227): when the document does have an <c>Id</c> property Polecat can't use, say why. The usual
    ///     reason is a <c>record</c> class used as the id, most naturally a DCB tag type as a multi-stream
    ///     projection's identity (<c>IdentityFromTag&lt;TTag&gt;()</c>): a tag type may be a class, but a
    ///     strong-typed document identifier has to be a struct.
    /// </summary>
    private static string explainUnusableId(Type documentType)
    {
        var id = documentType.GetProperty("Id", BindingFlags.Public | BindingFlags.Instance);
        if (id == null) return "";

        var idType = Nullable.GetUnderlyingType(id.PropertyType) ?? id.PropertyType;
        if (idType.IsValueType || idType == typeof(string)) return "";

        return $" Its Id property is of type '{idType.FullName}', a class, which Polecat can't use as a document id: " +
               "a strong-typed identifier has to be a struct. Make it a record struct, or use the value it wraps " +
               "(for example Guid) as the id. A DCB tag type may still be a class: a multi-stream projection that " +
               "groups with IdentityFromTag<TTag>() can use the wrapped value as its identity.";
    }

    private static bool IsValidIdType(Type candidate)
    {
        var underlying = Nullable.GetUnderlyingType(candidate) ?? candidate;
        return SupportedIdTypes.Contains(underlying) || TryResolveValueTypeId(underlying) != null;
    }

    /// <summary>
    ///     #243: scans the document type for metadata attributes ([CorrelationIdMetadata], etc.) and
    ///     enables + maps the corresponding metadata columns.
    /// </summary>
    private void DiscoverMetadataAttributes(Type documentType)
    {
        var members = documentType.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Cast<MemberInfo>()
            .Concat(documentType.GetFields(BindingFlags.Public | BindingFlags.Instance));

        foreach (var member in members)
        {
            foreach (var attr in member.GetCustomAttributes<MetadataAttribute>())
            {
                attr.Apply(Metadata, member);
            }
        }
    }

    /// <summary>
    ///     Scans the document type for [Index] and [UniqueIndex] attribute-based indexes
    ///     and auto-registers them.
    /// </summary>
    private void DiscoverIndexAttributes(Type documentType)
    {
        var properties = documentType.GetProperties(BindingFlags.Public | BindingFlags.Instance);

        // Discover [Index] attributes — each property gets its own index
        foreach (var prop in properties)
        {
            var indexAttr = prop.GetCustomAttribute<IndexAttribute>();
            if (indexAttr == null) continue;

            // #510: StoreOptions is assigned before this runs, so an attribute index can be
            // rendered under the real policy immediately rather than re-rendered later.
            var jsonPath = "$." + SerializedNames.For(prop, StoreOptions);
            var index = new DocumentIndex([jsonPath])
            {
                IndexName = indexAttr.IndexName,
                SortOrder = indexAttr.SortOrder,
                Casing = indexAttr.Casing,
                MemberChains = [[prop]]
            };
            if (indexAttr.SqlType != null) index.SqlType = indexAttr.SqlType;
            AddIndex(index);
        }

        // Discover [UniqueIndex] attributes — group by IndexName for composite unique indexes
        var uniqueProps = properties
            .Select(p => new { Property = p, Attr = p.GetCustomAttribute<UniqueIndexAttribute>() })
            .Where(x => x.Attr != null)
            .ToList();

        // Group by IndexName: properties with the same IndexName form a composite unique index
        var groups = uniqueProps.GroupBy(x => x.Attr!.IndexName ?? x.Property.Name);
        foreach (var group in groups)
        {
            var members = group.ToList();
            var firstAttr = members[0].Attr!;
            var jsonPaths = members
                .Select(m => "$." + SerializedNames.For(m.Property, StoreOptions)).ToArray();

            var index = new DocumentIndex(jsonPaths)
            {
                MemberChains = members.Select(m => new[] { (MemberInfo)m.Property }).ToArray(),
                IsUnique = true,
                IndexName = firstAttr.IndexName,
                TenancyScope = firstAttr.TenancyScope,
                Casing = firstAttr.Casing
            };
            if (firstAttr.SqlType != null) index.SqlType = firstAttr.SqlType;
            AddIndex(index);
        }
    }

    /// <summary>
    ///     Attempts to resolve a value type as a strongly typed ID wrapper.
    ///     Returns null if the type isn't a valid wrapper around a supported ID type.
    /// </summary>
    private static ValueTypeInfo? TryResolveValueTypeId(Type idType) => ValueTypes.TryResolve(idType);
}
