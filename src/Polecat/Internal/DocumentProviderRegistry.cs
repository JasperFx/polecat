using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using JasperFx;
using Polecat.Schema.Identity.Sequences;
using Polecat.Storage;

namespace Polecat.Internal;

/// <summary>
///     Thread-safe registry of DocumentProviders, one per document type.
///     Lazily creates mappings and providers on first access.
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2075:DynamicallyAccessedMembers",
    Justification = "Class-level: reads SubClasses/Indexes/ForeignKeys non-public fields off DocumentMappingExpression<T> via reflection. The expression type and fields are preserved by the registration boundary (Schema.For<T>()), where T flows in from caller code that trimming sees.")]
internal class DocumentProviderRegistry
{
    private readonly ConcurrentDictionary<Type, DocumentProvider> _providers = new();
    private readonly StoreOptions _options;
    private SequenceFactory? _sequenceFactory;
    private Storage.ClosedShape.PolecatProviderGraph? _closedShapeGraph;
    private object? _closedShapeGraphLock;

    /// <summary>
    ///     #273 phase E1: the shared-runtime IProviderGraph over this registry — lazily builds
    ///     closed-shape DocumentProvider&lt;T&gt; per document type.
    /// </summary>
    internal Storage.ClosedShape.PolecatProviderGraph ClosedShapeGraph
        // #1219: built once, even when two threads ask first at the same time
        => LazyInitializer.EnsureInitialized(ref _closedShapeGraph, ref _closedShapeGraphLock,
            () => new Storage.ClosedShape.PolecatProviderGraph(this));

    public DocumentProviderRegistry(StoreOptions options)
    {
        _options = options;

        // Pre-populate subclass → parent routing from schema configuration
        foreach (var expr in options.Schema.Expressions)
        {
            var exprType = expr.GetType();
            if (!exprType.IsGenericType) continue;

            var docType = exprType.GetGenericArguments()[0];
            var subClassesField = exprType.GetField("SubClasses", BindingFlags.NonPublic | BindingFlags.Instance);
            if (subClassesField?.GetValue(expr) is not IEnumerable<(Type SubClass, string? Alias)> subClasses) continue;

            foreach (var (subClass, _) in subClasses)
            {
                _subClassToParent.TryAdd(subClass, docType);
            }
        }
    }

    internal void SetSequenceFactory(SequenceFactory sequenceFactory)
    {
        _sequenceFactory = sequenceFactory;
    }

    public DocumentProvider GetProvider<T>() => GetProvider(typeof(T));

    public DocumentProvider GetProvider(Type documentType)
    {
        // Check if this type is a registered subclass — route to parent's provider
        if (_subClassToParent.TryGetValue(documentType, out var parentType))
        {
            return GetProvider(parentType);
        }

        return _providers.GetOrAdd(documentType, type =>
        {
            var mapping = new DocumentMapping(type, _options);

            // Apply schema configuration (sub-class hierarchy registrations)
            ApplySchemaConfiguration(mapping);

            var provider = new DocumentProvider(mapping);

            if (_sequenceFactory != null)
            {
                // #273: the sequence source drives the shared identity generation strategy for every
                // id shape (Guid strategies ignore it; Hi-Lo strategies resolve their sequence from it).
                provider.SequenceSource = _sequenceFactory;

                if (mapping.IsNumericId)
                {
                    var settings = mapping.HiloSettings ?? _options.HiloSequenceDefaults;
                    provider.Sequence = _sequenceFactory.Hilo(type, settings);
                }
            }

            return provider;
        });
    }

    private readonly ConcurrentDictionary<Type, Type> _subClassToParent = new();

    /// <summary>
    ///     The document type whose table stores <paramref name="documentType" />: its hierarchy's root for a
    ///     registered sub-class, otherwise the type itself.
    /// </summary>
    internal Type HierarchyRootFor(Type documentType)
    {
        var type = documentType;
        while (_subClassToParent.TryGetValue(type, out var parent) && parent != type)
        {
            type = parent;
        }

        return type;
    }

    private void ApplySchemaConfiguration(DocumentMapping mapping)
    {
        foreach (var expr in _options.Schema.Expressions)
        {
            var exprType = expr.GetType();
            if (!exprType.IsGenericType) continue;

            var docType = exprType.GetGenericArguments()[0];
            if (docType != mapping.DocumentType) continue;

            // Found the expression for this mapping — apply sub-classes
            var subClassesField = exprType.GetField("SubClasses", BindingFlags.NonPublic | BindingFlags.Instance);
            if (subClassesField?.GetValue(expr) is IEnumerable<(Type SubClass, string? Alias)> subClasses)
            {
                foreach (var (subClass, alias) in subClasses)
                {
                    mapping.AddSubClass(subClass, alias);
                    _subClassToParent.TryAdd(subClass, mapping.DocumentType);
                }
            }

            // Apply indexes
            var indexesField = exprType.GetField("Indexes", BindingFlags.NonPublic | BindingFlags.Instance);
            if (indexesField?.GetValue(expr) is IEnumerable<Storage.DocumentIndex> indexes)
            {
                foreach (var configured in indexes)
                {
                    // #1219: a copy per mapping. The configured index belongs to the shared schema
                    // configuration, and GetOrAdd can run this factory twice for one type at once, so
                    // re-rendering it in place re-keyed one SqlTypeByPath dictionary from two threads
                    // while a mapping already handed out read it.
                    var index = configured.CloneForMapping();

                    // #510: the paths were rendered with the CamelCase default back in
                    // DocumentMappingExpression, which holds no StoreOptions. This is the first point
                    // where the store's serializer policy is reachable, so re-render before the
                    // index is used for DDL or matched by the LINQ translator. A no-op under the
                    // default policy.
                    index.ApplyNamingPolicy(mapping.StoreOptions);
                    mapping.AddIndex(index);
                }
            }

            // Apply JSON indexes
            var jsonIndexesField = exprType.GetField("JsonIndexes", BindingFlags.NonPublic | BindingFlags.Instance);
            if (jsonIndexesField?.GetValue(expr) is IEnumerable<Storage.JsonIndex> jsonIndexes)
            {
                foreach (var jsonIndex in jsonIndexes)
                {
                    // #510: same re-render as the computed-column indexes above.
                    jsonIndex.ApplyNamingPolicy(mapping.StoreOptions);
                    mapping.AddJsonIndex(jsonIndex);
                }
            }

            // Apply vector indexes
            var vectorIndexesField = exprType.GetField("VectorIndexes", BindingFlags.NonPublic | BindingFlags.Instance);
            if (vectorIndexesField?.GetValue(expr) is IEnumerable<Storage.VectorIndex> vectorIndexes)
            {
                foreach (var vectorIndex in vectorIndexes)
                {
                    // #510's rule again: the path was rendered with the CamelCase default in
                    // DocumentMappingExpression, which holds no StoreOptions. A vector column built
                    // from the wrong key is SQL NULL for every row, so the search returns nothing
                    // rather than failing — which is exactly how the equivalent defect presents in
                    // Marten.PgVector (marten#5399).
                    vectorIndex.ApplyNamingPolicy(mapping.StoreOptions);
                    mapping.VectorIndexes.Add(vectorIndex);
                }
            }

            // Apply full-text indexes
            var fullTextField = exprType.GetField("FullTextIndexes", BindingFlags.NonPublic | BindingFlags.Instance);
            if (fullTextField?.GetValue(expr) is IEnumerable<Storage.FullText.FullTextIndex> fullTextIndexes)
            {
                foreach (var fullTextIndex in fullTextIndexes)
                {
                    // #510's rule once more: an index tokenized from the wrong JSON key reads NULL
                    // for every row, so the search answers empty rather than failing.
                    fullTextIndex.ApplyNamingPolicy(mapping.StoreOptions);
                    mapping.FullTextIndexes.Add(fullTextIndex);
                }
            }

            // Apply foreign keys
            var fkField = exprType.GetField("ForeignKeys", BindingFlags.NonPublic | BindingFlags.Instance);
            if (fkField?.GetValue(expr) is IEnumerable<Storage.DocumentForeignKey> foreignKeys)
            {
                foreach (var fk in foreignKeys)
                {
                    // marten#6448: a sub-class's documents live in its hierarchy's table, so a key declared to
                    // a sub-class references that table. Left alone it referenced a pc_doc_{subclass} table of
                    // its own, which nothing is ever stored in (and which nothing created, so the key failed).
                    var root = HierarchyRootFor(fk.ReferenceDocumentType);
                    // #1288 (marten#6449): an identical second declaration is kept once, a differing one refused
                    mapping.AddForeignKey(root == fk.ReferenceDocumentType ? fk : fk.ReferencingType(root));
                }
            }

            // Apply RANGE partitioning
            var partitioningField = exprType.GetField("Partitioning", BindingFlags.NonPublic | BindingFlags.Instance);
            if (partitioningField?.GetValue(expr) is Storage.DocumentPartitioning partitioning)
            {
                mapping.Partitioning = partitioning;
            }

            // #243: apply the fluent .Metadata(...) DSL config over the attribute-derived config.
            var metadataField = exprType.GetField("MetadataConfig", BindingFlags.NonPublic | BindingFlags.Instance);
            if (metadataField?.GetValue(expr) is Storage.Metadata.DocumentMetadataConfig metadataConfig)
            {
                mapping.Metadata.MergeFrom(metadataConfig);

                // #720: a mapped version member declares the concurrency mode, and the DSL's copy only
                // arrives here -- the mapping's constructor has already run and saw whatever the
                // attributes said. Re-resolving is a no-op once a mode is selected, so the constructor's
                // answer (and any marker interface) stands.
                mapping.ResolveMappedConcurrencyMode();
            }
        }
    }

    public IEnumerable<DocumentProvider> AllProviders => _providers.Values;

    /// <summary>
    ///     #935: the mapping of every document type the store knows about when it starts, those configured
    ///     with <c>Schema.For&lt;T&gt;()</c> as well as those already used.
    /// </summary>
    public IEnumerable<Storage.DocumentMapping> ConfiguredMappings()
    {
        foreach (var expr in _options.Schema.Expressions)
        {
            var exprType = expr.GetType();
            if (exprType.IsGenericType) GetProvider(exprType.GetGenericArguments()[0]);
        }

        return _providers.Values.Select(x => x.Mapping).ToArray();
    }

    /// <summary>
    ///     Validates and eagerly registers explicitly RANGE-partitioned document types so their
    ///     partition function/scheme and table are created (and rolled forward via SPLIT RANGE) by
    ///     schema migration at activation time, rather than lazily on the first write. Fails fast when
    ///     partitioning is combined with conjoined tenancy, which is not yet supported.
    /// </summary>
    public void ConfigurePartitionedDocuments()
    {
        foreach (var expr in _options.Schema.Expressions)
        {
            var exprType = expr.GetType();
            if (!exprType.IsGenericType) continue;

            // #335: under the tenant-partitioned-documents policy, EVERY registered document type is
            // partitioned — materialize its provider so the table joins the managed set (created by
            // schema migration, SPLIT by AddPolecatManagedTenantsAsync) at activation time.
            if (_options.Policies.DocumentTenantPartitioningEnabled)
            {
                // #1075: an unpartitioned document can't reference a partitioned one, so say so now
                GetProvider(exprType.GetGenericArguments()[0]).Mapping.AssertForeignKeysFitTenantPartitioning();
            }

            var partitioningField = exprType.GetField("Partitioning", BindingFlags.NonPublic | BindingFlags.Instance);
            if (partitioningField?.GetValue(expr) is not DocumentPartitioning) continue;

            var docType = exprType.GetGenericArguments()[0];

            // #682: per type rather than off Events.TenancyStyle. The fallback makes these agree on a
            // conjoined event store, but a document conjoined on its own
            // (Schema.For<T>().MultiTenanted(), or Policies.AllDocumentsAreMultiTenanted()) has the same
            // one-partition-scheme-per-table problem and used to slip past this guard.
            if (_options.TenancyStyleFor(docType) == TenancyStyle.Conjoined)
            {
                throw new NotSupportedException(
                    "RANGE partitioning of document tables on a caller-chosen member is supported for " +
                    $"single-tenant tables only, but '{docType.Name}' uses conjoined tenancy — a SQL " +
                    "Server table supports only one partition scheme. Conjoined tables can instead be " +
                    "partitioned per tenant via " +
                    "StoreOptions.Policies.PartitionMultiTenantedDocumentsUsingPolecatManagement() (#335).");
            }

            // Materialize the provider so DocumentFeatureSchema yields its (partitioned) table.
            GetProvider(docType);
        }
    }
}
