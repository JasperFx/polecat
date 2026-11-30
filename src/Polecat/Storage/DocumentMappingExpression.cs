using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using JasperFx.Core.Reflection;
using JasperFx.Events.Vectors;
using Weasel.Core.Partitioning;
using Weasel.SqlServer.Tables.Partitioning;

namespace Polecat.Storage;

/// <summary>
///     Fluent configuration builder for a document type's mapping.
///     Used via StoreOptions.Schema.For&lt;T&gt;().
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: AddSubClassHierarchy uses Assembly.GetTypes() to discover subclasses of T. Document hierarchies are part of the registered surface and AOT consumers must preserve subclass types (JsonSerializerContext / per-type registration) per the AOT publishing guide.")]
public class DocumentMappingExpression<T> : IDocumentTenancyDeclaration
{
    internal readonly Type DocumentType = typeof(T);
    internal readonly List<(Type SubClass, string? Alias)> SubClasses = new();
    internal readonly List<DocumentIndex> Indexes = new();
    internal readonly List<JsonIndex> JsonIndexes = new();
    internal readonly List<VectorIndex> VectorIndexes = new();
    internal readonly List<FullText.FullTextIndex> FullTextIndexes = new();
    internal readonly List<DocumentForeignKey> ForeignKeys = new();
    internal DocumentPartitioning? Partitioning;
    internal readonly Metadata.DocumentMetadataConfig MetadataConfig = new();

    /// <summary>
    ///     #243: configure document metadata columns — enable opt-in columns
    ///     (correlation/causation/last-modified-by/headers) and/or map any stored metadata value
    ///     onto a document member. Mirrors Marten's <c>Schema.For&lt;T&gt;().Metadata(m =&gt; ...)</c>.
    /// </summary>
    public DocumentMappingExpression<T> Metadata(Action<Metadata.MetadataConfig<T>> configure)
    {
        configure(new Metadata.MetadataConfig<T>(MetadataConfig));
        return this;
    }

    /// <summary>
    ///     Make this document type conjoined multi-tenanted: a <c>tenant_id</c> column inside the
    ///     primary key, every read scoped to the session's tenant, and the same id free to exist
    ///     independently in two tenants. Mirrors Marten's <c>Schema.For&lt;T&gt;().MultiTenanted()</c>
    ///     and Fisher's (#682 / jasperfx#898).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Before #682 a document's tenancy was read straight off <c>Events.TenancyStyle</c>, so
    ///         there was no way to say it per type and no way to say it for documents at all without
    ///         also making the event store conjoined. That coupling is kept as the <em>fallback</em> —
    ///         a conjoined event store still makes every document conjoined by default, so no existing
    ///         configuration changes behaviour — and this is the opt-in that overrides it upward.
    ///     </para>
    ///     <para>
    ///         ⚠️ Tenancy decides the shape of the primary key, so turning this on for a type whose
    ///         table already exists is a schema migration, not a setting.
    ///     </para>
    /// </remarks>
    public DocumentMappingExpression<T> MultiTenanted()
    {
        IsMultiTenanted = true;
        return this;
    }

    /// <inheritdoc />
    public bool IsMultiTenanted { get; private set; }

    /// <inheritdoc />
    Type IDocumentTenancyDeclaration.MappedType => DocumentType;

    /// <summary>
    ///     Register a subclass of T for document hierarchy (single-table inheritance).
    ///     Subclass documents are stored in the same table as T with a doc_type discriminator column.
    /// </summary>
    public DocumentMappingExpression<T> AddSubClass<TSubClass>(string? alias = null) where TSubClass : T
    {
        SubClasses.Add((typeof(TSubClass), alias));
        return this;
    }

    /// <summary>
    ///     Register a subclass by type for document hierarchy.
    /// </summary>
    public DocumentMappingExpression<T> AddSubClass(Type subclassType, string? alias = null)
    {
        SubClasses.Add((subclassType, alias));
        return this;
    }

    /// <summary>
    ///     Auto-discover and register all subclasses of T in T's assembly.
    /// </summary>
    public DocumentMappingExpression<T> AddSubClassHierarchy()
    {
        var assembly = typeof(T).Assembly;
        foreach (var type in assembly.GetTypes())
        {
            if (type != typeof(T) && typeof(T).IsAssignableFrom(type) && !type.IsAbstract)
            {
                SubClasses.Add((type, null));
            }
        }
        return this;
    }

    /// <summary>
    ///     Add a computed index on one or more document properties, mirroring Marten's
    ///     <c>Schema.For&lt;T&gt;().Index(...)</c>. Properties are extracted via JSON_VALUE from the
    ///     data column into persisted computed columns. Pass <paramref name="include" /> (a member or
    ///     anonymous type) to carry those members as non-key <c>INCLUDE</c> columns for a covering
    ///     index that avoids key lookups — the type-safe equivalent of setting
    ///     <see cref="DocumentIndex.IncludeColumns" /> inside <paramref name="configure" />.
    /// </summary>
    public DocumentMappingExpression<T> Index(Expression<Func<T, object?>> expression,
        Action<DocumentIndex>? configure = null, Expression<Func<T, object?>>? include = null)
    {
        var index = BuildIndex(expression, include, isUnique: false);
        configure?.Invoke(index);
        Indexes.Add(index);
        return this;
    }

    /// <summary>
    ///     Add a unique index on one or more document properties, mirroring Marten's
    ///     <c>Schema.For&lt;T&gt;().UniqueIndex(...)</c>. Pass <paramref name="include" /> to carry
    ///     extra members as non-key <c>INCLUDE</c> columns (covering index).
    /// </summary>
    public DocumentMappingExpression<T> UniqueIndex(Expression<Func<T, object?>> expression,
        Action<DocumentIndex>? configure = null, Expression<Func<T, object?>>? include = null)
    {
        var index = BuildIndex(expression, include, isUnique: true);
        configure?.Invoke(index);
        Indexes.Add(index);
        return this;
    }

    /// <summary>
    ///     #510: builds the index carrying BOTH the rendered paths and the member chains they came
    ///     from. The paths are rendered here with the CamelCase default because this expression holds
    ///     no <c>StoreOptions</c>; the chains let <c>DocumentIndex.ApplyNamingPolicy</c> re-render
    ///     them once the index is attached to a mapping and the store's policy is in reach.
    /// </summary>
    private static DocumentIndex BuildIndex(Expression<Func<T, object?>> expression,
        Expression<Func<T, object?>>? include, bool isUnique)
    {
        var chains = DocumentIndex.ResolveMemberChains(expression);
        var index = new DocumentIndex(DocumentIndex.ResolveJsonPaths(expression))
        {
            IsUnique = isUnique,
            MemberChains = chains
        };

        if (include != null)
        {
            index.IncludeColumns = DocumentIndex.ResolveJsonPaths(include);
            index.IncludeMemberChains = DocumentIndex.ResolveMemberChains(include);
        }

        return index;
    }

    /// <summary>
    ///     Declare a member of the document as an embedding, stored as a persisted computed
    ///     <c>VECTOR(n)</c> column over the JSON so <c>VectorSearchAsync</c> can order by similarity.
    ///     The API shape is Marten.PgVector's and the types are the store-neutral ones from
    ///     <c>JasperFx.Events.Vectors</c>, so application code reads the same against either store.
    /// </summary>
    /// <remarks>
    ///     The column is computed rather than written, so the write path is untouched and declaring
    ///     one on a type that already has rows makes every one of them searchable with no backfill.
    ///     See <see cref="Storage.VectorIndex" /> for why it uses <c>JSON_QUERY</c> where every other
    ///     computed column here uses <c>JSON_VALUE</c>, and why no index follows it.
    /// </remarks>
    public DocumentMappingExpression<T> VectorIndex(Expression<Func<T, object?>> expression,
        int dimensions, DistanceFunction distance = DistanceFunction.Cosine)
    {
        ArgumentNullException.ThrowIfNull(expression);
        if (dimensions < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(dimensions), dimensions,
                $"'{typeof(T).Name}' needs a positive dimension count for its embedding.");
        }

        // #1164: SQL Server's VECTOR(n) stops at 1998, and finding that out from the column's DDL is
        // finding it out far from the line that chose the embedding model.
        if (dimensions > Storage.VectorIndex.MaxDimensions)
        {
            throw new ArgumentOutOfRangeException(nameof(dimensions), dimensions,
                $"'{typeof(T).Name}' declares a {dimensions}-dimension embedding, but SQL Server's VECTOR(n) "
                + $"type holds at most {Storage.VectorIndex.MaxDimensions} dimensions (Msg 2717 at DDL time). "
                + "Ask the embedding model for fewer dimensions, or store the embedding without a vector index.");
        }

        var chains = DocumentIndex.ResolveMemberChains(expression);
        if (chains.Length != 1)
        {
            throw new ArgumentException(
                "A vector index covers exactly one member — an embedding is a single value, so a "
                + "composite declaration has nothing to mean.", nameof(expression));
        }

        var chain = chains[0];
        var memberType = chain[^1].GetMemberType();
        if (!IsVectorType(memberType))
        {
            throw new InvalidOperationException(
                $"'{typeof(T).Name}.{string.Join(".", chain.Select(x => x.Name))}' is a "
                + $"{memberType?.Name ?? "?"}, which cannot hold an embedding. Declare a vector index "
                + "on a float[] or an equivalent sequence of floats.");
        }

        var index = new VectorIndex(DocumentIndex.MemberChainToJsonPath(chain), chain, dimensions, distance);

        if (VectorIndexes.Any(x => x.MemberName == index.MemberName))
        {
            throw new InvalidOperationException(
                $"'{typeof(T).Name}.{index.MemberName}' already carries a vector index.");
        }

        VectorIndexes.Add(index);
        return this;
    }

    /// <summary>
    ///     Declare one full-text index over one or more members, or over the whole document when no member
    ///     is named, reachable from LINQ through <c>PlainTextSearch</c> and its siblings and ranked by
    ///     <c>FullTextSearchAsync</c>.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Mirrors Marten's <c>FullTextIndex()</c> and <c>FullTextIndex(params Expression&lt;Func&lt;T,
    ///         object?&gt;&gt;[])</c>, minus the <c>regConfig</c> overloads: a PostgreSQL text-search
    ///         configuration has no counterpart against an index Polecat tokenizes itself, and an overload
    ///         that accepted one and ignored it would be worse than its absence.
    ///     </para>
    ///     <para>
    ///         <b>The members of one call are one index (#1163)</b>, as they are in Marten: a document-level
    ///         search (<c>x.PlainTextSearch(...)</c>, <c>FullTextSearchAsync&lt;T&gt;(text)</c>, and the text
    ///         leg of a hybrid search) matches a term in any of them and ranks them as one BM25 score. Each
    ///         member also stays searchable on its own, through <c>x.Body.PlainTextSearch(...)</c>. Two calls
    ///         declare two indexes.
    ///     </para>
    ///     <para>
    ///         A member can be a string, or a collection or object whose strings are all indexed (a
    ///         <c>string[] Tags</c>, say). With no member at all, every string value in the document is
    ///         indexed — never its property names, numbers or booleans.
    ///     </para>
    ///     <para>
    ///         Declaring this on a type that already holds documents backfills them — see
    ///         <see cref="FullText.FullTextIndex" />, where the reason that is not optional is
    ///         written down.
    ///     </para>
    /// </remarks>
    public DocumentMappingExpression<T> FullTextIndex(params Expression<Func<T, object?>>[] expressions)
        => FullTextIndex(FullText.FullTextTokenizer.Literal, expressions);

    /// <summary>
    ///     Declare a full-text index with a chosen tokenizer (#642), e.g.
    ///     <c>FullTextIndex(FullTextTokenizer.Porter, x =&gt; x.Body)</c> so <c>configuring retries</c>
    ///     matches <c>configure retry</c>. The same shape as Fisher's overload. With no member named, the
    ///     index covers the whole document.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The tokenizer is per index, so an identifier-like member can stay
    ///         <see cref="FullText.FullTextTokenizer.Literal" /> while prose stems. Changing an existing
    ///         index's tokenizer re-tokenizes its documents on the next schema migration.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b>A Porter index costs more per write.</b> Stemming runs inside the maintenance
    ///         trigger, one T-SQL function call per term — measured at roughly 160 microseconds a term, so
    ///         about a sixth of a second for a thousand-word document. Searching costs nothing extra.
    ///     </para>
    /// </remarks>
    public DocumentMappingExpression<T> FullTextIndex(FullText.FullTextTokenizer tokenizer,
        params Expression<Func<T, object?>>[] expressions)
    {
        ArgumentNullException.ThrowIfNull(expressions);

        if (expressions.Length == 0)
        {
            // #1163: Marten's FullTextIndex() with no members indexes the whole document.
            AddFullTextGroup(tokenizer, [new FullText.FullTextIndex(FullText.FullTextIndex.WholeDocumentPath, null, tokenizer)]);
            return this;
        }

        var members = new List<FullText.FullTextIndex>();
        foreach (var expression in expressions)
        {
            members.AddRange(FullTextMembersOf(expression, tokenizer, 1.0));
        }

        AddFullTextGroup(tokenizer, members);
        return this;
    }

    /// <summary>
    ///     Declare one full-text index whose members carry weights, so a match in one counts for more than
    ///     a match in another when the index is ranked as a whole (#1163):
    ///     <code>
    ///     opts.Schema.For&lt;Memory&gt;().WeightedFullTextIndex(idx =&gt; idx
    ///         .Weighted(x =&gt; x.Title, 3)
    ///         .Weighted(x =&gt; x.Body)
    ///         .Weighted(x =&gt; x.Tags, 2));
    ///     </code>
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Mirrors Marten's <c>WeightedFullTextIndex</c>, with a number where Marten has PostgreSQL's
    ///         four <c>setweight</c> labels, because Polecat ranks with BM25 rather than <c>ts_rank</c>: a
    ///         member's weight multiplies its term frequencies, which is the per-column weighting SQLite's
    ///         FTS5 applies and Fisher ranks with.
    ///     </para>
    ///     <para>
    ///         The weights are read when a search runs and stored nowhere else, so changing them needs no
    ///         migration. <c>HybridSearchOptions.ColumnWeights</c> replaces them for a single hybrid search.
    ///     </para>
    /// </remarks>
    public DocumentMappingExpression<T> WeightedFullTextIndex(
        Action<WeightedFullTextIndexExpression<T>> configure,
        FullText.FullTextTokenizer tokenizer = FullText.FullTextTokenizer.Literal)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var expression = new WeightedFullTextIndexExpression<T>();
        configure(expression);

        if (expression.Members.Count == 0)
        {
            throw new ArgumentException(
                "A weighted full-text index needs at least one member. Name them with .Weighted(x => x.Member, weight).",
                nameof(configure));
        }

        var members = new List<FullText.FullTextIndex>();
        foreach (var (member, weight) in expression.Members)
        {
            members.AddRange(FullTextMembersOf(member, tokenizer, weight));
        }

        AddFullTextGroup(tokenizer, members);
        return this;
    }

    private static IEnumerable<FullText.FullTextIndex> FullTextMembersOf(Expression<Func<T, object?>> expression,
        FullText.FullTextTokenizer tokenizer, double weight)
    {
        foreach (var chain in DocumentIndex.ResolveMemberChains(expression))
        {
            var memberType = chain[^1].GetMemberType();

            // #1163: a collection or an object is indexed through every string beneath it. A number, a
            // date or a flag has no words to find, and indexing its JSON text would only make the
            // tokenizer's punctuation rules decide what a search for "2026" means.
            if (memberType == null || (memberType != typeof(string) && !HoldsText(memberType)))
            {
                throw new InvalidOperationException(
                    $"'{typeof(T).Name}.{string.Join(".", chain.Select(x => x.Name))}' is a "
                    + $"{memberType?.Name ?? "?"}, which has no text to index. Declare a full-text "
                    + "index on a string member, or on a collection or object holding strings.");
            }

            yield return new FullText.FullTextIndex(DocumentIndex.MemberChainToJsonPath(chain), chain, tokenizer,
                weight, readsLeafText: memberType != typeof(string));
        }
    }

    /// <summary>
    ///     Whether a member serializes as an array or an object, which is what <c>pc_json_text</c> can read
    ///     strings out of: anything but a scalar.
    /// </summary>
    private static bool HoldsText(Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        return !(type.IsPrimitive || type.IsEnum || type == typeof(decimal) || type == typeof(DateTime)
                 || type == typeof(DateTimeOffset) || type == typeof(DateOnly) || type == typeof(TimeOnly)
                 || type == typeof(TimeSpan) || type == typeof(Guid) || type == typeof(Uri));
    }

    private void AddFullTextGroup(FullText.FullTextTokenizer tokenizer, List<FullText.FullTextIndex> members)
    {
        foreach (var index in members)
        {
            if (FullTextIndexes.Any(x => x.MemberName == index.MemberName)
                || members.Count(x => x.MemberName == index.MemberName) > 1)
            {
                throw new InvalidOperationException(
                    $"'{typeof(T).Name}' already carries a full-text index on {index.Describe()}.");
            }
        }

        var group = new FullText.FullTextIndexGroup(members, tokenizer);
        foreach (var index in members)
        {
            index.Group = group;
            FullTextIndexes.Add(index);
        }
    }

    /// <summary>
    ///     Whether a member can hold an embedding. Deliberately generous about the sequence type and
    ///     strict about the element: the column is built from the JSON array, so what matters is that
    ///     the member serializes as an array of numbers.
    /// </summary>
    private static bool IsVectorType(Type? type)
    {
        if (type == null) return false;
        if (type == typeof(float[]) || type == typeof(double[])) return true;
        if (type == typeof(ReadOnlyMemory<float>) || type == typeof(Memory<float>)) return true;

        if (type.IsGenericType)
        {
            var definition = type.GetGenericTypeDefinition();
            var element = type.GetGenericArguments()[0];
            if (element != typeof(float) && element != typeof(double)) return false;

            return definition == typeof(List<>) || definition == typeof(IReadOnlyList<>)
                || definition == typeof(IList<>) || definition == typeof(IEnumerable<>)
                || definition == typeof(ICollection<>) || definition == typeof(IReadOnlyCollection<>);
        }

        return false;
    }

    /// <summary>
    ///     Add a native SQL Server 2025 JSON index (<c>CREATE JSON INDEX</c>) over one or more JSON
    ///     paths in the document. A single JSON index covers all the given paths without per-path computed
    ///     columns, and the optimizer seeks it for <c>JSON_CONTAINS</c> only, which LINQ does not emit, so
    ///     this backs hand-written SQL rather than a <c>Query&lt;T&gt;()</c>. Requires
    ///     <c>UseNativeJsonType = true</c>. See <see cref="JsonIndex" /> for the constraints.
    /// </summary>
    public DocumentMappingExpression<T> JsonIndex(Expression<Func<T, object?>> expression,
        Action<JsonIndex>? configure = null)
    {
        var paths = Storage.JsonIndex.ResolveJsonPaths(expression);
        var index = new JsonIndex(paths)
        {
            MemberChains = Storage.JsonIndex.ResolveMemberChains(expression)
        };
        configure?.Invoke(index);
        JsonIndexes.Add(index);
        return this;
    }

    /// <summary>
    ///     Add a native JSON index over the entire JSON document (no <c>FOR</c> path filter) — the
    ///     SQL Server counterpart to Marten's <c>GinIndexJsonData</c>. Requires
    ///     <c>UseNativeJsonType = true</c>.
    /// </summary>
    public DocumentMappingExpression<T> JsonIndex(Action<JsonIndex>? configure = null)
    {
        var index = new JsonIndex([]);
        configure?.Invoke(index);
        JsonIndexes.Add(index);
        return this;
    }

    /// <summary>
    ///     Add a custom index with explicit configuration.
    /// </summary>
    public DocumentMappingExpression<T> AddIndex(DocumentIndex index)
    {
        Indexes.Add(index);
        return this;
    }

    /// <summary>
    ///     Add a foreign key from a document property to another document type's table.
    /// </summary>
    public DocumentMappingExpression<T> ForeignKey<TReference>(Expression<Func<T, object?>> expression,
        Action<DocumentForeignKey>? configure = null)
    {
        var path = DocumentForeignKey.ResolveJsonPath(expression);
        var fk = new DocumentForeignKey(path, typeof(TReference));
        configure?.Invoke(fk);
        ForeignKeys.Add(fk);
        return this;
    }

    /// <summary>
    ///     Add a foreign key with explicit configuration.
    /// </summary>
    public DocumentMappingExpression<T> AddForeignKey(DocumentForeignKey foreignKey)
    {
        ForeignKeys.Add(foreignKey);
        return this;
    }

    /// <summary>
    ///     Declaratively RANGE-partition this document's table on a member — the SQL Server companion to
    ///     Marten's <c>PartitionOn</c>. The classic use is a date member (e.g. <c>x =&gt; x.BucketEnd</c>)
    ///     partitioned monthly so old data can be pruned by dropping a partition. The boundaries are the
    ///     RANGE RIGHT split points (N boundaries → N+1 partitions); add new boundaries over time and
    ///     Weasel rolls them forward in place via <c>SPLIT RANGE</c>.
    /// </summary>
    /// <remarks>
    ///     Unless the member is the identity, its value is promoted into a real column written on every
    ///     upsert and added to the primary key (SQL Server requires the partition column in the table's
    ///     unique index). Currently supported for single-tenant document tables only.
    /// </remarks>
    public DocumentMappingExpression<T> PartitionByRange<TValue>(
        Expression<Func<T, TValue>> member,
        params TValue[] boundaries)
    {
        var idMemberName = DocumentMapping.FindIdProperty(typeof(T))?.Name ?? "Id";
        Partitioning = DocumentPartitioning.For(member, boundaries, idMemberName);
        return this;
    }

    /// <summary>
    ///     #255: begin a fluent declaration of RANGE partitioning on a member, mirroring Marten's
    ///     <c>PartitionOn(x =&gt; x.Member)</c>. Follow with:
    ///     <list type="bullet">
    ///         <item><see cref="PartitioningExpression{T,TValue}.ByRange" /> — a fixed set of boundaries
    ///         Polecat owns and rolls forward in place as you add to the list;</item>
    ///         <item><see cref="PartitioningExpression{T,TValue}.ByRollingRange(PartitionPeriod,int,int,TimeProvider)" />
    ///         — a rolling time window Polecat provisions ahead of and retires behind the clock, which is
    ///         the supported way to run a time-series table (#386);</item>
    ///         <item><see cref="PartitioningExpression{T,TValue}.ByExternallyManagedRange" /> — Polecat
    ///         provisions the partitioned table once and never touches the partitions again, for when
    ///         something genuinely outside Polecat owns them.</item>
    ///     </list>
    /// </summary>
    public PartitioningExpression<T, TValue> PartitionOn<TValue>(Expression<Func<T, TValue>> member)
    {
        return new PartitioningExpression<T, TValue>(this, member);
    }

    /// <summary>Internal hook used by <see cref="PartitioningExpression{T,TValue}" /> to set the descriptor.</summary>
    internal void SetPartitioning<TValue>(Expression<Func<T, TValue>> member, TValue[] boundaries,
        bool externallyManaged)
    {
        Partitioning = DocumentPartitioning.For(member, boundaries, IdMemberName(), externallyManaged);
    }

    /// <summary>
    ///     #386: internal hook used by <see cref="PartitioningExpression{T,TValue}" /> to set a
    ///     rolling-time-window descriptor. Returns the manager that owns the window.
    /// </summary>
    internal ManagedRangePartitions SetRollingWindow<TValue>(Expression<Func<T, TValue>> member,
        RollingWindowPolicy policy, TimeProvider? timeProvider, ManagedRangePartitions? prebuilt)
    {
        Partitioning = DocumentPartitioning.ForRollingWindow(member, IdMemberName(), policy, timeProvider,
            prebuilt);

        return Partitioning.RollingWindow!;
    }

    private static string IdMemberName() => DocumentMapping.FindIdProperty(typeof(T))?.Name ?? "Id";
}

/// <summary>
///     #255: fluent continuation of <see cref="DocumentMappingExpression{T}.PartitionOn{TValue}" />,
///     mirroring Marten's <c>PartitioningExpression</c>. Choose the range-partitioning strategy.
/// </summary>
public class PartitioningExpression<T, TValue>
{
    private readonly DocumentMappingExpression<T> _parent;
    private readonly Expression<Func<T, TValue>> _member;

    internal PartitioningExpression(DocumentMappingExpression<T> parent, Expression<Func<T, TValue>> member)
    {
        _parent = parent;
        _member = member;
    }

    /// <summary>
    ///     Polecat-managed RANGE partitioning: the boundaries are owned by Polecat and rolled forward
    ///     in place via <c>SPLIT RANGE</c> when you add new ones. N boundaries → N+1 partitions.
    /// </summary>
    public DocumentMappingExpression<T> ByRange(params TValue[] boundaries)
    {
        _parent.SetPartitioning(_member, boundaries, externallyManaged: false);
        return _parent;
    }

    /// <summary>
    ///     #386: RANGE-partition the table over a <em>rolling time window</em> that Polecat itself owns —
    ///     it provisions the periods at the leading edge and retires the aged ones at the trailing edge
    ///     on the same schedule it applies every other schema change. This is the supported way to run a
    ///     time-series document table: retention becomes a partition <c>TRUNCATE</c> + <c>MERGE RANGE</c>
    ///     (an O(1) page deallocation, not a mass <c>DELETE</c>) without giving up Weasel's schema
    ///     ordering and dependency management the way <see cref="ByExternallyManagedRange" /> does.
    ///     <para>
    ///         The partitioned member must be a <c>DateTime</c> or <c>DateTimeOffset</c>, and the whole
    ///         window is computed in UTC. Polecat promotes the member into a real column and adds it to
    ///         the primary key, as SQL Server requires of a partitioned table's unique index.
    ///     </para>
    /// </summary>
    /// <param name="period">The size of a single partition — hour, day, week, month or year.</param>
    /// <param name="periodsAhead">
    ///     How many periods beyond the current one to provision. At least one is strongly recommended so
    ///     rows written at the very end of a period always have a partition waiting for them.
    /// </param>
    /// <param name="periodsBehind">
    ///     How many completed periods to retain. Periods older than this are retired by the retention
    ///     pass, which destroys their rows by design.
    /// </param>
    /// <param name="timeProvider">
    ///     Clock used to resolve "now". Defaults to <see cref="TimeProvider.System" />; supply a fake to
    ///     roll the window forward deterministically in tests.
    /// </param>
    /// <returns>
    ///     The manager that owns the window, so <c>Filegroup</c> can be set or the same instance shared
    ///     with another document type.
    /// </returns>
    /// <seealso href="https://github.com/JasperFx/polecat/issues/386" />
    public ManagedRangePartitions ByRollingRange(PartitionPeriod period, int periodsAhead, int periodsBehind,
        TimeProvider? timeProvider = null)
        => ByRollingRange(new RollingWindowPolicy(period, periodsAhead, periodsBehind), timeProvider);

    /// <summary>
    ///     #386: RANGE-partition the table over the rolling time window described by
    ///     <paramref name="policy" />. See
    ///     <see cref="ByRollingRange(PartitionPeriod,int,int,TimeProvider)" />.
    /// </summary>
    public ManagedRangePartitions ByRollingRange(RollingWindowPolicy policy, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(policy);

        return _parent.SetRollingWindow(_member, policy, timeProvider, prebuilt: null);
    }

    /// <summary>
    ///     #386: RANGE-partition the table over a rolling time window owned by a pre-built
    ///     <see cref="ManagedRangePartitions" />. Pass the <em>same</em> manager instance to several
    ///     document types to roll every one of their tables forward in a single pass. The manager's
    ///     column and SQL data type must match what the partition member resolves to.
    /// </summary>
    public ManagedRangePartitions ByRollingRange(ManagedRangePartitions partitions)
    {
        ArgumentNullException.ThrowIfNull(partitions);

        return _parent.SetRollingWindow(_member, partitions.Policy, timeProvider: null, partitions);
    }

    /// <summary>
    ///     #255: externally-managed RANGE partitioning: Polecat creates the partition function/scheme
    ///     and table once (with the supplied <paramref name="initialBoundaries" />) and then never
    ///     reconciles the partitioning, so whatever owns the partitions can SPLIT new ones and
    ///     SWITCH/DROP old ones at runtime without a later schema apply clobbering them.
    ///     <para>
    ///         Reach for this only when something genuinely outside Polecat owns the partitions. For an
    ///         ordinary time-series retention table prefer
    ///         <see cref="ByRollingRange(PartitionPeriod,int,int,TimeProvider)" />, which keeps the whole
    ///         lifecycle inside Weasel's schema model instead of leaving the application to hand-write
    ///         <c>NEXT USED</c>/<c>SPLIT</c>/<c>MERGE</c> DDL on a schedule forever.
    ///     </para>
    /// </summary>
    public DocumentMappingExpression<T> ByExternallyManagedRange(params TValue[] initialBoundaries)
    {
        _parent.SetPartitioning(_member, initialBoundaries, externallyManaged: true);
        return _parent;
    }
}

/// <summary>
///     The non-generic face of a <see cref="DocumentMappingExpression{T}" />'s tenancy declaration, so
///     that <see cref="StoreOptions.TenancyStyleFor" /> can read it out of
///     <see cref="SchemaConfiguration.Expressions" /> without reflecting over a closed generic (#682).
/// </summary>
internal interface IDocumentTenancyDeclaration
{
    /// <summary>The document type this expression configures.</summary>
    Type MappedType { get; }

    /// <summary>True when <c>MultiTenanted()</c> was called on it.</summary>
    bool IsMultiTenanted { get; }
}

/// <summary>
///     Schema configuration for document types. Accessed via StoreOptions.Schema.
/// </summary>
public class SchemaConfiguration
{
    internal readonly List<object> Expressions = new();

    /// <summary>
    ///     Configure storage for a document type, including hierarchy registration.
    /// </summary>
    public DocumentMappingExpression<T> For<T>()
    {
        var expr = new DocumentMappingExpression<T>();
        Expressions.Add(expr);
        return expr;
    }
}
