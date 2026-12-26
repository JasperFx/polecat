using System.Reflection;
using System.Linq.Expressions;
using JasperFx;
using JasperFx.Events.ComplianceTests;
using JasperFx.Events.Documents;
using Microsoft.Data.SqlClient;
using Polecat.Linq;
using JasperFx.Documents;
using Polecat.Storage;
using Polecat.TestUtils;

namespace Polecat.Tests.Compliance;

/// <summary>
///     Polecat's implementation of the cross-store <b>document</b> compliance seam (#443 /
///     jasperfx#647). Unlike the event sourcing fixture, this one is deliberately not generic over a
///     session pair: every member of the document contract is reachable through the shared
///     <see cref="IDocumentSessionFactory" />, so there is nothing for a generic to carry.
/// </summary>
public partial class PolecatDocumentComplianceFixture : DocumentStorageComplianceFixture
{
    private DocumentStore? _store;

    protected override async Task BuildStoreAsync(DocumentComplianceConfig config)
    {
        var schemaName = (config.SchemaName ?? "compliance_documents").ToLowerInvariant();

        // #475 / jasperfx#669: every document suite declares the SAME schema name, which is harmless
        // while they are all document-only -- they configure the same tables the same way. A suite
        // that needs string stream identity is not: its pc_streams.id is nvarchar where a
        // Guid-identity store's is uniqueidentifier. Sharing one schema makes whichever suite
        // migrates second try to retype a primary key under a live foreign key, and Weasel fails
        // with "Could not drop constraint" during fixture init -- every fact red for a reason that
        // has nothing to do with the code under test. Separate schema, no interaction.
        //
        // #479: keyed off the DECLARED identity rather than off "this suite has event types",
        // because it is the identity that changes the column type. The two happen to coincide today.
        if (config.StreamIdentity == JasperFx.Events.StreamIdentity.AsString)
        {
            schemaName += "_events";
        }

        _store?.Dispose();

        var options = new StoreOptions
        {
            ConnectionString = ConnectionSource.ConnectionString,
            AutoCreateSchemaObjects = AutoCreate.All,
            DatabaseSchemaName = schemaName,
            UseNativeJsonType = ConnectionSource.SupportsNativeJson
        };

        // #858: no two writes in a fact share a timestamp
        options.Listeners.Add(ServerClockTickListener.Instance);

        // The diagnostics suite's refusal facts (jasperfx#1077) filter the widget on correlation id, causation
        // id and last modified by, and need a type that does not capture them. That is every type by default
        // (#1134, as in 5.x; the 6.0 alphas captured them on every type, #1032), and this keeps it so whatever
        // the default does next. The suite has no config member to name one, and no suite reads the widget's
        // metadata, so the widget is that type.
        if (config.DocumentTypes.Contains(typeof(ComplianceWidget)))
        {
            options.Schema.For<ComplianceWidget>().Metadata(m =>
            {
                m.CorrelationId.Enabled = false;
                m.CausationId.Enabled = false;
                m.LastModifiedBy.Enabled = false;
            });
        }

        // jasperfx#665 / #472: the strong-typed identity facts key a document by a wrapper, and the
        // suite declares those wrappers separately from the document types because the identity type
        // is the one thing a document type alone does not tell a store.
        //
        // Replayed here for the same reason StoreOptions.RegisterValueType exists at all (#459):
        // Polecat resolves value types on its own, so this is eager validation rather than a
        // requirement -- measured, the three new facts pass with this loop removed. It is still the
        // seam's intent, and it is what a store that does NOT auto-discover would need, so the
        // fixture honors the declared configuration rather than relying on Polecat's discovery.
        foreach (var valueType in config.ValueTypes)
        {
            options.RegisterValueType(valueType);
        }

        // #479 / jasperfx#672: the stream identity the suite DECLARES, replacing the inference this
        // fixture used to make.
        //
        // The gap the old comment here called out is closed. A suite that appends by stream key --
        // DocumentSessionEventsCompliance does throughout -- had no way to say so, so this fixture
        // had to work it out from "the config named event types, and the only suite that does keys
        // its streams by string". That is a guess about another repository's source: correct on the
        // day it was written, silently wrong the moment a document suite named an event type without
        // wanting string identity. It also failed loudly and misleadingly when it was missing, since
        // Polecat refuses a string-keyed StartStream under AsGuid with
        // ExistingStreamIdCollisionException, an error naming a stream collision rather than the
        // identity mismatch that caused it.
        //
        // Nullable and null by default, meaning "leave the store on its own default", so this is
        // inert for every document-only suite and no existing behavior changes.
        if (config.StreamIdentity.HasValue)
        {
            options.Events.StreamIdentity = config.StreamIdentity.Value;
        }

        // Event types stay registered from the config: a suite appending through the session's Events
        // accessor needs its types known before the store is built, or the append writes an event
        // whose type name only resolves by assembly scanning and the read back is at the mercy of
        // what happens to be loaded. Empty for the document-only suites.
        foreach (var eventType in config.EventTypes)
        {
            options.Events.AddEventType(eventType);
        }

        // #485 / jasperfx#679: the post-commit listeners the suite registered, replayed onto the
        // store's own collection. The one config member that is not a Type, because a listener is
        // registered as an INSTANCE and the suite has to hold the very instance it registered in
        // order to read back what the store handed it.
        //
        // No adapter here, which is the point: Polecat's StoreOptions.CommitListeners takes
        // IDocumentCommitListener directly rather than making every consumer wrap one in an
        // IDocumentSessionListener. If this loop is dropped, DocumentCommitListenerCompliance does
        // not skip -- every fact in it fails, because a listener that was never registered and a
        // store that never invokes listeners are the same observable failure.
        foreach (var listener in config.CommitListeners)
        {
            options.CommitListeners.Add(listener);
        }

        // #706 / jasperfx#870: soft deletes and hierarchies, declared by the suite because the
        // diagnostics contract defines what each means and neither can be inferred from a document
        // type alone. Replayed onto the store's own configuration rather than emulated, so the facts
        // exercise Polecat's real soft-delete and sub-class behaviour.
        // Both of Polecat's declaration surfaces are generic in the document type, and the suite hands
        // these over as runtime Types, so the generic methods are closed here. Deliberately the real
        // fluent APIs rather than a fixture-only shortcut: the point of the facts is that Polecat's own
        // soft-delete and sub-class behaviour satisfies the contract.
        // #706: DECLARE every document type the suite names, not just create its table. Polecat maps a
        // document type lazily on first use, so a type that had only had its storage ensured was
        // absent from DocumentTypesAsync -- which is the fresh-boot state a console actually sees, and
        // the reason MaterializeMappings forces materialization at all. Declaring is the faithful
        // replay of "this store has these document types".
        var schemaForDeclaration = options.Schema.GetType().GetMethod(nameof(options.Schema.For))!;
        foreach (var documentType in config.DocumentTypes)
        {
            schemaForDeclaration.MakeGenericMethod(documentType).Invoke(options.Schema, []);
        }

        var forDocument = typeof(StorePolicies).GetMethod(nameof(StorePolicies.ForDocument))!;
        foreach (var softDeleted in config.SoftDeletedDocuments)
        {
            forDocument.MakeGenericMethod(softDeleted)
                .Invoke(options.Policies, [new Action<DocumentPolicy>(p => p.SoftDeleted = true)]);
        }

        var schemaFor = options.Schema.GetType().GetMethod(nameof(options.Schema.For))!;
        foreach (var declaration in config.SubClasses)
        {
            var expression = schemaFor.MakeGenericMethod(declaration.Root).Invoke(options.Schema, [])!;
            expression.GetType()
                .GetMethod(nameof(DocumentMappingExpression<object>.AddSubClass),
                    [typeof(Type), typeof(string)])!
                .Invoke(expression, [declaration.SubClass, null]);
        }

        // jasperfx#943 / #720: a document can name its concurrency version through the store's own
        // metadata mapping rather than through IVersioned, and that is a SEPARATE code path in every
        // store offering both -- found broken four times independently (fisher#245, marten#5372,
        // polecat#592, polecat#720). Replayed through the real DSL rather than by setting
        // DocumentMetadataConfig.Member directly: a fact that configured the store by a route no user
        // takes would pin the wrong path.
        var mapVersion = typeof(PolecatDocumentComplianceFixture)
            .GetMethod(nameof(MapVersionMember), BindingFlags.NonPublic | BindingFlags.Static)!;
        foreach (var mapped in config.MappedVersionMembers)
        {
            mapVersion.MakeGenericMethod(mapped.DocumentType)
                .Invoke(null, [options, mapped.MemberName]);
        }

        // #592 / jasperfx#819: the Guid optimistic-concurrency declaration, replayed as a CHECK
        // rather than as a setting.
        //
        // The suite declares it twice -- ComplianceShipment implements IVersioned AND the config
        // calls UseOptimisticConcurrency<T>() -- because the stores disagree about whether the
        // marker is itself the opt-in or merely supplies the member to guard on. On Polecat the
        // marker IS the opt-in: DocumentMapping.UseOptimisticConcurrency is get-only and set from
        // IVersioned during construction, and there is no fluent DSL to turn it on separately. So
        // there is nothing here to replay onto the store.
        //
        // Asserting instead of no-oping, deliberately. A silent no-op reads identically whether the
        // marker still drives the guard or someone made it opt-in and every fact in the suite went
        // red for a reason a fixture could have named. This fails at build time with the type in the
        // message.
        // ⚠️ The check itself moved BELOW the store construction -- see AssertConcurrencyIsOn.

        // jasperfx#842 / #843: the vector and full-text indexes DocumentSearchCompliance declares.
        //
        // ⚠️ Neither is optional and neither degrades gracefully. A vector search reads a DECLARED
        // index -- on Polecat the declaration is what creates the persisted computed VECTOR(n)
        // column the ORDER BY reads -- so a fixture that flipped SupportsVectorSearch and dropped
        // this fails every fact in the suite rather than skipping them. Same for the full-text
        // index and the text leg of a hybrid search.
        //
        // Through Schema.For<T>() by reflection rather than onto a DocumentMapping directly, and
        // that is the point rather than a shortcut around a missing non-generic route: the
        // declarations only reach a mapping through DocumentProviderRegistry, which reads them off
        // the expression objects Schema.For<T>() parks in SchemaConfiguration.Expressions. A mapping
        // built here would be a different object from the one the store ends up using. The generic
        // dance is what the shared declaration costs for carrying a member NAME -- it holds a Type,
        // so it has no type parameter to write a lambda against.
        //
        // ⚠️ Skipped entirely on a server without the VECTOR type. The declaration is not inert there:
        // it is what makes the ensurer emit a computed VECTOR(n) column, so declaring it would fail
        // the SCHEMA MIGRATION for every suite sharing this fixture, not just the search facts.
        if (ConnectionSource.SupportsVector)
        {
            DeclareSearchIndexes(options, config);
        }

        DeclarePlainIndexes(options, config);

        // Wave 19 / #682 / jasperfx#898: the document types the suite asked to be sliced by tenant
        // within one database.
        //
        // Replayed PER TYPE through Schema.For<T>().MultiTenanted(), which is the API #682 added for
        // exactly this: before it, a document's tenancy came off Events.TenancyStyle store-wide, so
        // there was no way to say it per type and no way to say it for documents at all without also
        // making the event store conjoined. The suite's list is per-type on purpose -- its sharpest
        // fact is that a shared id lands in two rows rather than one, which needs a conjoined document
        // to sit beside a single-tenanted one in some store somewhere -- and a store-wide flag would
        // have satisfied this particular suite while leaving that untestable.
        //
        // ⚠️ Not optional, and it does not degrade into skipping: DocumentConjoinedTenancyCompliance
        // gates on SupportsConjoinedDocuments, so a fixture that flips the gate and drops this loop
        // fails every fact for a wiring reason -- and the ISOLATION facts fail rather than pass, since
        // a single-tenanted store folds both tenants' writes into one row.
        foreach (var documentType in config.ConjoinedDocuments)
        {
            Invoke(options, documentType, "MultiTenanted", []);
        }

        // #1250 / jasperfx#1488: mapped metadata members, created timestamps and document foreign keys, see
        // PolecatDocumentComplianceFixture.Jfx335.cs
        ReplayJfx335Declarations(options, config);

        _store = new DocumentStore(options);

        AssertConcurrencyIsOn(config);

        // Polecat applies schema changes explicitly rather than lazily, and the suite's very first
        // act may be a read against a table nothing has written yet. #1184: retried once on SQL Server
        // 2022's framing error.
        await _store.Database.ApplyAllConfiguredChangesForSetUpAsync();

        // Every document type the suite declares gets its table up front, so a query-first test does
        // not race table creation.
        foreach (var documentType in config.DocumentTypes)
        {
            await _store.Database.EnsureStorageExistsAsync(documentType, CancellationToken.None);
        }
    }

    /// <summary>
    ///     <see cref="IDocumentStore" /> implements <see cref="IDocumentSessionFactory" /> directly —
    ///     there is no adapter here, which is the point of #443.
    /// </summary>
    /// <summary>
    ///     #559 / jasperfx#785: Polecat implements numeric revisions — a document implementing
    ///     <see cref="IRevisioned" /> gets <c>ConcurrencyMode.Numeric</c> on its mapping, and since
    ///     #559 the strictly-greater guard the suite pins.
    /// </summary>
    public override bool SupportsNumericRevisions => true;

    /// <summary>
    ///     #1239 (jasperfx#1453). Documents keyed by a <c>DateOnly</c>, raw or wrapped, in a <c>date</c> id column. The
    ///     id is always assigned, and its text is <c>DocumentIdentity.FormatId</c>'s <c>yyyy-MM-dd</c>.
    /// </summary>
    public override bool SupportsDateOnlyIds => true;

    /// <summary>
    ///     Port of marten#6351 (jasperfx#1460). <c>IBinaryDocument</c>: the payload in the <c>binary_data varbinary(max)</c>
    ///     column, out of the JSON, back on every load.
    /// </summary>
    public override bool SupportsBinaryDocuments => true;

    /// <summary>
    ///     #592 / jasperfx#819: Polecat implements Guid optimistic concurrency — a document
    ///     implementing <see cref="IVersioned" /> gets <c>ConcurrencyMode.Optimistic</c> on its
    ///     mapping, a <c>guid_version</c> column, and a guarded MERGE.
    /// </summary>
    public override bool SupportsOptimisticConcurrency => true;

    /// <summary>
    ///     #633 / jasperfx#842: Polecat implements
    ///     <see cref="JasperFx.Events.Vectors.IDocumentSearchOperations" />, reached through
    ///     <see cref="IDocumentReadOperations.Search" />.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>Gated on the SERVER rather than hard-coded true, because the CI matrix runs a lane
    ///         where this capability does not exist.</b> The <c>VECTOR</c> type arrived in SQL Server
    ///         2025; the `edge` lane is Azure SQL Edge and has neither it nor the native <c>json</c>
    ///         type. Flipped unconditionally, all eleven facts fail there during fixture setup rather
    ///         than at the assertion -- <c>ApplyAllConfiguredChangesToDatabaseAsync</c> is what raises
    ///         "Type VECTOR is not a defined system type", so the error is about DDL and names neither
    ///         the lane nor the capability.
    ///     </para>
    ///     <para>
    ///         A capability flag reading false is exactly the right answer for a server that cannot do
    ///         the thing: the suite SKIPS, which is a true statement about that lane, where a failure
    ///         would be a false one about Polecat.
    ///     </para>
    ///     <para>
    ///         Polecat's vector search is an EXACT scan over the persisted computed <c>VECTOR(n)</c>
    ///         column rather than an approximate index, so the filter facts jasperfx#843 warns
    ///         approximate stores about cost nothing here: there is no candidate bound for a filtered
    ///         row to fall outside of. Passing those says nothing about a store where they are hard.
    ///     </para>
    /// </remarks>
    public override bool SupportsVectorSearch => ConnectionSource.SupportsVector;

    /// <summary>
    ///     Hybrid search — the full-text leg and the vector leg fused by reciprocal rank fusion.
    /// </summary>
    /// <remarks>
    ///     Gated on the same detection as <see cref="SupportsVectorSearch" /> and not on the full-text
    ///     half, which needs nothing from the server: Polecat tokenizes its own full-text index rather
    ///     than using SQL Server's full-text engine. A fused search still needs both legs, so the
    ///     vector half is what decides this.
    /// </remarks>
    public override bool SupportsHybridSearch => ConnectionSource.SupportsVector;

    /// <summary>
    ///     Wave 19 / #682 / jasperfx#898: Polecat slices documents by tenant within one database — a
    ///     <c>tenant_id</c> column inside the primary key, the tenant folded into every read by
    ///     <c>PolecatLinqQueryProvider</c> and the keyed load path — and since #682 that is declarable
    ///     per document type rather than inherited store-wide from <c>Events.TenancyStyle</c>.
    /// </summary>
    public override bool SupportsConjoinedDocuments => true;

    // ── #706 / #708: the document diagnostics contract (jasperfx#870, jasperfx#928) ──────────────

    public override bool SupportsDocumentDiagnostics => true;

    public override IDocumentStoreDiagnostics DocumentDiagnostics
        => (IDocumentStoreDiagnostics)RequireStore();

    public override bool SupportsDocumentDiagnosticWrites => true;

    public override IDocumentStoreDiagnosticsWriter DocumentDiagnosticsWriter
        => new PolecatDocumentDiagnosticsWriter(RequireStore());

    /// <summary>
    ///     #592 / jasperfx#819: the Guid optimistic-concurrency declaration, replayed as a CHECK
    ///     rather than as a setting, because Polecat has no switch to replay onto — the version
    ///     member <em>is</em> the declaration.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Asserting instead of no-oping, deliberately. A silent no-op reads identically whether
    ///         the declaration still drives the guard or someone made it opt-in and every fact in the
    ///         suite went red for a reason a fixture could have named. This fails at build time with
    ///         the type in the message.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b>It asks the STORE's provider, and jasperfx#943 is why.</b> This used to construct
    ///         <c>new DocumentMapping(type, options)</c> inline — which worked for as long as every
    ///         declared type carried <see cref="IVersioned" />, because the marker is read in the
    ///         constructor. jasperfx#943 added <c>CompliancePallet</c>, whose version is named by the
    ///         FLUENT DSL instead, and the fluent declarations are merged onto a mapping by
    ///         <c>DocumentProviderRegistry</c> — which then re-runs
    ///         <c>ResolveMappedConcurrencyMode</c>. A mapping built here has not seen that merge, so
    ///         the flag read false and all ten facts in the suite failed at setup with 0ms.
    ///     </para>
    ///     <para>
    ///         The fixture already knew this: the search-index replay a few lines up says "a mapping
    ///         built here would be a different object from the one the store ends up using". Same
    ///         lesson, and this is the place that was still getting it wrong.
    ///     </para>
    /// </remarks>
    private void AssertConcurrencyIsOn(DocumentComplianceConfig config)
    {
        foreach (var type in config.OptimisticConcurrencyTypes)
        {
            var mapping = RequireStore().Options.Providers!.GetProvider(type).Mapping;
            if (mapping.UseOptimisticConcurrency) continue;

            throw new InvalidOperationException(
                $"The compliance configuration declared Guid optimistic concurrency for {type.FullName}, "
                + "and the mapping the STORE uses did not turn it on. Polecat derives the guard from the "
                + "version member — IVersioned, [VersionMetadata], or Metadata(m => m.Version.MapTo(...)) "
                + "— so either the type declares none of those, or that derivation has changed and this "
                + "fixture needs a real opt-in to replay. See #592, #720 and jasperfx#943.");
        }
    }

    /// <summary>
    ///     jasperfx#943's seam gives a member NAME; <c>Metadata(m =&gt; m.Version.MapTo(...))</c> wants
    ///     an expression. This builds <c>x =&gt; (object?)x.&lt;name&gt;</c> so the replay goes through
    ///     the DSL a user would write.
    /// </summary>
    private static void MapVersionMember<T>(StoreOptions options, string memberName) where T : notnull
    {
        var parameter = Expression.Parameter(typeof(T), "x");
        var body = Expression.Convert(Expression.PropertyOrField(parameter, memberName), typeof(object));
        var lambda = Expression.Lambda<Func<T, object?>>(body, parameter);

        options.Schema.For<T>().Metadata(m => m.Version.MapTo(lambda));
    }

    /// <summary>
    ///     jasperfx#943: Polecat honours a mapped concurrency member as of #720 — before that, the
    ///     guard was fed from the session's own version tracker, so a document loaded in one session
    ///     and stored through another was refused every time, on an unmodified row.
    /// </summary>
    /// <remarks>
    ///     ⚠️ Flipped to true in the same change that took the package carrying these facts. A gate
    ///     left false while the feature exists is the shape CLAUDE.md warns about: "false" then means
    ///     neither "not built yet" nor a deliberate divergence, just that nobody noticed the suite had
    ///     grown a claim Polecat already satisfies.
    /// </remarks>
    public override bool SupportsMappedConcurrencyMember => true;

    public override bool SupportsSoftDeletedDocuments => true;

    public override bool SupportsDocumentHierarchies => true;

    /// <summary>
    ///     #708 / jasperfx#928: an explicit all-tenants scope. True because this fixture's store is
    ///     conjoined and single-database, where AllTenants simply drops the tenant predicate.
    /// </summary>
    public override bool SupportsDocumentDiagnosticAllTenants => true;

    /// <summary>
    ///     jasperfx#869: Where / OrderBy are composed onto <c>Query&lt;T&gt;()</c> and translated by
    ///     Polecat's own LINQ provider, then appended to the diagnostics statement beside its tenant,
    ///     soft-delete, hierarchy, id and metadata conditions — see
    ///     <c>DocumentStore.QueryWithCriteriaAsync</c>. A shape the provider cannot translate, or would
    ///     translate wrongly (<c>DocumentStore.CriteriaPolicy</c>), is still refused.
    /// </summary>
    public override bool SupportsDocumentDiagnosticCriteria => true;

    /// <summary>
    ///     #813 / jasperfx#1058 — <c>OrderByMetadata</c> leads the ORDER BY (after the tenant under
    ///     AllTenants), then any <c>OrderBy</c>, then the id. <c>Created</c> is refused for a type that
    ///     does not track it; <c>Version</c> is always the numeric column, so it is never refused.
    /// </summary>
    public override bool SupportsDocumentMetadataOrdering => true;

    /// <summary>
    ///     #813 / jasperfx#1059 — <see cref="PolecatDocumentDiagnosticsWriter.UndeleteDocumentAsync" />
    ///     queues the same operation <c>UndoDeleteWhere</c> does, by id, and moves the version on.
    /// </summary>
    public override bool SupportsDocumentUndelete => true;

    /// <summary>
    ///     jasperfx#1070 — <c>DocumentTypesAsync</c> fills <c>DocumentTypeRef.IsSoftDeleted</c> from the
    ///     root mapping's <c>DeleteStyle</c>; a sub-class reports its root's.
    /// </summary>
    public override bool ReportsDocumentDeleteStyle => true;

    /// <summary>
    ///     jasperfx#1071 — <see cref="PolecatDocumentDiagnosticsWriter.PreviewDocumentJsonAsync" /> runs
    ///     the save's own deserialize-and-id-check step, then the serializer call the upsert makes.
    /// </summary>
    public override bool SupportsDocumentWritePreview => true;

    /// <summary>
    ///     jasperfx#1077 — a CorrelationId / CausationId / LastModifiedBy filter on a type whose mapping does not
    ///     capture the column is refused through the shared <c>AssertMetadataFiltersAreCaptured</c>, with the
    ///     queried type's ROOT mapping's flags. It used to be dropped, returning the unfiltered page.
    /// </summary>
    public override bool RefusesUncapturedMetadataFilters => true;

    /// <summary>
    ///     jasperfx#1078 — <c>ExplainDocumentQueryAsync</c> executes the page statement <c>QueryDocumentsAsync</c>
    ///     builds under <c>SET STATISTICS XML ON</c> inside a rolled-back transaction and reads the actual
    ///     showplan (Engine "SqlServer", IsActual).
    /// </summary>
    public override bool SupportsDocumentQueryExplain => true;

    /// <summary>
    ///     jasperfx#1319 (#1162) — <c>DescribeIndexUsageAsync</c> reads <c>sys.indexes</c> with
    ///     <c>sys.dm_db_index_usage_stats</c> and <c>sys.dm_db_partition_stats</c>, its window from
    ///     <c>sys.dm_os_sys_info</c>, and lists the indexes without counts when the login may not read them.
    /// </summary>
    public override bool SupportsDocumentIndexUsage => true;

    // ── #813 / jasperfx#785: SoftDeleteCompliance + DocumentMetadataCompliance ────────────────────

    public override bool SupportsSoftDeleteOperators => true;

    /// <inheritdoc />
    /// <remarks>
    ///     Polecat's own markers from <see cref="Polecat.Linq.SoftDeletes.SoftDeletedExtensions" />, in one
    ///     call over <c>Query&lt;T&gt;()</c>. No filtering here: the parser is what is under test,
    ///     including its refusal of a marker against a type that is not soft-deleted (#558).
    /// </remarks>
    public override Task<IReadOnlyList<T>> QuerySoftDeletedAsync<T>(IDocumentReadOperations session,
        SoftDeleteFilter filter, CancellationToken token)
    {
        var query = session.Query<T>();
        var filtered = filter.Operator switch
        {
            SoftDeleteOperator.MaybeDeleted => Polecat.Linq.SoftDeletes.SoftDeletedExtensions.MaybeDeleted(query),
            SoftDeleteOperator.IsDeleted => Polecat.Linq.SoftDeletes.SoftDeletedExtensions.IsDeleted(query),
            SoftDeleteOperator.DeletedSince =>
                Polecat.Linq.SoftDeletes.SoftDeletedExtensions.DeletedSince(query, filter.At!.Value),
            SoftDeleteOperator.DeletedBefore =>
                Polecat.Linq.SoftDeletes.SoftDeletedExtensions.DeletedBefore(query, filter.At!.Value),
            _ => throw new ArgumentOutOfRangeException(nameof(filter), filter.Operator, null)
        };

        return MaterializeAsync(filtered, token);
    }

    public override void UndoDeleteWhere<T>(IDocumentSessionOperations session, Expression<Func<T, bool>> predicate)
        => PolecatSession(session).UndoDeleteWhere(predicate);

    public override void HardDeleteWhere<T>(IDocumentSessionOperations session, Expression<Func<T, bool>> predicate)
        => PolecatSession(session).HardDeleteWhere(predicate);

    /// <summary>
    ///     Neither operation is on the shared session contract (jasperfx#647), so the session the
    ///     suite holds is Polecat's own, reached by a cast that names what went wrong if it is not.
    /// </summary>
    private static IDocumentSession PolecatSession(IDocumentSessionOperations session)
        => session as IDocumentSession ?? throw new InvalidOperationException(
            $"Expected a Polecat IDocumentSession, got {session.GetType().FullName}.");

    /// <summary>
    ///     The session copies its correlation id, causation id and user name onto an <c>ITracked</c>
    ///     document as it is stored (<c>DocumentSessionBase.SyncMetadata</c>), and Polecat's sessions
    ///     implement <c>IMetadataContext</c>, so the fixture's default <c>SetSessionMetadata</c> applies.
    /// </summary>
    public override bool SupportsTrackedDocuments => true;

    /// <summary>
    ///     Polecat spells the escapes as operators on the queryable —
    ///     <c>Query&lt;T&gt;().AnyTenant()</c> and <c>.TenantIsOneOf(...)</c> in
    ///     <see cref="LinqExtensions" /> — recognized by the LINQ parser as markers rather than
    ///     translated as predicates. Fisher's shape, not Marten's element predicate, which is precisely
    ///     why the suite reaches them through a fixture seam.
    /// </summary>
    public override bool SupportsCrossTenantQueries => true;

    /// <summary>
    ///     #1265 (marten#6367, jasperfx#1202): a Polecat session forwards JasperFx's store-agnostic
    ///     <c>IDocumentWriteOperations.ForTenant(string)</c> to its own <c>ForTenant</c>, so the tenant-scoped write
    ///     facts run.
    /// </summary>
    public override bool SupportsTenantScopedWrites => true;

    /// <inheritdoc />
    /// <remarks>
    ///     Materialized here rather than handed back as a queryable, matching the seam's contract: what
    ///     is under test is the tenant scope the escape lifts, not Polecat's operator set.
    /// </remarks>
    public override Task<IReadOnlyList<T>> QueryAllTenantsAsync<T>(
        IDocumentReadOperations session, CancellationToken token)
        => MaterializeAsync(session.Query<T>().AnyTenant(), token);

    /// <inheritdoc />
    /// <inheritdoc cref="QueryAllTenantsAsync{T}" path="/remarks" />
    public override Task<IReadOnlyList<T>> QueryTenantsAsync<T>(
        IDocumentReadOperations session, string[] tenantIds, CancellationToken token)
        => MaterializeAsync(session.Query<T>().TenantIsOneOf(tenantIds), token);

    /// <summary>
    ///     Run one of the escape queries and hand back the rows.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Both escapes are extensions on <see cref="IQueryable{T}" /> that hand back one, and they
    ///         preserve the concrete queryable — they rewrite the expression tree through Polecat's own
    ///         provider — so the async terminator resolves against a real Polecat query rather than
    ///         falling back to client-side evaluation.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b>The terminator is named through its declaring class, not as an extension method.</b>
    ///         <see cref="PolecatQueryableExtensions.ToListAsync{T}" /> and the shared
    ///         <c>DocumentQueryableExtensions.ToListAsync&lt;T&gt;</c> have identical signatures over
    ///         <c>IQueryable&lt;T&gt;</c>, and both namespaces are in scope in this file, so the
    ///         extension-method spelling is CS0121-ambiguous. The static call is the fix that does not
    ///         depend on which usings happen to be present.
    ///     </para>
    /// </remarks>
    private static async Task<IReadOnlyList<T>> MaterializeAsync<T>(IQueryable<T> queryable, CancellationToken token)
        => await PolecatQueryableExtensions.ToListAsync(queryable, token);

    public override IDocumentSessionFactory Sessions => RequireStore();

    /// <summary>
    ///     The configured store, or a clear failure. The diagnostics members below read it too, and a
    ///     null-reference out of a fixture property is a far worse first symptom than this.
    /// </summary>
    private DocumentStore RequireStore() =>
        _store ?? throw new InvalidOperationException("The store has not been configured yet.");

    public override async Task CleanDocumentDataAsync()
    {
        if (_store is null) return;

        await _store.Advanced.Clean.DeleteAllDocumentsAsync();
    }

    public override ValueTask DisposeAsync()
    {
        _store?.Dispose();
        _store = null;
        return default;
    }

    /// <summary>
    ///     Replay the suite's declared vector and full-text indexes onto the store's own fluent
    ///     configuration.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The shared declarations carry a <see cref="Type" /> and a member NAME, because a record
    ///         has no type parameter to write <c>x =&gt; x.Embedding</c> against. Polecat's DSL takes
    ///         the lambda, so the name is turned back into one here and the call is made through
    ///         <c>Schema.For&lt;T&gt;()</c> by reflection.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b>The metric travels with the declaration.</b> An index built for one distance does
    ///         not answer another one well, and a fixture that dropped
    ///         <see cref="VectorIndexDeclaration.Distance" /> would be declaring something other than
    ///         what the suite asked for.
    ///     </para>
    /// </remarks>
    /// <summary>
    ///     jasperfx#1319 (#1162): plain computed indexes, for DocumentIndexUsageCompliance to find in what
    ///     DescribeIndexUsageAsync reports. Index(expr, configure, include) -- three arguments, the last two null.
    /// </summary>
    /// <remarks>
    ///     ⚠️ Its own step, replayed on every server. It first lived inside <see cref="DeclareSearchIndexes" />,
    ///     which only runs where SQL Server has the VECTOR type, so on the SQL Server 2022 (edge) leg the declared
    ///     indexes were never created and the suite found none.
    /// </remarks>
    private static void DeclarePlainIndexes(StoreOptions options, DocumentComplianceConfig config)
    {
        foreach (var declaration in config.Indexes)
        {
            var expression = ExpressionFor(declaration.DocumentType, declaration.MemberName);
            Invoke(options, declaration.DocumentType, declaration.IsUnique ? "UniqueIndex" : "Index",
                [expression, null, null]);
        }
    }

    private static void DeclareSearchIndexes(StoreOptions options, DocumentComplianceConfig config)
    {

        foreach (var declaration in config.VectorIndexes)
        {
            var expression = ExpressionFor(declaration.DocumentType, declaration.MemberName);

            Invoke(options, declaration.DocumentType, "VectorIndex",
                [expression, declaration.Dimensions, declaration.Distance]);
        }

        foreach (var declaration in config.FullTextIndexes)
        {
            // The DSL is params Expression<Func<T, object?>>[], so the array is ONE argument.
            var expressions = Array.CreateInstance(
                typeof(Expression<>).MakeGenericType(
                    typeof(Func<,>).MakeGenericType(declaration.DocumentType, typeof(object))),
                declaration.MemberNames.Length);

            for (var i = 0; i < declaration.MemberNames.Length; i++)
            {
                expressions.SetValue(
                    ExpressionFor(declaration.DocumentType, declaration.MemberNames[i]), i);
            }

            Invoke(options, declaration.DocumentType, "FullTextIndex", [expressions]);
        }
    }

    private static void Invoke(StoreOptions options, Type documentType, string method, object?[] arguments)
    {
        var expression = typeof(SchemaConfiguration)
            .GetMethod(nameof(SchemaConfiguration.For))!
            .MakeGenericMethod(documentType)
            .Invoke(options.Schema, null)!;

        // By name AND arity rather than by name alone: #642 added FullTextIndex(FullTextTokenizer, params ...)
        // beside FullTextIndex(params ...), and GetMethod(name) then throws AmbiguousMatchException.
        expression.GetType().GetMethods()
            .Single(x => x.Name == method && x.GetParameters().Length == arguments.Length)
            .Invoke(expression, arguments);
    }

    /// <summary>
    ///     <c>x =&gt; (object)x.Member</c>, built from a member name.
    /// </summary>
    private static LambdaExpression ExpressionFor(Type documentType, string memberName)
    {
        var parameter = Expression.Parameter(documentType, "x");

        // Convert to object because the DSL's parameter is Expression<Func<T, object?>> — a value
        // type member would not otherwise be assignable, and the store's member resolution unwraps
        // the conversion.
        var body = Expression.Convert(Expression.PropertyOrField(parameter, memberName), typeof(object));

        return Expression.Lambda(
            typeof(Func<,>).MakeGenericType(documentType, typeof(object)), body, parameter);
    }

}
