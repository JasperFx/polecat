using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using JasperFx;
using JasperFx.Core.Reflection;
using Microsoft.Data.SqlClient;
using Polly;
using Polecat.Events.TestSupport;
using Polecat.Internal;
using Polecat.Metadata;
using Polecat.Projections.Flattened;
using Polecat.Schema.Identity.Sequences;
using Polecat.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Weasel.Core;
using Weasel.SqlServer;
using Weasel.SqlServer.Tables.Partitioning;

namespace Polecat;

[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: BulkInsertAsync / BulkInsertWithVersionAsync stream documents through ISerializer.ToJson. Document types T flow in from caller code (BulkInsertAsync<T>(docs)) and are preserved per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.ToJson is annotated RDC. AOT consumers supply a source-generator-backed ISerializer impl.")]
public class AdvancedOperations
{
    private readonly DocumentStore _store;
    private readonly ResiliencePipeline _resilience;
    private IDocumentCleaner? _cleaner;

    internal AdvancedOperations(DocumentStore store)
    {
        _store = store;
        _resilience = store.Options.ResiliencePipeline;
    }

    public HiloSettings HiloSequenceDefaults => _store.Options.HiloSequenceDefaults;

    /// <summary>
    ///     The schema-scoped clean/reset surface for this store. Mirrors Marten's
    ///     <c>AdvancedOperations.Clean</c>. All operations target only this store's
    ///     configured schema (<see cref="StoreOptions.DatabaseSchemaName" />).
    /// </summary>
    public IDocumentCleaner Clean => _cleaner ??= new Internal.PolecatDocumentCleaner(this);

    /// <summary>
    ///     Delete all current document and event data for this store (scoped to the store's
    ///     configured schema), then re-apply any registered <see cref="StoreOptions.InitialData" />.
    ///     Mirrors Marten's <c>AdvancedOperations.ResetAllData</c>. The per-store scoping is what
    ///     lets an ancillary store (<c>AddPolecatStore&lt;T&gt;</c> with its own schema) reset its
    ///     own data on boot without touching the host application's data (polecat#191).
    /// </summary>
    public async Task ResetAllData(CancellationToken cancellation = default)
    {
        await CleanAllDocumentsAsync(cancellation).ConfigureAwait(false);
        await CleanAllEventDataAsync(cancellation).ConfigureAwait(false);

        foreach (var initialData in _store.Options.InitialData)
        {
            await initialData.Populate(_store, cancellation).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Bulk insert documents with default settings (InsertsOnly, batch size 200, default tenant).
    /// </summary>
    public Task BulkInsertAsync<T>(IReadOnlyCollection<T> documents, CancellationToken token = default)
        where T : notnull
    {
        return BulkInsertAsync(documents, BulkInsertMode.InsertsOnly, 200, JasperFx.StorageConstants.DefaultTenantId, token);
    }

    /// <summary>
    ///     Bulk insert documents with the specified mode and batch size.
    /// </summary>
    public Task BulkInsertAsync<T>(IReadOnlyCollection<T> documents, BulkInsertMode mode,
        int batchSize = 200, CancellationToken token = default) where T : notnull
    {
        return BulkInsertAsync(documents, mode, batchSize, JasperFx.StorageConstants.DefaultTenantId, token);
    }

    /// <summary>
    ///     Bulk insert documents with full control over mode, batch size, and tenant.
    /// </summary>
    /// <remarks>
    ///     #273 doc-side convergence: bulk insert composes the SAME closed-shape write operations
    ///     as single-document <c>Store</c> and projection storage, so it writes EVERY modeled
    ///     column (<c>doc_type</c> for hierarchies, <c>guid_version</c> under optimistic
    ///     concurrency, the range-partition column, soft-delete defaults) rather than the bespoke
    ///     hardcoded <c>id/data/version/timestamps/dotnet_type[/tenant_id]</c> subset. The
    ///     operations bind through an <see cref="Weasel.Storage.IStorageSession" /> for the
    ///     serializer + session-sourced metadata; bulk insert has no ambient session, so a
    ///     throwaway query session for the target tenant supplies those (its metadata is disabled
    ///     by default, matching the bespoke path's "no correlation/causation for bulk" behavior).
    ///     The session only CONFIGURES commands — execution runs on this method's own
    ///     resilience-wrapped connection.
    /// </remarks>
    public async Task BulkInsertAsync<T>(IReadOnlyCollection<T> documents, BulkInsertMode mode,
        int batchSize, string tenantId, CancellationToken token = default) where T : notnull
    {
        if (documents.Count == 0) return;

        if (mode == BulkInsertMode.OverwriteIfVersionMatches)
        {
            // OverwriteIfVersionMatches requires a per-document expected version that this
            // versionless surface cannot receive — callers use BulkInsertWithVersionAsync.
            throw new InvalidOperationException(
                "BulkInsertMode.OverwriteIfVersionMatches requires a per-document expected version " +
                "and is not available through BulkInsertAsync. " +
                "Call BulkInsertWithVersionAsync(IReadOnlyCollection<(T document, long expectedVersion)>, ...) instead.");
        }

        var provider = _store.GetProvider(typeof(T));
        var mapping = provider.Mapping;

        // Ensure the table exists
        var ensurer = _store.ResolveTableEnsurer(tenantId);
        await ensurer.EnsureTableAsync(provider, insideTransaction: false, token).ConfigureAwait(false);

        // #335: tenant-partitioned documents — provision the tenant's partition ordinal before the
        // bulk MERGEs resolve it server-side from the registry (cached no-op for known tenants).
        if (mapping.TenantPartitioned)
        {
            await _store.Events.TenantOrdinals.ResolveAsync(tenantId, insideTransaction: false, token).ConfigureAwait(false);
        }

        // #959: the Lightweight flavour, because Weasel's query-only storage refuses writes. The
        // *Projected operations take no session, so the two build the same operation.
        var storage = _store.Options.Providers.ClosedShapeGraph.StorageFor<T>().Lightweight;

        // Pre-process: assign ids + sync ITenanted before the operations serialize each document
        // (route id generation through the shared identity strategy, same as single-doc Store).
        foreach (var doc in documents)
        {
            if (provider.SequenceSource is not null)
            {
                mapping.AssignIdIfMissing(doc, provider.SequenceSource);
            }

            if (doc is ITenanted tenanted)
            {
                tenanted.TenantId = tenantId;
            }
        }

        await using var bindingSession = _store.QuerySession(new SessionOptions { TenantId = tenantId });
        var storageSession = (Weasel.Storage.IStorageSession)bindingSession;

        await assertIdsFitAsync(mapping, documents, tenantId, token).ConfigureAwait(false);

        var connFactory = _store.Options.Tenancy!.GetConnectionFactory(tenantId);
        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (factory, docs, size, docStorage, session, tenant, insertMode) = state;
            await using var conn = factory.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            for (var offset = 0; offset < docs.Count; offset += size)
            {
                var chunk = docs.Skip(offset).Take(size).ToList();
                await using var batch = new SqlBatch(conn);
                var builder = new BatchBuilder(batch);

                var operations = new List<Weasel.Storage.IStorageOperation>(chunk.Count);
                for (var i = 0; i < chunk.Count; i++)
                {
                    if (i > 0) builder.StartNewCommand();
                    // OverwriteExisting → unguarded upsert; InsertsOnly & IgnoreDuplicates →
                    // insert-only MERGE (its OUTPUT-drives the already-exists postprocess below).
                    var op = insertMode == BulkInsertMode.OverwriteExisting
                        ? docStorage.OverwriteProjected(chunk[i], tenant)
                        : docStorage.InsertProjected(chunk[i], tenant);
                    operations.Add(op);
                    op.ConfigureCommand(builder, session);
                }

                builder.Compile();

                var exceptions = new List<Exception>();
                await using (var reader = (await batch.ExecuteReaderAsync(ct).ConfigureAwait(false)))
                {
                    await Weasel.Storage.OperationBatchExecutor.PostprocessAsync(reader, operations, exceptions,
                        Weasel.Storage.OperationBatchOptions.Default, ct).ConfigureAwait(false);
                }

                // The insert-only operation raises DocumentAlreadyExistsException when the row
                // already exists: InsertsOnly surfaces it (Marten parity), IgnoreDuplicates swallows.
                if (insertMode == BulkInsertMode.IgnoreDuplicates)
                {
                    exceptions.RemoveAll(e => e is DocumentAlreadyExistsException);
                }

                if (exceptions.Count == 1)
                {
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(exceptions[0]).Throw();
                }

                if (exceptions.Count > 0)
                {
                    throw new AggregateException(exceptions);
                }
            }
        }, (connFactory, documents, batchSize, storage, storageSession, tenantId, mode), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Bulk insert documents with per-document expected versions, using
    ///     <see cref="BulkInsertMode.OverwriteIfVersionMatches"/> semantics. Each
    ///     incoming row is paired with the version the caller expects to find
    ///     in the table; the merge updates only when the stored version equals
    ///     the expected version, inserts when no row exists, and throws
    ///     <see cref="ConcurrencyException"/> when a row exists but the stored
    ///     version does not match. Closes
    ///     <see href="https://github.com/JasperFx/polecat/issues/48">polecat#48</see>.
    /// </summary>
    public Task BulkInsertWithVersionAsync<T>(
        IReadOnlyCollection<(T Document, long ExpectedVersion)> documents,
        CancellationToken token = default) where T : notnull
    {
        return BulkInsertWithVersionAsync(documents, 200, JasperFx.StorageConstants.DefaultTenantId, token);
    }

    /// <summary>
    ///     Bulk insert documents with per-document expected versions and a
    ///     custom batch size. See
    ///     <see cref="BulkInsertWithVersionAsync{T}(System.Collections.Generic.IReadOnlyCollection{System.ValueTuple{T,long}},System.Threading.CancellationToken)"/>.
    /// </summary>
    public Task BulkInsertWithVersionAsync<T>(
        IReadOnlyCollection<(T Document, long ExpectedVersion)> documents,
        int batchSize,
        CancellationToken token = default) where T : notnull
    {
        return BulkInsertWithVersionAsync(documents, batchSize, JasperFx.StorageConstants.DefaultTenantId, token);
    }

    /// <summary>
    ///     Bulk insert documents with per-document expected versions, custom
    ///     batch size, and explicit tenant id.
    /// </summary>
    public async Task BulkInsertWithVersionAsync<T>(
        IReadOnlyCollection<(T Document, long ExpectedVersion)> documents,
        int batchSize,
        string tenantId,
        CancellationToken token = default) where T : notnull
    {
        if (documents.Count == 0) return;

        var provider = _store.GetProvider(typeof(T));
        var mapping = provider.Mapping;

        var ensurer = _store.ResolveTableEnsurer(tenantId);
        await ensurer.EnsureTableAsync(provider, insideTransaction: false, token).ConfigureAwait(false);

        // #335: tenant-partitioned documents — provision the tenant's partition ordinal before the
        // version-checked MERGEs resolve it server-side from the registry.
        if (mapping.TenantPartitioned)
        {
            await _store.Events.TenantOrdinals.ResolveAsync(tenantId, insideTransaction: false, token).ConfigureAwait(false);
        }

        // #273 doc-side convergence: source the version-checked MERGE's full column set from the
        // closed-shape descriptor's write binders (doc_type, guid_version, partition, soft-delete)
        // instead of the bespoke hardcoded id/data/version/dotnet_type[/tenant_id] subset.
        var storage = (Storage.ClosedShape.IPolecatBulkVersionCheckStorage<T>)
            _store.Options.Providers.ClosedShapeGraph.StorageFor<T>().QueryOnly;

        // Pre-process: assign ids + sync ITenanted before the operations serialize each document.
        foreach (var (doc, _) in documents)
        {
            if (provider.SequenceSource is not null)
            {
                mapping.AssignIdIfMissing(doc, provider.SequenceSource);
            }

            if (doc is ITenanted tenanted)
            {
                tenanted.TenantId = tenantId;
            }
        }

        await assertIdsFitAsync(mapping, documents.Select(x => x.Document), tenantId, token).ConfigureAwait(false);

        var connFactory = _store.Options.Tenancy!.GetConnectionFactory(tenantId);

        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (factory, docs, size, docStorage, tenant) = state;
            await using var conn = factory.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            for (var offset = 0; offset < docs.Count; offset += size)
            {
                var chunk = docs.Skip(offset).Take(size).ToList();
                await using var batch = new SqlBatch(conn);
                var builder = new BatchBuilder(batch);

                for (var i = 0; i < chunk.Count; i++)
                {
                    if (i > 0) builder.StartNewCommand();
                    docStorage.ConfigureVersionCheckedUpsert(
                        builder, chunk[i].Document, chunk[i].ExpectedVersion, tenant);
                }

                builder.Compile();

                // Each MERGE's OUTPUT inserted.id is its own result set. A row absent from the
                // combined stream was neither updated (version mismatch) nor inserted — a
                // concurrency violation, surfaced for the first missing id (per-row pattern,
                // matching UpdateOperation / UpsertOperation).
                var touched = new HashSet<object>();
                await using (var reader = (await batch.ExecuteReaderAsync(ct).ConfigureAwait(false)))
                {
                    do
                    {
                        while (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            touched.Add(reader.GetValue(0));
                        }
                    } while (await reader.NextResultAsync(ct).ConfigureAwait(false));
                }

                foreach (var (doc, _) in chunk)
                {
                    var rawId = docStorage.BulkRawId(doc);
                    if (!touched.Contains(rawId))
                    {
                        throw new ConcurrencyException(typeof(T), rawId);
                    }
                }
            }
        }, (connFactory, documents, batchSize, storage, tenantId), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     #919: the session's refusal, for a write that has no session. All of it before the first chunk,
    ///     because each chunk commits on its own and half a bulk insert is hard to take back.
    /// </summary>
    private async Task assertIdsFitAsync<T>(DocumentMapping mapping, IEnumerable<T> documents, string tenantId,
        CancellationToken token) where T : notnull
    {
        if (mapping.InnerIdType != typeof(string)) return;

        var keys = documents.Select(x => (string)mapping.GetId(x)).Where(x => !Ascii.IsValid(x)).Distinct().ToList();
        if (keys.Count == 0) return;

        await using var session = ((QuerySession)_store.QuerySession(new SessionOptions { TenantId = tenantId }));
        foreach (var key in keys)
        {
            if (await session.CodePageLosingAsync(mapping.QualifiedTableName, key, token).ConfigureAwait(false) is { } codePage)
            {
                throw Polecat.Exceptions.StringIdOutsideCodePageException.ForDocument(key, mapping.DocumentType,
                    mapping.QualifiedTableName, codePage);
            }
        }
    }

    public Task ResetHiloSequenceFloor<T>(long floor)
    {
        var sequence = _store.Sequences.SequenceFor(typeof(T));
        return sequence.SetFloor(floor);
    }

    /// <summary>
    ///     Delete all rows from all pc_doc_* tables in the configured schema, plus the custom tables
    ///     owned by any registered <see cref="FlatTableProjection" /> (their projected document-like
    ///     data is not stored in pc_doc_* tables, so it is cleaned explicitly — polecat#181).
    /// </summary>
    public async Task CleanAllDocumentsAsync(CancellationToken token = default)
    {
        // #514: fan out across EVERY tenant database. Reading _store.Options.ConnectionString
        // cleaned only the database behind it, so under database-per-tenant tenancy a "clean
        // everything" call silently left every other tenant populated — which mostly bites test
        // harnesses, exactly where a stale row is hardest to explain. Marten fans the same
        // operations out through its CompositeDocumentCleaner.
        foreach (var connectionString in AllDatabaseConnectionStrings())
        {
            await CleanAllDocumentsForDatabaseAsync(connectionString, token).ConfigureAwait(false);
        }
    }

    private async Task CleanAllDocumentsForDatabaseAsync(string connStr, CancellationToken token = default)
{
        var schema = _store.Options.DatabaseSchemaName;
        var flatTables = CollectFlatTableNames();
        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, schemaName, flatTableNames) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            // Find all pc_doc_* tables in the schema
            await using var findCmd = conn.CreateCommand();
            findCmd.CommandText = $"""
                SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA = @schema AND TABLE_NAME LIKE 'pc_doc_%'
                ORDER BY TABLE_NAME;
                """;
            findCmd.Parameters.AddWithValue("@schema", schemaName);

            var tables = new List<string>();
            await using (var reader = (await findCmd.ExecuteReaderAsync(ct).ConfigureAwait(false)))
            {
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    tables.Add(reader.GetString(0));
                }
            }

            // #1250: a document foreign key makes the order matter. A table is emptied before the tables its rows
            // reference, or the DELETE of a referenced table fails on the REFERENCE constraint.
            tables = await orderForDeleteAsync(conn, schemaName, tables, ct).ConfigureAwait(false);

            foreach (var table in tables)
            {
                await using var deleteCmd = conn.CreateCommand();
                // #390: `table` is read back out of INFORMATION_SCHEMA rather than derived from
                // configuration, so it is escaped as a bracketed identifier — an embedded `]` in a
                // table name would otherwise close the bracket early (stored/second-order).
                deleteCmd.CommandText = $"DELETE FROM {SqlEscaping.QualifiedName(schemaName, table)};";
                await deleteCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await DeleteFlatTablesAsync(conn, flatTableNames, ct).ConfigureAwait(false);
        }, (_store.Options.ConnectionSourceFor(connStr), schema, flatTables), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Drop all Polecat schema objects in this store's configured schema — every
    ///     <c>pc_*</c> table, any <see cref="FlatTableProjection" /> table, and every partition
    ///     scheme and function the model declares. Unlike the <c>CleanAll*</c> methods (which only
    ///     delete rows), this removes the objects themselves. Mirrors Marten's
    ///     <c>IDocumentCleaner.CompletelyRemoveAllAsync</c> (polecat#191). Foreign keys are dropped
    ///     first so the tables can be removed in any order; missing objects are ignored so this is
    ///     safe to call repeatedly.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         ⚠️ <b>#718: this used to be a table sweep only, and partition schemes and functions
    ///         were therefore NEVER dropped by anything in the product.</b> Partitioning (#335
    ///         tenant partitioning, #386 rolling range partitions, archived-stream partitioning)
    ///         creates them through Weasel, but neither is a table, so neither appears in
    ///         <c>INFORMATION_SCHEMA.TABLES</c> and the <c>pc[_]%</c> sweep could not see them. The
    ///         tell was that <b>six test files hand-rolled the teardown the product did not do</b>.
    ///     </para>
    ///     <para>
    ///         <b>Why the leftovers were worse than ordinary orphans.</b> A partition function and
    ///         scheme are <b>database</b>-scoped, not schema-scoped, so they outlive the schema this
    ///         was called for AND are shared by every schema in the database — which is exactly how
    ///         this repo's own suite isolates itself. A re-provision after a "completely remove all"
    ///         therefore met a surviving function carrying the OLD boundary set, rather than creating
    ///         a fresh one. Same two-disagreeing-descriptions shape as #684, reached from the other
    ///         end: the database held state the model did not put there and could not see.
    ///     </para>
    ///     <para>
    ///         <b>Two passes now, and the split is deliberate</b> (#718 option 2). The modeled pass
    ///         walks <c>BuildFeatureSchemas()</c> and emits each partitioned table's
    ///         <c>ISqlServerPartitioning.WriteDropDdl</c> — Weasel's own drop, so the objects are
    ///         removed by the same model that created them and a new partitioning strategy is covered
    ///         for free. The catalog pass stays, and stays explicitly NOT model-driven: it is what
    ///         removes tables for document types no longer configured and legacy <c>pc_*</c> tables
    ///         from an earlier version, which a purely modeled drop would silently stop doing. That
    ///         is a real capability for a method people use to reset a database.
    ///     </para>
    ///     <para>
    ///         <b>Order is load-bearing:</b> foreign keys, then tables, then partitions. A partition
    ///         scheme cannot be dropped while a table or index still sits on it, so the modeled pass
    ///         has to come last — which is also why it could not simply be folded into the existing
    ///         sweep.
    ///     </para>
    ///     <para>
    ///         ⚠️ The catalog sweep is <b>not</b> a violation of CLAUDE.md's "all DDL through Weasel"
    ///         rule being quietly tolerated — it is a carve-out with a reason. #684's failure mode was
    ///         raw DDL acting as a SECOND DESCRIPTION of the schema, a promise to keep two
    ///         descriptions in sync by hand. This pass describes nothing; it discovers from the
    ///         catalog, and what it discovers is precisely the objects the model does not know about.
    ///         The part that WAS a rule violation — a modeled object the drop could not see — is what
    ///         moved to Weasel here.
    ///     </para>
    /// </remarks>
    public async Task CompletelyRemoveAllAsync(CancellationToken token = default)
    {
        // #514: fan out across EVERY tenant database. Reading _store.Options.ConnectionString
        // cleaned only the database behind it, so under database-per-tenant tenancy a "clean
        // everything" call silently left every other tenant populated — which mostly bites test
        // harnesses, exactly where a stale row is hardest to explain. Marten fans the same
        // operations out through its CompositeDocumentCleaner.
        foreach (var connectionString in AllDatabaseConnectionStrings())
        {
            await CompletelyRemoveAllForDatabaseAsync(connectionString, token).ConfigureAwait(false);
        }

        // #868: the schema a database remembers ensuring has just been dropped, so the next daemon has to
        // build it again rather than trust the memo.
        _store.Database.ResetSchemaExistenceChecks();
        foreach (var database in _store.Options.Tenancy?.AllDatabases() ?? [])
        {
            database.ResetSchemaExistenceChecks();
        }

        // #882: and so does a session's first use. A store that goes on being used after this would
        // otherwise fail on pc_streams, or on a flat table, that nothing would ever create again.
        _store.ForgetEnsuredTables();
    }

    private async Task CompletelyRemoveAllForDatabaseAsync(string connStr, CancellationToken token = default)
{
        var schema = _store.Options.DatabaseSchemaName;
        var flatTables = CollectFlatTableNames();
        var partitionDdl = CollectPartitionDropDdl();
        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, schemaName, flatTableNames, partitionDropDdl) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            // Drop every foreign key on pc_* tables first so the tables themselves can be
            // dropped in any order ([_] escapes the LIKE wildcard to mean a literal underscore).
            await using (var dropFks = conn.CreateCommand())
            {
                dropFks.CommandText = """
                    DECLARE @sql nvarchar(max) = N'';
                    SELECT @sql += N'ALTER TABLE [' + s.name + N'].[' + t.name + N'] DROP CONSTRAINT [' + fk.name + N'];'
                    FROM sys.foreign_keys fk
                    JOIN sys.tables t ON fk.parent_object_id = t.object_id
                    JOIN sys.schemas s ON t.schema_id = s.schema_id
                    WHERE s.name = @schema AND t.name LIKE 'pc[_]%';
                    IF @sql <> N'' EXEC sp_executesql @sql;
                    """;
                dropFks.Parameters.AddWithValue("@schema", schemaName);
                await dropFks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            // Find every pc_* base table in the schema and drop it.
            var tables = new List<string>();
            await using (var findCmd = conn.CreateCommand())
            {
                findCmd.CommandText = """
                    SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
                    WHERE TABLE_SCHEMA = @schema AND TABLE_TYPE = 'BASE TABLE' AND TABLE_NAME LIKE 'pc[_]%'
                    ORDER BY TABLE_NAME;
                    """;
                findCmd.Parameters.AddWithValue("@schema", schemaName);
                await using var reader = (await findCmd.ExecuteReaderAsync(ct).ConfigureAwait(false));
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    tables.Add(reader.GetString(0));
                }
            }

            foreach (var table in tables)
            {
                await using var dropCmd = conn.CreateCommand();
                // #390: `table` comes back out of INFORMATION_SCHEMA — escape it as an identifier.
                dropCmd.CommandText = $"DROP TABLE IF EXISTS {SqlEscaping.QualifiedName(schemaName, table)};";
                await dropCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            // FlatTableProjection tables may live outside the pc_ prefix; drop them explicitly.
            foreach (var qualified in flatTableNames)
            {
                await using var dropCmd = conn.CreateCommand();
                dropCmd.CommandText =
                    $"IF OBJECT_ID({SqlEscaping.Literal(qualified)}, 'U') IS NOT NULL DROP TABLE {qualified};";
                await dropCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            // #718: the modeled pass, LAST -- a partition scheme cannot be dropped while a table or
            // index still sits on it. Weasel's own WriteDropDdl, so a new partitioning strategy is
            // covered without touching this method.
            if (partitionDropDdl.Length > 0)
            {
                await using var dropPartitions = conn.CreateCommand();
                dropPartitions.CommandText = partitionDropDdl;
                await dropPartitions.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }, (_store.Options.ConnectionSourceFor(connStr), schema, flatTables, partitionDdl), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Every declared partition scheme and function, as Weasel's own drop DDL (#718).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Walks <c>BuildFeatureSchemas()</c> rather than a list maintained here, so this covers
    ///         whatever the model declares — the event tables' archived-stream partitioning, #386's
    ///         rolling ranges, #335's conjoined tenant partitions, and anything added later.
    ///     </para>
    ///     <para>
    ///         ⚠️ Each strategy's <c>WriteDropDdl</c> already guards itself with
    ///         <c>IF EXISTS (SELECT 1 FROM sys.partition_schemes …)</c>, which is what makes this safe
    ///         to run against a database that was never partitioned — and safe to run twice.
    ///     </para>
    ///     <para>
    ///         Returns one batch rather than one command per object: these are <c>IF EXISTS</c>-guarded
    ///         statements with no <c>GO</c> requirement between them, and the whole point is that the
    ///         set is dropped after the tables rather than interleaved with them.
    ///     </para>
    /// </remarks>
    private string CollectPartitionDropDdl()
    {
        var writer = new StringWriter();

        foreach (var feature in _store.Database.BuildFeatureSchemas())
        {
            foreach (var table in feature.Objects.OfType<Weasel.SqlServer.Tables.Table>())
            {
                if (table.SqlServerPartitioning is not { } partitioning) continue;

                // #1041: a partition scheme is database-wide. Since Weasel 10.0 its name carries the schema
                // (#1140), but a table partitioned earlier stays on the old shared scheme, so another store's
                // table in another schema of this database can still be on it. Leave it for the last one out.
                var scheme = partitioning.PartitionSchemeName(table);
                writer.WriteLine("IF NOT EXISTS (SELECT 1 FROM sys.partition_schemes ps " +
                                 "JOIN sys.indexes i ON i.data_space_id = ps.data_space_id " +
                                 $"WHERE ps.name = N'{Weasel.SqlServer.SchemaUtils.EscapeLiteral(scheme)}')");
                writer.WriteLine("BEGIN");
                partitioning.WriteDropDdl(writer, table);
                writer.WriteLine("END");
            }

            // #890: a sequence isn't a table either, and left behind it would stop a DROP SCHEMA.
            foreach (var sequence in feature.Objects.OfType<Weasel.SqlServer.Sequence>())
            {
                sequence.WriteDropStatement(new SqlServerMigrator(), writer);
            }
        }

        return writer.ToString();
    }

    /// <summary>
    ///     The schema-qualified tables owned by registered <see cref="FlatTableProjection" /> sources.
    /// </summary>
    private string[] CollectFlatTableNames()
    {
        return _store.Options.Projections.AllFlatTableProjections()
            .Select(p => p.Table.Identifier.QualifiedName)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();
    }

    /// <summary>
    ///     #1250: the document tables in an order that empties a referencing table before the table it references,
    ///     read from the foreign keys between them in <c>sys.foreign_keys</c>. A key from a table to itself needs no
    ///     ordering, since one DELETE removes every row at once, and a cycle keeps the remaining tables in name order.
    /// </summary>
    private static async Task<List<string>> orderForDeleteAsync(SqlConnection conn, string schemaName,
        List<string> tables, CancellationToken ct)
    {
        if (tables.Count < 2) return tables;

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT OBJECT_NAME(fk.parent_object_id), OBJECT_NAME(fk.referenced_object_id)
            FROM sys.foreign_keys fk
            WHERE OBJECT_SCHEMA_NAME(fk.parent_object_id) = @schema
              AND OBJECT_SCHEMA_NAME(fk.referenced_object_id) = @schema
              AND fk.parent_object_id <> fk.referenced_object_id;
            """;
        cmd.Parameters.AddWithValue("@schema", schemaName);

        // referenced table -> the tables whose rows point at it, each of which has to be emptied first
        var referencedBy = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
        await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var referencing = reader.GetString(0);
                var referenced = reader.GetString(1);
                if (!referencedBy.TryGetValue(referenced, out var set))
                {
                    referencedBy[referenced] = set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                }

                set.Add(referencing);
            }
        }

        if (referencedBy.Count == 0) return tables;

        var known = new HashSet<string>(tables, StringComparer.OrdinalIgnoreCase);
        var remaining = new List<string>(tables);
        var ordered = new List<string>(tables.Count);
        var emptied = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        while (remaining.Count > 0)
        {
            var ready = remaining.FirstOrDefault(table =>
                !referencedBy.TryGetValue(table, out var children)
                || children.All(child => emptied.Contains(child) || !known.Contains(child)));

            // A cycle: nothing is free to go first, so the rest go in name order, as before
            ready ??= remaining[0];

            ordered.Add(ready);
            emptied.Add(ready);
            remaining.Remove(ready);
        }

        return ordered;
    }

    private static async Task DeleteFlatTablesAsync(SqlConnection conn, string[] qualifiedNames,
        CancellationToken ct)
    {
        foreach (var qualified in qualifiedNames)
        {
            await using var cmd = conn.CreateCommand();
            // Guard against the table not existing yet: a store that has not used its event store, or an
            // AutoCreate.None store nobody has migrated. #390: the same name lands in a string-literal
            // position and a bare identifier position, which need different escaping — only the literal
            // one gets it.
            cmd.CommandText =
                $"IF OBJECT_ID({SqlEscaping.Literal(qualified)}, 'U') IS NOT NULL DELETE FROM {qualified};";
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Delete all rows from the document table for type T.
    /// </summary>
    public Task CleanAsync<T>(CancellationToken token = default) => CleanAsync(typeof(T), token);

    /// <summary>
    ///     Delete all rows from the document table for <paramref name="documentType" />.
    /// </summary>
    /// <remarks>
    ///     The non-generic twin of <see cref="CleanAsync{T}" />, for callers holding a
    ///     <see cref="Type" /> rather than a generic parameter — a projection's
    ///     <c>Options.StorageTypes</c>, for one, which is how <see cref="ProjectionScenario" />
    ///     resets exactly the documents its projections own instead of every table in the schema.
    /// </remarks>
    public async Task CleanAsync(Type documentType, CancellationToken token = default)
    {
        // #514: fan out across EVERY tenant database. Reading _store.Options.ConnectionString
        // cleaned only the database behind it, so under database-per-tenant tenancy a "clean
        // everything" call silently left every other tenant populated — which mostly bites test
        // harnesses, exactly where a stale row is hardest to explain. Marten fans the same
        // operations out through its CompositeDocumentCleaner.
        foreach (var connectionString in AllDatabaseConnectionStrings())
        {
            await CleanForDatabaseAsync(connectionString, documentType, token).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Re-tokenize every document of type <typeparamref name="T" />, replacing what the full-text
    ///     index holds for it with what the current tokenizer produces.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>Run this once after upgrading past #835 and #839, if you have full-text indexes.</b> The
    ///         tokenizer changed, and a document written earlier keeps what it was written with until it
    ///         is written again. <c>"quick\nbrown fox"</c> still holds the one term <c>quick\nbrown</c>,
    ///         and a member over 4000 characters still holds no terms at all, so neither is found. Nothing
    ///         else repairs them, on purpose: re-tokenizing can be far too much work for the request that
    ///         happens to touch the type first. See the remarks on
    ///         <c>FullTextBackfill</c> for what that cost when it was tried.
    ///     </para>
    ///     <para>
    ///         Documents and their metadata are untouched, searches keep working throughout, and it is
    ///         safe to run on a live store and to run again. It costs a pass of the trigger over the
    ///         table, in batches. Under a database-per-tenant tenancy it covers every database.
    ///     </para>
    /// </remarks>
    /// <param name="token">Cancels between batches. What already ran stays done, so run it again.</param>
    /// <exception cref="InvalidOperationException">
    ///     <typeparamref name="T" /> declares no full-text index, or the database still holds a trigger
    ///     from an older version, which is what happens under <c>AutoCreate.None</c> until the schema
    ///     change has been applied.
    /// </exception>
    public Task RebuildFullTextIndexAsync<T>(CancellationToken token = default)
        => RebuildFullTextIndexAsync(typeof(T), Storage.FullText.FullTextIndexRebuild.DefaultBatchSize, token);

    /// <summary>
    ///     <see cref="RebuildFullTextIndexAsync{T}(CancellationToken)" /> with a batch size of your own,
    ///     for documents long enough that a batch of the default size runs out of
    ///     <see cref="StoreOptions.CommandTimeout" />.
    /// </summary>
    /// <param name="batchSize">How many documents to re-tokenize in one transaction.</param>
    /// <param name="token">Cancels between batches. What already ran stays done, so run it again.</param>
    public Task RebuildFullTextIndexAsync<T>(int batchSize, CancellationToken token = default)
        => RebuildFullTextIndexAsync(typeof(T), batchSize, token);

    /// <summary>
    ///     The non-generic twin of <see cref="RebuildFullTextIndexAsync{T}(CancellationToken)" />, for a
    ///     caller holding a <see cref="Type" /> and walking several document types.
    /// </summary>
    /// <param name="documentType">The document type whose full-text index is rebuilt.</param>
    /// <param name="token">Cancels between batches. What already ran stays done, so run it again.</param>
    public Task RebuildFullTextIndexAsync(Type documentType, CancellationToken token = default)
        => RebuildFullTextIndexAsync(documentType, Storage.FullText.FullTextIndexRebuild.DefaultBatchSize, token);

    /// <summary>
    ///     <see cref="RebuildFullTextIndexAsync(Type, CancellationToken)" /> with a batch size of your own.
    /// </summary>
    /// <param name="documentType">The document type whose full-text index is rebuilt.</param>
    /// <param name="batchSize">How many documents to re-tokenize in one transaction.</param>
    /// <param name="token">Cancels between batches. What already ran stays done, so run it again.</param>
    public async Task RebuildFullTextIndexAsync(Type documentType, int batchSize, CancellationToken token = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);

        var provider = _store.GetProvider(documentType);
        if (provider.Mapping.FullTextIndexes.Count == 0)
        {
            throw new InvalidOperationException(
                $"'{documentType.Name}' declares no full-text index, so there is nothing to rebuild.");
        }

        foreach (var connectionString in AllDatabaseConnectionStrings())
        {
            await _store.EnsurerFor(connectionString).EnsureTableAsync(provider, insideTransaction: false, token).ConfigureAwait(false);

            await Storage.FullText.FullTextIndexRebuild.RebuildAsync(_store.Options.ConnectionSourceFor(connectionString), provider.Mapping, batchSize,
                _store.Options.CommandTimeout, _resilience, token).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Find the documents of a type whose stored JSON id doesn't match the <c>id</c> column of their row.
    ///     Read-only, so it is safe to run on a live store and to run again.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #907: on SQL Server 2025's native <c>json</c> type, a <c>JSON_MODIFY</c> adding a key can make
    ///         the next one through an object write to another member of the same object. Patches sent that
    ///         shape up to 5.47.0, so a patch can have replaced a document's id with a copy of some other
    ///         member, and that document no longer loads. The <c>id</c> column is untouched, so comparing the
    ///         two finds it. <c>nvarchar(max)</c> storage was never exposed.
    ///     </para>
    ///     <para>
    ///         ⚠️ <b>This finds damage to the id and nothing else.</b> Which member takes the write depends on
    ///         the document's keys, it is often not the id, and nothing stored says what any other member
    ///         should have held. An empty result doesn't prove a document is undamaged.
    ///     </para>
    ///     <para>
    ///         It compares on the server, a page at a time, and brings back no bodies. A soft-deleted
    ///         document counts. Under conjoined tenancy every tenant's rows are read, and under a
    ///         database-per-tenant tenancy so is every database. A document type that leaves its id out of
    ///         the body is never reported.
    ///     </para>
    /// </remarks>
    /// <typeparam name="T">The document type.</typeparam>
    /// <param name="token">Cancels between pages and during one.</param>
    /// <returns>One entry per damaged document, empty when there are none.</returns>
    public Task<IReadOnlyList<DocumentIdMismatch>> FindDocumentsWithMismatchedIdsAsync<T>(
        CancellationToken token = default)
        => FindDocumentsWithMismatchedIdsAsync(typeof(T), DocumentIdAudit.DefaultBatchSize, token);

    /// <summary>
    ///     <see cref="FindDocumentsWithMismatchedIdsAsync{T}(CancellationToken)" /> with a page size of your
    ///     own, for documents long enough that a page of the default size runs out of
    ///     <see cref="StoreOptions.CommandTimeout" />.
    /// </summary>
    /// <param name="batchSize">How many documents one command compares.</param>
    /// <param name="token">Cancels between pages and during one.</param>
    public Task<IReadOnlyList<DocumentIdMismatch>> FindDocumentsWithMismatchedIdsAsync<T>(int batchSize,
        CancellationToken token = default)
        => FindDocumentsWithMismatchedIdsAsync(typeof(T), batchSize, token);

    /// <summary>
    ///     The non-generic twin of <see cref="FindDocumentsWithMismatchedIdsAsync{T}(CancellationToken)" />,
    ///     for a caller holding a <see cref="Type" />.
    /// </summary>
    /// <param name="documentType">The document type.</param>
    /// <param name="token">Cancels between pages and during one.</param>
    public Task<IReadOnlyList<DocumentIdMismatch>> FindDocumentsWithMismatchedIdsAsync(Type documentType,
        CancellationToken token = default)
        => FindDocumentsWithMismatchedIdsAsync(documentType, DocumentIdAudit.DefaultBatchSize, token);

    /// <summary>
    ///     <see cref="FindDocumentsWithMismatchedIdsAsync(Type, CancellationToken)" /> with a page size of your
    ///     own.
    /// </summary>
    /// <param name="documentType">The document type.</param>
    /// <param name="batchSize">How many documents one command compares.</param>
    /// <param name="token">Cancels between pages and during one.</param>
    public async Task<IReadOnlyList<DocumentIdMismatch>> FindDocumentsWithMismatchedIdsAsync(Type documentType,
        int batchSize, CancellationToken token = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);

        var found = new List<DocumentIdMismatch>();
        var mapping = _store.GetProvider(documentType).Mapping;

        foreach (var connectionString in AllDatabaseConnectionStrings())
        {
            await DocumentIdAudit.FindAsync(_store.Options.ConnectionSourceFor(connectionString), mapping, batchSize, _store.Options.CommandTimeout,
                _resilience, found, token).ConfigureAwait(false);
        }

        return found;
    }

    /// <summary>
    ///     <see cref="FindDocumentsWithMismatchedIdsAsync{T}(CancellationToken)" /> for every document type
    ///     this store's configuration knows about: each <c>Schema.For&lt;T&gt;()</c> and everything a
    ///     projection publishes, plus any type this process has used. Group the result by
    ///     <see cref="DocumentIdMismatch.DocumentType" />.
    /// </summary>
    /// <param name="token">Cancels between pages and during one.</param>
    public async Task<IReadOnlyList<DocumentIdMismatch>> FindDocumentsWithMismatchedIdsAsync(
        CancellationToken token = default)
    {
        ConfiguredDocumentProviders.MaterializeConfigured(_store.Options);

        var found = new List<DocumentIdMismatch>();

        foreach (var mapping in _store.Options.Providers.AllProviders.Select(x => x.Mapping).ToArray())
        {
            found.AddRange(await FindDocumentsWithMismatchedIdsAsync(mapping.DocumentType, token).ConfigureAwait(false));
        }

        return found;
    }

    private async Task CleanForDatabaseAsync(string connStr, Type documentType, CancellationToken token = default)
{
        var provider = _store.GetProvider(documentType);
        var tableName = provider.Mapping.QualifiedTableName;
        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, qualifiedTableName) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText =
                $"IF OBJECT_ID({SqlEscaping.Literal(qualifiedTableName)}, 'U') IS NOT NULL DELETE FROM {qualifiedTableName};";
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }, (_store.Options.ConnectionSourceFor(connStr), tableName), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Generate the full DDL script for all Polecat schema objects (event store tables, document
    ///     tables, HiLo) — the same text the <c>db-dump</c> command line writes.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #686: delegated to <see cref="Weasel.Core.Migrations.IDatabase.ToDatabaseScript" />
    ///         rather than rendered here. This used to walk <c>BuildFeatureSchemas()</c> by hand and
    ///         call <c>WriteCreateStatement</c> on each object, which produced a script with the same
    ///         object set and **two defects a string-matching test could not see**:
    ///     </para>
    ///     <para>
    ///         It had no <c>CREATE SCHEMA</c>, so against a database where the schema did not already
    ///         exist the very first statement failed with "The specified schema name … either does not
    ///         exist or you do not have permission to use it" — i.e. the creation script could not
    ///         create anything. And it had no <c>SET QUOTED_IDENTIFIER ON;</c> header, which Weasel's
    ///         script writer has emitted since 9.35 (weasel#593) because sqlcmd is the one client that
    ///         leaves the setting off and SQL Server refuses to add a <c>PERSISTED</c> computed column
    ///         or a filtered index while it is off. Polecat emits both — every
    ///         <c>Schema.For&lt;T&gt;().Index(...)</c> rides a persisted computed column, and soft
    ///         deletes bring filtered indexes — so the header is not decoration here.
    ///     </para>
    ///     <para>
    ///         The hand-written version also wrote a <c>GO</c> after every object, which made the text
    ///         unusable as a single command ("Incorrect syntax near 'GO'"). Weasel's writer emits
    ///         <c>GO</c> only where SQL Server needs a new batch — around a stored procedure body,
    ///         which Polecat has none of — so the script this returns now carries none and runs either
    ///         way: as one command, or a batch at a time the way sqlcmd and SSMS run a file.
    ///     </para>
    /// </remarks>
    public string ToDatabaseScript()
    {
        return _store.Database.ToDatabaseScript();
    }

    /// <summary>
    ///     Write the full DDL creation script to a file.
    /// </summary>
    public async Task WriteCreationScriptToFileAsync(string path, CancellationToken token = default)
    {
        var script = ToDatabaseScript();
        await File.WriteAllTextAsync(path, script, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Fetch the current size of the event store tables, including the current value
    ///     of the event sequence number.
    /// </summary>
    public async Task<Events.EventStoreStatistics> FetchEventStoreStatistics(CancellationToken token = default)
    {
        var events = _store.Events;
        var schema = events.DatabaseSchemaName;

        // #665: hand-bracketed, and the third statement is the double-position case SqlEscaping's own
        // remarks single out — pc_events appears as an IDENTIFIER on line 1 and inside a STRING
        // LITERAL as OBJECT_ID's argument further down, so that one needs both escapes, in that
        // order. The issue's inventory listed the three EventOperations sites and missed these.
        //
        // #842: sys.identity_columns rather than IDENT_CURRENT, which answers with the seed on a table
        // that has never had a row, so an empty store reported a sequence number of 1. last_value is
        // null until the first insert. Under per-tenant partitioning seq_id is not an IDENTITY and
        // there is no store-wide sequence, so no row comes back and this stays at 0.
        var eventsTable = Internal.SqlEscaping.QualifiedName(schema, "pc_events");
        var streamsTable = Internal.SqlEscaping.QualifiedName(schema, "pc_streams");

        var sql = $"""
            SELECT COUNT(*) FROM {eventsTable};
            SELECT COUNT(*) FROM {streamsTable};
            SELECT ISNULL(CONVERT(bigint, last_value), 0) FROM sys.identity_columns
            WHERE object_id = OBJECT_ID({Internal.SqlEscaping.Literal(eventsTable)});
            """;

        var statistics = new Events.EventStoreStatistics();
        var connStr = _store.Options.ConnectionString;

        // #677: an event store whose tables were never applied reports zeroes rather than throwing.
        // Diagnostic read; see Internal.MissingStorageDetection.
        try
        {
            await _resilience.ExecuteAsync(static async (state, ct) =>
            {
                var (connections, sqlText, stats) = state;
                await using var conn = connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = sqlText;
                await using var reader = (await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false));

                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    stats.EventCount = reader.GetInt32(0);

                await reader.NextResultAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    stats.StreamCount = reader.GetInt32(0);

                await reader.NextResultAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    stats.EventSequenceNumber = Convert.ToInt64(reader.GetValue(0));
            }, (_store.Options.ConnectionSourceFor(connStr), sql, statistics), token).ConfigureAwait(false);
        }
        catch (Exception e) when (Internal.MissingStorageDetection.IsMissingStorage(e))
        {
            // Partial results are possible in principle — the three counts come back as three result
            // sets — so hand back a fresh zeroed instance rather than whatever was assigned before the
            // failure. "Could not read" and "read half of it" must not be indistinguishable.
            return new Events.EventStoreStatistics();
        }

        return statistics;
    }

    /// <summary>
    ///     Configure and execute a batch masking of protected data for a subset of the events
    ///     in the event store. Used for GDPR right-to-erasure compliance.
    /// </summary>
    public Task ApplyEventDataMasking(Action<JasperFx.Events.Protected.IEventDataMasking> configure,
        CancellationToken token = default)
    {
        var masking = new Events.Protected.EventDataMasking(_store);
        configure(masking);
        return masking.ApplyAsync(token);
    }

    /// <summary>
    ///     Delete all rows from event store tables (pc_events, pc_streams, pc_event_progression, the
    ///     #1054 pc_high_water_skips and pc_high_water_late_events, and the #1053 pc_parked_identities) and all
    ///     natural key, DCB tag and slice index tables (pc_natural_key_*, pc_event_tag_*, pc_dcb_tag_version,
    ///     pc_slice_index_*).
    /// </summary>
    public async Task CleanAllEventDataAsync(CancellationToken token = default)
    {
        // #514: fan out across EVERY tenant database. Reading _store.Options.ConnectionString
        // cleaned only the database behind it, so under database-per-tenant tenancy a "clean
        // everything" call silently left every other tenant populated — which mostly bites test
        // harnesses, exactly where a stale row is hardest to explain. Marten fans the same
        // operations out through its CompositeDocumentCleaner.
        foreach (var connectionString in AllDatabaseConnectionStrings())
        {
            await CleanAllEventDataForDatabaseAsync(connectionString, token).ConfigureAwait(false);
        }
    }

    private async Task CleanAllEventDataForDatabaseAsync(string connStr, CancellationToken token = default)
{
        var events = _store.Events;
        var schema = events.DatabaseSchemaName;
        var eventsTable = events.EventsTableName;
        var streamsTable = events.StreamsTableName;
        var progressionTable = events.ProgressionTableName;
        var flatTables = CollectFlatTableNames();

        // #1054: the skipped high water ranges and the late events found in them go with the events, or a new
        // event at a reused sequence number would be read as filling an old skipped range
        // marten#6003 / #1053: and the parked identities, which point at events and sequences that are gone
        var highWaterTables = new[]
        {
            events.HighWaterSkipsTableName, events.HighWaterLateEventsTableName, events.ParkedIdentitiesTableName
        };

        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, schemaName, evtTable, strmTable, progTable, flatTableNames, skipTables) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            // Flat-table projection output is derived from events; clear it alongside the event data
            // so a reset leaves no stale projected rows (mirrors the natural-key table cleanup below).
            await DeleteFlatTablesAsync(conn, flatTableNames, ct).ConfigureAwait(false);

            // Delete natural key tables first (they reference streams), and the tag tables with them.
            // #841: a tag table reaches its events through a cascading foreign key, except under archived
            // partitioning where it has none and its rows would be left behind.
            // #865: pc_dcb_tag_version has no foreign key at all, and keeps tag values as text. Its sequence
            // stays, so a boundary still in flight can't match a row created after the wipe (#890).
            await using (var findCmd = conn.CreateCommand())
            {
                findCmd.CommandText = $"""
                    SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
                    WHERE TABLE_SCHEMA = @schema
                      AND (TABLE_NAME LIKE 'pc_natural_key_%' OR TABLE_NAME LIKE 'pc_event_tag_%'
                        OR TABLE_NAME LIKE 'pc[_]slice[_]index[_]%'
                        OR TABLE_NAME = {SqlEscaping.Literal(Events.Schema.DcbTagVersionTable.TableName)})
                    ORDER BY TABLE_NAME;
                    """;
                findCmd.Parameters.AddWithValue("@schema", schemaName);

                var nkTables = new List<string>();
                await using (var reader = (await findCmd.ExecuteReaderAsync(ct).ConfigureAwait(false)))
                {
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        nkTables.Add(reader.GetString(0));
                    }
                }

                foreach (var table in nkTables)
                {
                    await using var deleteCmd = conn.CreateCommand();
                    // #390: natural-key table names are read out of INFORMATION_SCHEMA — escape.
                    deleteCmd.CommandText = $"DELETE FROM {SqlEscaping.QualifiedName(schemaName, table)};";
                    await deleteCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }

            // Delete in FK-safe order: events first, then streams, then progression.
            // Guard against missing tables so this is safe to call before the event
            // store schema has been created (e.g. during bootstrap of a fresh database).
            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText =
                    $"IF OBJECT_ID({SqlEscaping.Literal(evtTable)}, 'U') IS NOT NULL DELETE FROM {evtTable};";
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText =
                    $"IF OBJECT_ID({SqlEscaping.Literal(strmTable)}, 'U') IS NOT NULL DELETE FROM {strmTable};";
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText =
                    $"IF OBJECT_ID({SqlEscaping.Literal(progTable)}, 'U') IS NOT NULL DELETE FROM {progTable};";
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            foreach (var table in skipTables)
            {
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"IF OBJECT_ID({SqlEscaping.Literal(table)}, 'U') IS NOT NULL DELETE FROM {table};";
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }, (_store.Options.ConnectionSourceFor(connStr), schema, eventsTable, streamsTable, progressionTable, flatTables, highWaterTables), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Run a projection scenario test that appends events and asserts against projected documents.
    ///     Automatically cleans data, starts the async daemon if needed, and waits for projections
    ///     to catch up before running assertions.
    /// </summary>
    public Task EventProjectionScenario(Action<ProjectionScenario> configuration, CancellationToken ct = default)
    {
        var scenario = new ProjectionScenario(_store);
        configuration(scenario);
        return scenario.ExecuteAsync(ct);
    }

    /// <summary>
    ///     Rebuild the projected document of type <typeparamref name="T" /> for the single stream identified by
    ///     <paramref name="id" />, and commit it. The repair for one stream whose read model is wrong, where a full
    ///     <c>RebuildProjectionAsync</c> would replay every stream the projection owns. Marten's method of the same
    ///     name (#1060, marten#6071).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>Three paths, in this order.</b> When <typeparamref name="T" /> is written by an asynchronous
    ///         single-stream projection:
    ///     </para>
    ///     <list type="number">
    ///         <item>
    ///             A daemon of this store in this process is running the projection's shard: the rebuild goes
    ///             through it (<c>IProjectionDaemon.RebuildIdentityAsync</c>) and is bound to the shard's next
    ///             batch, which re-folds the stream and commits it with the shard's progression, so it cannot race
    ///             the shard. This returns when that batch commits.
    ///         </item>
    ///         <item>
    ///             Otherwise, when the shard's progression row was written within the last 30 seconds by a running
    ///             agent, the rebuild is refused with <see cref="JasperFx.Events.Daemon.IdentityRebuildRefusedException" />
    ///             (<see cref="JasperFx.Events.Daemon.IdentityRebuildRefusal.ShardLiveOnAnotherNode" />). Another node
    ///             is advancing the shard; rebuild through the daemon there.
    ///         </item>
    ///         <item>
    ///             Otherwise the stream is live-aggregated and stored here, outside any daemon. <b>That is only safe
    ///             when no daemon is running the projection.</b> Without extended progression tracking an idle shard
    ///             stops rewriting its row, so a daemon on another node that has had nothing to do for 30 seconds
    ///             looks stopped and the write is not refused.
    ///         </item>
    ///     </list>
    ///     <para>
    ///         An inline or live projection, or a type no projection writes, always takes the third path. A stream
    ///         that folds to nothing deletes the document, which is what a full rebuild leaves for that stream.
    ///     </para>
    /// </remarks>
    /// <exception cref="JasperFx.Events.Daemon.IdentityRebuildRefusedException">
    ///     The projection's shard is running on another node, or the daemon running it here refused (it has never
    ///     committed, or it is being rebuilt).
    /// </exception>
    public Task RebuildSingleStreamAsync<T>(Guid id, CancellationToken token = default) where T : class
        => rebuildSingleStreamAsync<T>(id, () => _store.LightweightSession(),
            (session, ct) => session.Events.AggregateStreamAsync<T>(id, token: ct),
            session => session.Delete<T>(id), token);

    /// <inheritdoc cref="RebuildSingleStreamAsync{T}(Guid, CancellationToken)" />
    public Task RebuildSingleStreamAsync<T>(string id, CancellationToken token = default) where T : class
        => rebuildSingleStreamAsync<T>(id, () => _store.LightweightSession(),
            (session, ct) => session.Events.AggregateStreamAsync<T>(id, token: ct),
            session => session.Delete<T>(id), token);

    /// <summary>
    ///     Tenant-scoped overload of <see cref="RebuildSingleStreamAsync{T}(Guid, CancellationToken)" />, for the
    ///     stream identified by <paramref name="streamId" /> under <paramref name="tenantId" />. Needed under
    ///     conjoined tenancy or a database per tenant, where the event load and the document write both have to be
    ///     scoped to the tenant.
    /// </summary>
    /// <remarks>See <see cref="RebuildSingleStreamAsync{T}(Guid, CancellationToken)" /> for the three paths.</remarks>
    public Task RebuildSingleStreamAsync<T>(Guid streamId, string tenantId, CancellationToken token = default)
        where T : class
        => rebuildSingleStreamAsync<T>(streamId, () => _store.LightweightSession(tenantId),
            (session, ct) => session.Events.AggregateStreamAsync<T>(streamId, token: ct),
            session => session.Delete<T>(streamId), token);

    /// <summary>
    ///     Tenant-scoped overload of <see cref="RebuildSingleStreamAsync{T}(string, CancellationToken)" />, for the
    ///     stream identified by <paramref name="streamKey" /> under <paramref name="tenantId" />.
    /// </summary>
    /// <remarks>See <see cref="RebuildSingleStreamAsync{T}(Guid, CancellationToken)" /> for the three paths.</remarks>
    public Task RebuildSingleStreamAsync<T>(string streamKey, string tenantId, CancellationToken token = default)
        where T : class
        => rebuildSingleStreamAsync<T>(streamKey, () => _store.LightweightSession(tenantId),
            (session, ct) => session.Events.AggregateStreamAsync<T>(streamKey, token: ct),
            session => session.Delete<T>(streamKey), token);

    /// <summary>
    ///     Rewrite stored events the way an append would store them today: under their current type name, binary or
    ///     JSON as now configured, through the configured serializer, and optionally transformed. Runs page by page
    ///     in short statements, skips rows that would not change, and can be resumed (#1034, marten#5643).
    /// </summary>
    public Task<Events.Rewriting.StoredEventRewriteResult> RewriteStoredEventsAsync(
        Action<Events.Rewriting.StoredEventRewrite> configure, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var rewrite = new Events.Rewriting.StoredEventRewrite();
        configure(rewrite);
        return new Events.Rewriting.StoredEventRewriter(_store, rewrite).ExecuteAsync(token);
    }

    private async Task rebuildSingleStreamAsync<T>(object streamId, Func<IDocumentSession> openSession,
        Func<IDocumentSession, CancellationToken, Task<T?>> aggregate, Action<IDocumentSession> delete,
        CancellationToken token) where T : class
    {
        await using var session = openSession();

        if (_store.AsyncSingleStreamProjectionFor(typeof(T)) is { } projection
            && await _store.TryRebuildIdentityThroughDaemonAsync(projection,
                _store.DatabaseForTenant(session.TenantId) ?? _store.Database, session.TenantId, streamId, token).ConfigureAwait(false))
        {
            return;
        }

        var document = await aggregate(session, token).ConfigureAwait(false);

        if (document is null)
        {
            // Deleted rather than skipped: a full rebuild clears the rows and replays, so a stream that folds to
            // nothing leaves no document. Skipping would keep whatever the earlier, wrong run wrote, which is what
            // this is being called to repair. Deleted by the stream's identity, which is the aggregate's.
            delete(session);
        }
        else
        {
            session.Store(document);
        }

        await session.SaveChangesAsync(token).ConfigureAwait(false);
    }

    /// <summary>
    ///     jasperfx#1420: rebuild the <typeparamref name="T" /> document one DCB tag value keys in a single-tag projection
    ///     (a <see cref="Polecat.Projections.SingleTagProjection{TDoc,TTag,TId}" />, or an
    ///     <see cref="JasperFx.Events.Aggregation.AggregateByTagAttribute" /> document registered with
    ///     <c>Snapshot&lt;T&gt;()</c>), folding it from nothing over every event in the tenant that carries the tag value,
    ///     and commit it. The tag-keyed sibling of <see cref="RebuildSingleStreamAsync{T}(Guid, CancellationToken)" />.
    /// </summary>
    /// <param name="tagValue">The tag (<c>new RoomNumber(101)</c>), the simple value it wraps (<c>101</c>), or the document's identity.</param>
    /// <param name="tenantId">The tenant whose document to rebuild. Null means the default tenant.</param>
    /// <param name="token"></param>
    /// <remarks>
    ///     <para>
    ///         The same three paths as <see cref="RebuildSingleStreamAsync{T}(Guid, CancellationToken)" />, for an
    ///         asynchronous projection: through this process's daemon when it runs the projection's shard (the daemon
    ///         reads one tag value's events back from the tag tables), refused with
    ///         <see cref="JasperFx.Events.Daemon.IdentityRebuildRefusedException" /> when the shard is live on another
    ///         node, and otherwise folded and stored here. Folded here, an asynchronous projection only reads events up
    ///         to its shard's committed position, so the daemon does not apply the later ones a second time when it next
    ///         runs. An inline projection is folded over every committed event.
    ///     </para>
    ///     <para>
    ///         A tag value whose events fold to nothing, or to a delete, leaves no document.
    ///     </para>
    /// </remarks>
    /// <exception cref="ArgumentException">No single-tag projection produces <typeparamref name="T" />.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    ///     <paramref name="tagValue" /> is neither the projection's tag, the value it wraps, nor the document's identity.
    /// </exception>
    /// <exception cref="JasperFx.Events.Daemon.IdentityRebuildRefusedException">The projection's shard is running on another node.</exception>
    public Task RebuildSingleTagAsync<T>(object tagValue, string? tenantId = null, CancellationToken token = default)
        where T : notnull
        => RebuildSingleTagAsync(typeof(T), tagValue, tenantId, token);

    /// <summary>
    ///     jasperfx#1420: <see cref="RebuildSingleTagAsync{T}" /> for a document type known only as a <see cref="Type" />,
    ///     which <c>IEventStore.RebuildSingleTagAsync</c> forwards to.
    /// </summary>
    internal async Task RebuildSingleTagAsync(Type documentType, object tagValue, string? tenantId,
        CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(documentType);
        ArgumentNullException.ThrowIfNull(tagValue);

        var (source, projection) = singleTagProjectionFor(documentType);

        // Refuses a value of the wrong type before anything is read or written
        var identity = projection.ToIdentity(tagValue);

        await using var session = tenantId == null ? _store.LightweightSession() : _store.LightweightSession(tenantId);
        var database = _store.DatabaseForTenant(session.TenantId) ?? _store.Database;

        var ceiling = long.MaxValue;
        if (source.Lifecycle == JasperFx.Events.Projections.ProjectionLifecycle.Async)
        {
            if (await _store.TryRebuildIdentityThroughDaemonAsync(source, database, session.TenantId, identity, token)
                    .ConfigureAwait(false))
            {
                return;
            }

            ceiling = await committedPositionAsync(source, database, session.TenantId, token).ConfigureAwait(false);
        }

        var events = await ((JasperFx.Events.IEventStore<IDocumentSession, IQuerySession>)_store)
            .LoadEventsForIdentityAsync(database,
                new JasperFx.Events.Projections.IdentityEventLoadRequest(
                    JasperFx.Events.Projections.IdentityEventSource.Tag, session.TenantId, identity, 0, ceiling,
                    int.MaxValue)
                {
                    TagType = projection.TagType,
                    EventTypes = source is JasperFx.Events.Projections.EventFilterable filterable
                        ? filterable.IncludedEventTypes
                        : [],
                    IncludeArchivedEvents = source is JasperFx.Events.Projections.EventFilterable { IncludeArchivedEvents: true },
                    IncludeTags = true
                }, token).ConfigureAwait(false);

        await ((JasperFx.Events.Aggregation.ISingleTagProjection<IDocumentSession>)projection)
            .RebuildIdentityAsync(session, session.TenantId, tagValue, events, token).ConfigureAwait(false);

        await session.SaveChangesAsync(token).ConfigureAwait(false);
    }

    private (JasperFx.Events.Projections.IProjectionSource<IDocumentSession, IQuerySession> Source,
        JasperFx.Events.Aggregation.ISingleTagProjection Projection) singleTagProjectionFor(Type documentType)
    {
        var matches = _store.Options.Projections.All
            .Where(x => x is JasperFx.Events.Aggregation.ISingleTagProjection p && p.DocumentType == documentType)
            .ToArray();

        return matches.Length switch
        {
            1 => (matches[0], (JasperFx.Events.Aggregation.ISingleTagProjection)matches[0]),
            0 => throw new ArgumentException(
                $"No single-tag projection of this store produces {documentType.FullNameInCode()}. Register a SingleTagProjection for it, "
                + "or mark it [AggregateByTag] and register it with Snapshot<T>().", nameof(documentType)),
            _ => throw new ArgumentException(
                $"Several single-tag projections produce {documentType.FullNameInCode()} "
                + $"({string.Join(", ", matches.Select(x => x.Name))}), so which one to rebuild is ambiguous.",
                nameof(documentType))
        };
    }

    // The lowest position the projection's shards committed, for this tenant's shard too under per-tenant
    // partitioning. A shard that never committed reads as zero.
    private async Task<long> committedPositionAsync(
        JasperFx.Events.Projections.IProjectionSource<IDocumentSession, IQuerySession> source, PolecatDatabase database,
        string tenantId, CancellationToken token)
    {
        var shards = source.Shards().Select(x => x.Name).ToList();
        if (_store.Events.UseTenantPartitionedEvents)
        {
            shards.AddRange(shards.Select(x => x.ForTenant(tenantId)).ToArray());
        }

        var identities = shards.Select(x => x.Identity).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var progression = (await database.AllProjectionProgress(token).ConfigureAwait(false))
            .Where(x => identities.Contains(x.ShardName))
            .ToList();

        return progression.Count == 0 ? 0 : progression.Min(x => x.Sequence);
    }

    // ---- runtime tenant onboarding under managed per-tenant partitioning (#335) ----

    /// <summary>
    ///     #1057: the tenant's partition ordinal under Polecat-managed tenant partitioning, the value to write
    ///     into <c>tenant_ordinal</c> in a table of your own partitioned with
    ///     <see cref="StorageFeatures.PartitionPerTenant" />. A tenant that isn't registered yet is registered,
    ///     and its partitions are added, as its first write would. In SQL, <c>{schema}.pc_tenant_ordinal(@tenant_id)</c>
    ///     answers the same for a tenant that is already registered, and <c>NULL</c> otherwise.
    /// </summary>
    /// <exception cref="InvalidOperationException">The store doesn't use Polecat-managed tenant partitioning.</exception>
    public async Task<int> TenantOrdinalAsync(string tenantId, CancellationToken token = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);

        var events = AssertManagedTenantPartitioning();
        var ordinal = await events.TenantOrdinals.ResolveAsync(tenantId, insideTransaction: false, token)
            .ConfigureAwait(false);

        await EnsureTenantSequencesAsync(events, new Dictionary<string, int> { [tenantId] = ordinal }, token)
            .ConfigureAwait(false);

        return ordinal;
    }

    /// <summary>
    ///     Explicitly onboard tenants under the store's managed per-tenant partitioning — the SQL
    ///     Server counterpart of Marten's <c>AddMartenManagedTenantsAsync</c>. Each tenant is
    ///     registered in the <c>pc_tenant_partitions</c> registry, allocated a compact partition
    ///     ordinal, and every managed table (<c>pc_events</c> / <c>pc_streams</c> under
    ///     <c>Events.UseTenantPartitionedEvents</c>, plus all tenant-partitioned document tables) is
    ///     SPLIT for the new ordinals. Idempotent — already-registered tenants keep their ordinal and
    ///     emit no DDL. Under <c>Events.UseTenantPartitionedEvents</c> the per-tenant
    ///     <c>pc_events_sequence_{ordinal}</c> objects are provisioned as well.
    ///     <para>
    ///     Only document tables of document types already registered with the store (schema config or
    ///     prior use) participate in the split; a table created later bakes the full boundary set at
    ///     creation. Tenants are also onboarded lazily on first write — this API exists for explicit
    ///     provisioning with per-table status reporting (partial failures surface per table, Marten
    ///     batch-add parity).
    ///     </para>
    /// </summary>
    /// <returns>Per-table migration statuses for every table wired to the managed strategy.</returns>
    public async Task<TablePartitionStatus[]> AddPolecatManagedTenantsAsync(
        CancellationToken token, params string[] tenantIds)
    {
        var events = AssertManagedTenantPartitioning();
        var manager = events.TenantPartitionManager;
        var logger = events.TenantOrdinals.Logger;

        var result = await events.TenantOrdinals.ProvisionAsync(
                () => manager.AddPartitionsToAllTables(logger, _store.Database, tenantIds, token),
                insideTransaction: false, token)
            .ConfigureAwait(false);

        await EnsureTenantSequencesAsync(events, result.Ordinals, token).ConfigureAwait(false);

        return result.Tables;
    }

    /// <summary>
    ///     Onboard tenants with explicitly assigned partition ordinals — the tenant bucketing seam
    ///     (Weasel 9.18.0 / weasel#362). With
    ///     <c>ManagedTenantPartitions.AllowOrdinalSharing</c> enabled, multiple tenant ids may map to
    ///     one ordinal so small tenants share a physical partition (the mitigation for SQL Server's
    ///     15,000-partition ceiling). Re-registering a tenant with its current ordinal is a no-op;
    ///     re-registering with a different ordinal throws, because existing rows keep the old ordinal.
    /// </summary>
    /// <returns>Per-table migration statuses for every table wired to the managed strategy.</returns>
    public async Task<TablePartitionStatus[]> AddPolecatManagedTenantsAsync(
        IReadOnlyDictionary<string, int> tenantIdToOrdinal, CancellationToken token = default)
    {
        var events = AssertManagedTenantPartitioning();
        var manager = events.TenantPartitionManager;
        var logger = events.TenantOrdinals.Logger;

        var result = await events.TenantOrdinals.ProvisionAsync(
                () => manager.AddPartitionsToAllTables(logger, _store.Database, tenantIdToOrdinal, token),
                insideTransaction: false, token)
            .ConfigureAwait(false);

        await EnsureTenantSequencesAsync(events, result.Ordinals, token).ConfigureAwait(false);

        return result.Tables;
    }

    /// <summary>
    ///     Remove tenants from the store's managed per-tenant partitioning, retaining their rows
    ///     (<see cref="TenantDropBehavior.RetainData" /> — the tenants' data merges into the
    ///     neighboring partition). The counterpart of Marten's <c>RemoveMartenManagedTenantsAsync</c>;
    ///     use the <see cref="TenantDropBehavior" /> overload for data-removing semantics.
    /// </summary>
    public Task RemovePolecatManagedTenantsAsync(string[] tenantIds, CancellationToken token = default)
        => RemovePolecatManagedTenantsAsync(tenantIds, TenantDropBehavior.RetainData, token);

    /// <summary>
    ///     Remove tenants from the store's managed per-tenant partitioning. SQL Server's
    ///     <c>MERGE RANGE</c> only removes the partition boundary — pass
    ///     <see cref="TenantDropBehavior.DeleteData" /> to physically delete the tenants' rows from
    ///     every managed table before the merge (PostgreSQL managed-drop parity, Weasel 9.18.0 /
    ///     weasel#362). An ordinal still shared with other tenants is never merged or purged. Fully
    ///     released ordinals also drop their per-tenant <c>pc_events_sequence_{ordinal}</c> under
    ///     <c>Events.UseTenantPartitionedEvents</c>, and the removed tenants are evicted from the
    ///     in-process caches so a later write re-provisions instead of stamping a stale ordinal.
    ///     <para>
    ///     Under <c>Events.UseTenantPartitionedEvents</c>, a tenant whose ordinal is released also loses
    ///     its <c>pc_event_progression</c> rows, whichever <paramref name="behavior" /> is passed: its
    ///     sequence restarts at 1 if it comes back, so a surviving high-water mark would hide its new
    ///     events from every async projection. <see cref="TenantDropBehavior.DeleteData" /> additionally
    ///     removes what is keyed by tenant but lives outside the partitions: its
    ///     <c>pc_natural_key_*</c> and <c>pc_dcb_tag_version</c> rows. Its <c>pc_event_tag_*</c> rows go
    ///     with its events. A tenant sharing an ordinal keeps all of this, as it keeps its events.
    ///     </para>
    ///     <para>
    ///     Holds the same schema migration lock as a migration or a new tenant's SPLIT, because
    ///     <c>MERGE RANGE</c> is the same kind of change, and throws if it can't be had within
    ///     <see cref="StoreOptions.StartupMigrationLockTimeout" />.
    ///     </para>
    /// </summary>
    public async Task RemovePolecatManagedTenantsAsync(
        string[] tenantIds, TenantDropBehavior behavior, CancellationToken token = default)
    {
        var events = AssertManagedTenantPartitioning();
        var manager = events.TenantPartitionManager;
        var logger = events.TenantOrdinals.Logger;

        await using var conn = _store.Database.CreateConnection();
        await conn.OpenAsync(token).ConfigureAwait(false);

        await using var migrationLock = (await SchemaMigrationLock
            .HoldForFirstUseAsync(_store.Options, conn, insideTransaction: false, token, sharesPartitionObjects: true)
            .ConfigureAwait(false));

        // Hydrate + capture the ordinals of the tenants being dropped BEFORE the drop clears the
        // registry rows, so fully-released ordinals can be identified afterwards. From the database rather
        // than the map this process last loaded (#906), which is missing any tenant another process
        // registered: Weasel would skip one of those with a warning, and leave it registered and SPLIT.
        // The lock is what makes the reload safe, for the reason on TenantPartitionOrdinalRegistry.ProvisionAsync.
        manager.ForceReload();
        await manager.InitializeAsync(_store.Database, token).ConfigureAwait(false);
        var captured = tenantIds
            .Where(t => !string.IsNullOrEmpty(t) && manager.Ordinals.ContainsKey(t))
            .ToDictionary(t => t, t => manager.Ordinals[t], StringComparer.Ordinal);

        if (behavior == TenantDropBehavior.DeleteData)
        {
            var kept = manager.Ordinals.Where(x => !captured.ContainsKey(x.Key)).Select(x => x.Value).ToHashSet();
            var releasing = captured.Values.Distinct().Where(o => !kept.Contains(o)).ToArray();
            await DeleteReferencingDocumentsFirstAsync(conn, releasing, token).ConfigureAwait(false);
        }

        await manager.DropPartitionFromAllTables(logger, _store.Database, tenantIds, behavior, token)
            .ConfigureAwait(false);

        // An ordinal is released only when no remaining tenant references it (ordinal sharing).
        var released = captured.Values
            .Distinct()
            .Where(o => !manager.Ordinals.Values.Contains(o))
            .ToArray();

        if (events.UseTenantPartitionedEvents && released.Length > 0)
        {
            await DropTenantSequencesAsync(events, released, token).ConfigureAwait(false);

            await DeleteReleasedTenantRowsAsync(events,
                captured.Where(x => released.Contains(x.Value)).Select(x => x.Key).ToArray(),
                behavior, token).ConfigureAwait(false);
        }

        foreach (var tenantId in captured.Keys)
        {
            events.TenantOrdinals.Evict(tenantId);
            events.TenantSequences.Evict(tenantId);
        }
    }

    /// <summary>
    ///     Delete every row belonging to one tenant, leaving all other tenants intact: documents of
    ///     every conjoined type, <c>pc_events</c> and <c>pc_streams</c> (with the inline snapshot each
    ///     stream row carries), DCB tag tables, natural-key lookups, full-text token tables, flat-table
    ///     projections, and the tenant's own <c>pc_event_progression</c> rows.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The row-deleting counterpart of
    ///         <see cref="RemovePolecatManagedTenantsAsync(string[], TenantDropBehavior, CancellationToken)" />,
    ///         which requires a PARTITIONED store and drops a partition rather than deleting rows. A
    ///         conjoined store without partitioning had no supported way to offboard a tenant before
    ///         this (polecat#680). Marten's <c>DeleteAllTenantDataAsync</c> and Fisher's equivalent are
    ///         the parity targets.
    ///     </para>
    ///     <para>
    ///         <b>This does not remove the tenant's partition, ordinal or event sequence</b> where the
    ///         store is partition-managed — those are schema objects, and dropping them is
    ///         <c>RemovePolecatManagedTenantsAsync</c>'s job. Call that instead, or afterwards, when the
    ///         tenant is going away for good; use this one when the tenant's DATA should go and its
    ///         registration should stay.
    ///     </para>
    ///     <para>
    ///         Runs in a single transaction, so a failure leaves the tenant wholly present rather than
    ///         half-deleted.
    ///     </para>
    /// </remarks>
    /// <returns>
    ///     Rows deleted per table, for the tables that had any. A store with no multi-tenancy at all
    ///     returns an EMPTY report rather than throwing or deleting anything — see
    ///     <paramref name="tenantId" />.
    /// </returns>
    /// <param name="tenantId">
    ///     The tenant to erase. Required: an empty id is refused rather than treated as the default
    ///     tenant, because "delete everything belonging to nobody in particular" is never what a caller
    ///     of this method meant.
    /// </param>
    /// <param name="token"></param>
    /// <seealso href="https://github.com/JasperFx/polecat/issues/680" />
    public async Task<IReadOnlyDictionary<string, int>> DeleteAllTenantDataAsync(
        string tenantId, CancellationToken token = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);

        // A store with no conjoined documents and no conjoined events keeps no tenant_id worth
        // filtering on, so there is nothing this could delete that would not be everything. Returning
        // an empty report rather than throwing keeps a tenant-offboarding routine that runs across a
        // mix of stores from having to special-case the single-tenanted ones — and rather than
        // deleting nothing SILENTLY, the empty report says so.
        if (!_store.Options.HasAnyConjoinedDocuments &&
            _store.Options.Tenancy?.Cardinality != JasperFx.Descriptors.DatabaseCardinality.StaticMultiple)
        {
            return new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        }

        // Under database-per-tenant the tenant's rows live in ITS database, not the store's default
        // one. Resolving the database from the tenant id is what makes this correct on both tenancy
        // shapes; a store-level connection string would wipe the wrong database's default tenant.
        var connectionString = ResolveTenantConnectionString(tenantId);

        var cleaner = new Internal.TenantDataCleaner(
            tenantId,
            _store.Options.ConnectionSourceFor(connectionString),
            _store.Options.DatabaseSchemaName,
            _store.Events.ProgressionTableName,
            _store.Options.ResiliencePipeline,
            _store.Options.Advanced.UseUnicodeKeys);

        var deleted = await cleaner.ExecuteAsync(token).ConfigureAwait(false);

        // The tenant's rows are gone, so any cached ordinal/sequence handle for it describes a tenant
        // whose data no longer exists. Leave the registry alone (see the remarks) but drop the caches
        // so a later write re-reads rather than trusting a stale view.
        _store.Events.TenantOrdinals.Evict(tenantId);
        _store.Events.TenantSequences.Evict(tenantId);

        return deleted;
    }

    /// <summary>
    ///     The connection string holding <paramref name="tenantId" />'s rows — its own database under
    ///     database-per-tenant tenancy, otherwise the store's.
    /// </summary>
    private string ResolveTenantConnectionString(string tenantId)
    {
        // GetConnectionFactory is the tenancy's own tenant→database routing, so this stays correct
        // for both shapes without the caller knowing which one it has: a single-database tenancy
        // hands back the store's connection, a database-per-tenant one hands back that tenant's.
        var factory = _store.Options.Tenancy?.GetConnectionFactory(tenantId);
        return factory?.ConnectionString ?? _store.Options.ConnectionString;
    }

    // ---- rolling time-window range partitions (#386) ----

    /// <summary>
    ///     Roll every document table configured with
    ///     <c>PartitionOn(x =&gt; x.Timestamp).ByRollingRange(...)</c> forward to its current window and
    ///     retire the periods that have aged past the policy's retention floor. Idempotent, and safe to
    ///     run on every startup.
    ///     <para>
    ///     Polecat already runs this at startup when the host opted into
    ///     <c>ApplyAllDatabaseChangesOnStartup()</c>. Call it yourself on whatever cadence the period
    ///     size demands (an hourly window needs a far tighter cadence than a monthly one) if the process
    ///     is long-lived enough to outrun the number of periods provisioned ahead.
    ///     </para>
    ///     <para>
    ///     Retiring a period destroys the rows in it. That is the point: it is what makes time-based
    ///     retention a partition <c>TRUNCATE</c> — an O(1) page deallocation — instead of a mass
    ///     <c>DELETE</c>. Use <see cref="RollPartitionsForwardAsync" /> for the purely additive half.
    ///     </para>
    /// </summary>
    /// <returns>Per-table statuses for every table wired to a rolling-window strategy.</returns>
    /// <seealso href="https://github.com/JasperFx/polecat/issues/386" />
    public Task<TablePartitionStatus[]> ApplyRollingPartitionsAsync(CancellationToken token = default)
        => RollingPartitions.ApplyAsync(RollingPartitionDatabases(), NullLogger.Instance,
            rollForward: true, dropAged: true, token);

    /// <summary>
    ///     The purely additive half of <see cref="ApplyRollingPartitionsAsync" />: SPLIT in the boundaries
    ///     of the current window that the partition function does not carry yet. Nothing is truncated or
    ///     merged, so this is safe to run without making a retention decision.
    /// </summary>
    public Task<TablePartitionStatus[]> RollPartitionsForwardAsync(CancellationToken token = default)
        => RollingPartitions.ApplyAsync(RollingPartitionDatabases(), NullLogger.Instance,
            rollForward: true, dropAged: false, token);

    /// <summary>
    ///     The retention half of <see cref="ApplyRollingPartitionsAsync" />: truncate and then
    ///     <c>MERGE RANGE</c> away every rolling-window period older than its policy's retention floor.
    ///     Only boundaries the policy itself would have produced are considered, so a hand-added boundary
    ///     — or one left over from a different period size — is left strictly alone.
    /// </summary>
    public Task<TablePartitionStatus[]> DropAgedRollingPartitionsAsync(CancellationToken token = default)
        => RollingPartitions.ApplyAsync(RollingPartitionDatabases(), NullLogger.Instance,
            rollForward: false, dropAged: true, token);

    /// <summary>
    ///     Advance the async daemon's high water mark to the highest committed event sequence, in every
    ///     database this store reaches. Use with caution: any event below that sequence whose append has
    ///     not committed yet, and any gap the detector was waiting on, is skipped by every async
    ///     projection and subscription for good. Meant for jump-starting a daemon whose mark is held
    ///     behind a gap that will never fill, or for retrofitting async projections onto a large store
    ///     that has never run them. Mirrors Marten's and Fisher's method of the same name (#786).
    /// </summary>
    /// <remarks>
    ///     The mark only ever moves forward. Under per-tenant partitioned events
    ///     (<c>Events.UseTenantPartitionedEvents</c>) the daemon tracks one mark per tenant, so this
    ///     advances <b>every</b> registered tenant's mark to that tenant's own committed ceiling; the
    ///     store-global row means nothing there and is left alone. A running daemon picks the new mark
    ///     up on its next detection cycle.
    /// </remarks>
    public async Task AdvanceHighWaterMarkToLatestAsync(CancellationToken token = default)
    {
        foreach (var database in RollingPartitionDatabases())
        {
            await advanceHighWaterMarkAsync(database, tenantId: null, token).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Advance the high water mark to the highest committed event sequence for one tenant. Under
    ///     per-tenant partitioned events that is the tenant's own mark; otherwise it is the store-global
    ///     mark of the database the tenant lives in, which on a single-database store is every tenant's
    ///     (Marten's and Fisher's behavior). Use with caution — see
    ///     <see cref="AdvanceHighWaterMarkToLatestAsync(CancellationToken)" />.
    /// </summary>
    public async Task AdvanceHighWaterMarkToLatestAsync(string tenantId, CancellationToken token = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);

        var database = _store.Options.Tenancy is null or DefaultTenancy
            ? _store.Database
            : _store.Options.Tenancy.GetDatabase(tenantId);

        await advanceHighWaterMarkAsync(database, tenantId, token).ConfigureAwait(false);
    }

    internal async Task<IReadOnlyList<JasperFx.Events.Daemon.HighWater.HighWaterMarkAdvance>> advanceHighWaterMarkAsync(
        PolecatDatabase database, string? tenantId, CancellationToken token)
    {
        // The convenience overloads keep #794's meaning, which is Marten's and Fisher's: on a store with one
        // mark per database, a named tenant advances its database's mark. The IEventStore contract is
        // stricter (jasperfx#1031) and refuses that instead — see DocumentStore.HighWaterAdvance.
        var partitioned = database.Events.UseTenantPartitionedEvents;
        return await _store.AdvanceHighWaterMarksAsync(database,
            partitioned ? (tenantId == null ? [] : [tenantId]) : null, null, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Run one query against every database the store knows about and flatten the results. Multi-database
    ///     tenancies (database per tenant, master table) have no session that spans databases, so this opens a
    ///     query session per database with bounded parallelism. Mirrors Marten's method of the same name.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The query reads every tenant. For conjoined (multi-tenanted) documents and events, each session
    ///         reads every tenant's rows in its database wherever an ordinary session would read only its own
    ///         tenant: LINQ queries, <c>LoadAsync()</c> / <c>LoadManyAsync()</c>, <c>LoadJsonAsync()</c>,
    ///         <c>CheckExistsAsync()</c>, event queries and <c>FetchStreamAsync()</c>. An <c>AnyTenant()</c> or
    ///         <c>TenantIsOneOf(...)</c> in the query still applies as written.
    ///     </para>
    ///     <para>
    ///         Results are grouped per database: each database's items stay together, in the order the store's
    ///         tenancy listed the databases for this call. That order is not guaranteed to be the same from one
    ///         call to the next.
    ///     </para>
    /// </remarks>
    /// <param name="query">The query to run in each database</param>
    /// <param name="maxParallelism">
    ///     How many databases are queried concurrently. Each slot holds one connection to a different database.
    /// </param>
    /// <param name="token"></param>
    public Task<IReadOnlyList<T>> QueryAcrossAllDatabasesAsync<T>(
        Func<IQuerySession, CancellationToken, Task<IReadOnlyList<T>>> query,
        int maxParallelism = 8,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        return QueryAcrossAllDatabasesAsync<T>((session, _, ct) => query(session, ct), maxParallelism, token);
    }

    /// <summary>
    ///     Like <see cref="QueryAcrossAllDatabasesAsync{T}(Func{IQuerySession,CancellationToken,Task{IReadOnlyList{T}}},int,CancellationToken)" />,
    ///     but also hands the <see cref="PolecatDatabase" /> to the query, for work that lives beside the
    ///     documents rather than in them, such as the async daemon progression. The same remarks about tenants
    ///     and the order of the results apply.
    /// </summary>
    public async Task<IReadOnlyList<T>> QueryAcrossAllDatabasesAsync<T>(
        Func<IQuerySession, PolecatDatabase, CancellationToken, Task<IReadOnlyList<T>>> query,
        int maxParallelism = 8,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxParallelism, 1);

        var databases = await allDatabasesAsync(token).ConfigureAwait(false);

        return await queryDatabasesAsync(databases.Select(x => (x, SessionTenantScope.AllTenants)).ToArray(),
            query, maxParallelism, token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Run one query for the given tenants only. Only the databases that hold those tenants are visited, and
    ///     each session reads only those tenants' rows of conjoined documents and events, as if the query said
    ///     <c>TenantIsOneOf(tenantIds)</c>. Otherwise the same as
    ///     <see cref="QueryAcrossAllDatabasesAsync{T}(Func{IQuerySession,CancellationToken,Task{IReadOnlyList{T}}},int,CancellationToken)" />.
    /// </summary>
    /// <param name="query">The query to run in each database</param>
    /// <param name="maxParallelism">
    ///     How many databases are queried concurrently. Each slot holds one connection to a different database.
    /// </param>
    /// <param name="token"></param>
    /// <param name="tenantIds">The tenants to read. No tenant ids is an empty result.</param>
    /// <exception cref="JasperFx.MultiTenancy.UnknownTenantIdException">A tenant id the store does not know</exception>
    public Task<IReadOnlyList<T>> QueryAcrossAllDatabasesAsync<T>(
        Func<IQuerySession, CancellationToken, Task<IReadOnlyList<T>>> query,
        int maxParallelism,
        CancellationToken token,
        params string[] tenantIds)
    {
        ArgumentNullException.ThrowIfNull(query);
        return QueryAcrossAllDatabasesAsync<T>((session, _, ct) => query(session, ct), maxParallelism, token,
            tenantIds);
    }

    /// <summary>
    ///     Like <see cref="QueryAcrossAllDatabasesAsync{T}(Func{IQuerySession,CancellationToken,Task{IReadOnlyList{T}}},int,CancellationToken,string[])" />,
    ///     but also hands the <see cref="PolecatDatabase" /> to the query.
    /// </summary>
    /// <exception cref="JasperFx.MultiTenancy.UnknownTenantIdException">A tenant id the store does not know</exception>
    public async Task<IReadOnlyList<T>> QueryAcrossAllDatabasesAsync<T>(
        Func<IQuerySession, PolecatDatabase, CancellationToken, Task<IReadOnlyList<T>>> query,
        int maxParallelism,
        CancellationToken token,
        params string[] tenantIds)
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(tenantIds);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxParallelism, 1);

        var distinct = tenantIds.Distinct().ToArray();
        if (distinct.Length == 0) return [];

        // FindDatabaseAsync is the read-only lookup: it never registers or provisions a tenant. Grouped by
        // connection string, because a database-per-tenant tenancy has a PolecatDatabase per tenant even when
        // two tenants are in one database, and that database is read once.
        var tenancy = _store.Options.Tenancy;
        var tenantsByDatabase = new Dictionary<string, (PolecatDatabase Database, List<string> TenantIds)>(
            StringComparer.OrdinalIgnoreCase);
        foreach (var tenantId in distinct)
        {
            var found = tenancy == null
                ? _store.Database
                : await tenancy.FindDatabaseAsync(tenantId, token).ConfigureAwait(false)
                  ?? throw new JasperFx.MultiTenancy.UnknownTenantIdException(tenantId);

            if (!tenantsByDatabase.TryGetValue(found.ConnectionString, out var group))
            {
                group = (found, new List<string>());
                tenantsByDatabase[found.ConnectionString] = group;
            }

            group.TenantIds.Add(tenantId);
        }

        return await queryDatabasesAsync(
            tenantsByDatabase.Values.Select(x => (x.Database, SessionTenantScope.For(x.TenantIds.ToArray())))
                .ToArray(), query, maxParallelism, token).ConfigureAwait(false);
    }

    private async Task<IReadOnlyList<T>> queryDatabasesAsync<T>(
        (PolecatDatabase Database, SessionTenantScope Scope)[] targets,
        Func<IQuerySession, PolecatDatabase, CancellationToken, Task<IReadOnlyList<T>>> query,
        int maxParallelism,
        CancellationToken token)
    {
        var perDatabase = new IReadOnlyList<T>[targets.Length];
        await Parallel.ForEachAsync(
                Enumerable.Range(0, targets.Length),
                new ParallelOptions { MaxDegreeOfParallelism = maxParallelism, CancellationToken = token },
                async (index, ct) =>
                {
                    var (database, scope) = targets[index];
                    var options = SessionOptions.ForDatabase(database);
                    options.TenantScope = scope;

                    await using var session = _store.QuerySession(options);
                    perDatabase[index] = await query(session, database, ct).ConfigureAwait(false);
                })
            .ConfigureAwait(false);

        return perDatabase.SelectMany(x => x).ToList();
    }

    /// <summary>
    ///     Every database of this store, looked up again for a dynamic tenancy (master table), and each physical
    ///     database once: a database-per-tenant tenancy has a PolecatDatabase per tenant even when two tenants
    ///     are in one database.
    /// </summary>
    private async Task<IReadOnlyList<PolecatDatabase>> allDatabasesAsync(CancellationToken token)
    {
        if (_store.Options.Tenancy is not { } tenancy) return [_store.Database];

        var databases = await tenancy.BuildDatabasesAsync(token).ConfigureAwait(false);
        if (databases.Count == 0)
        {
            throw new InvalidOperationException(
                "The document store has no databases registered with its tenancy. Add a tenant, or query one " +
                "tenant's database with a session for that tenant.");
        }

        return databases.DistinctBy(x => x.ConnectionString, StringComparer.OrdinalIgnoreCase).ToList();
    }

    /// <summary>
    ///     Every database this store can reach — one per tenant under a database-per-tenant tenancy,
    ///     otherwise just the store's own. #514.
    /// </summary>
    private IEnumerable<string> AllDatabaseConnectionStrings()
    {
        var databases = _store.Options.Tenancy?.AllDatabases();
        if (databases is not { Count: > 0 })
        {
            return [_store.Options.ConnectionString];
        }

        return databases.Select(d => d.ConnectionString).Distinct(StringComparer.OrdinalIgnoreCase);
    }

    private IEnumerable<PolecatDatabase> RollingPartitionDatabases() =>
        _store.Options.Tenancy?.AllDatabases() ?? [_store.Database];

    private Events.EventGraph AssertManagedTenantPartitioning()
    {
        var events = _store.Events;
        if (!events.AnyTenantPartitioning)
        {
            throw new InvalidOperationException(
                "Managed per-tenant partitioning is not enabled for this store. Enable " +
                "Events.UseTenantPartitionedEvents and/or " +
                "StoreOptions.Policies.PartitionMultiTenantedDocumentsUsingPolecatManagement() first.");
        }

        return events;
    }

    private static Task EnsureTenantSequencesAsync(
        Events.EventGraph events, IReadOnlyDictionary<string, int> ordinals, CancellationToken token)
    {
        return events.UseTenantPartitionedEvents && ordinals.Count > 0
            ? events.TenantSequences.EnsureSequencesForOrdinalsAsync(ordinals.Values, token)
            : Task.CompletedTask;
    }

    /// <summary>
    ///     What a released tenant leaves behind outside the managed tables (#842). Weasel's drop only
    ///     knows the tables partitioned by tenant, and neither of these is.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Natural key tables have no foreign key under conjoined tenancy, so nothing else ever
    ///         removes their rows: the tenant could not reuse a key it no longer has a stream for, and
    ///         the values themselves outlived a delete someone may be relying on for erasure.
    ///         <c>pc_dcb_tag_version</c> holds the tenant's tag values as text for the same reason.
    ///     </para>
    ///     <para>
    ///         Tables are discovered rather than walked from configuration, for the reason
    ///         <see cref="Internal.TenantDataCleaner" /> gives: a tenant removal that misses a table a
    ///         different deployment configured is worse than one that fails.
    ///     </para>
    /// </remarks>
    private async Task DeleteReleasedTenantRowsAsync(Events.EventGraph events, string[] tenantIds,
        TenantDropBehavior behavior, CancellationToken token)
    {
        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, schema, progressionTable, tenants, deleteData, unicode, skipTables) = state;

            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            var tables = new List<string>();
            if (deleteData)
            {
                await using var find = conn.CreateCommand();
                find.CommandText = $"""
                    SELECT t.name
                    FROM sys.tables t
                    JOIN sys.schemas s ON t.schema_id = s.schema_id
                    JOIN sys.columns c ON c.object_id = t.object_id
                    WHERE s.name = @schema AND c.name = 'tenant_id'
                      AND (t.name LIKE 'pc[_]natural[_]key[_]%' OR t.name = {Internal.SqlEscaping.Literal(Events.Schema.DcbTagVersionTable.TableName)})
                    ORDER BY t.name;
                    """;
                find.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;

                await using var reader = (await find.ExecuteReaderAsync(ct).ConfigureAwait(false));
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    tables.Add(reader.GetString(0));
                }
            }

            await using var tx = (await Internal.Sessions.SqlTransactionRequests.BeginAsync(
                conn, IsolationLevel.ReadCommitted, ct).ConfigureAwait(false));

            foreach (var tenantId in tenants)
            {
                foreach (var table in tables)
                {
                    await using var delete = conn.CreateCommand();
                    delete.Transaction = tx;
                    delete.CommandText =
                        $"DELETE FROM {Internal.SqlEscaping.QualifiedName(schema, table)} WHERE tenant_id = @tenant;";
                    delete.Parameters.Add("@tenant", Storage.KeyColumns.DbType(unicode), 250).Value = tenantId;
                    await delete.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await using var progression = conn.CreateCommand();
                progression.Transaction = tx;
                progression.CommandText = Internal.TenantDataCleaner.ProgressionDeleteSql(progressionTable);
                progression.Parameters.Add("@suffix", Storage.KeyColumns.DbType(unicode), 500).Value =
                    Internal.TenantDataCleaner.ProgressionNameSuffix(tenantId);
                await progression.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                // #1054 (marten#6007): its recorded high water skips and late events too, for the same reason as
                // its progression rows: its sequence restarts at 1, and its new events would be read as filling
                // its old skipped ranges
                foreach (var table in skipTables)
                {
                    await using var skips = conn.CreateCommand();
                    skips.Transaction = tx;
                    skips.CommandText =
                        $"IF OBJECT_ID({Internal.SqlEscaping.Literal(table)}, 'U') IS NOT NULL DELETE FROM {table} WHERE tenant_id = @tenant;";
                    skips.Parameters.Add("@tenant", Storage.KeyColumns.DbType(unicode), 250).Value = tenantId;
                    await skips.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }

            await Internal.Sessions.SqlTransactionRequests.CommitAsync(tx, ct).ConfigureAwait(false);
        }, (_store.Options.ConnectionSourceFor(_store.Options.ConnectionString), events.DatabaseSchemaName, events.ProgressionTableName, tenantIds,
            behavior == TenantDropBehavior.DeleteData, _store.Options.Advanced.UseUnicodeKeys,
            new[] { events.HighWaterSkipsTableName, events.HighWaterLateEventsTableName,
                    // marten#6003 / #1053: its parked identities and slice index rows hold positions in the sequence
                    // that restarts too
                    events.ParkedIdentitiesTableName }
                .Concat(Events.Schema.SliceIndexTable.QualifiedTableNames(_store.Options)).ToArray()), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     Drop the per-tenant event sequences of fully-released ordinals (the #335 analogue of
    ///     Marten's orphan-sequence cleanup on tenant removal).
    /// </summary>
    private async Task DropTenantSequencesAsync(Events.EventGraph events, int[] ordinals, CancellationToken token)
    {
        var schema = events.DatabaseSchemaName;
        var connStr = _store.Options.ConnectionString;

        await _resilience.ExecuteAsync(static async (state, ct) =>
        {
            var (connections, schemaName, released) = state;
            await using var conn = connections.Create();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            foreach (var ordinal in released)
            {
                await Events.Schema.TenantEventSequenceRegistry.SequenceFor(schemaName, ordinal).Drop(conn, ct)
                    .ConfigureAwait(false);
            }
        }, (_store.Options.ConnectionSourceFor(connStr), schema, ordinals), token).ConfigureAwait(false);
    }

    /// <summary>
    ///     #1075: delete a released ordinal's rows from every tenant-partitioned document table that has a
    ///     foreign key to another one, children first, before Weasel's <c>DeleteData</c> purge runs.
    /// </summary>
    /// <remarks>
    ///     Weasel purges the managed tables in the order the document schema yields them, which puts a referenced
    ///     table ahead of the tables pointing at it. Its <c>DELETE</c> then fails on the foreign key, and it
    ///     logs that and leaves the table's boundary in place. With the referencing rows already gone,
    ///     every table it purges afterwards has nothing pointing into it.
    /// </remarks>
    private async Task DeleteReferencingDocumentsFirstAsync(SqlConnection conn, int[] ordinals, CancellationToken token)
    {
        if (ordinals.Length == 0) return;

        var partitioned = _store.Options.Providers.AllProviders
            .Select(x => x.Mapping)
            .Where(x => x.TenantPartitioned)
            .ToArray();

        string tableFor(DocumentMapping mapping) => SqlEscaping.QualifiedName(mapping.DatabaseSchemaName, mapping.TableName);

        var edges = new List<(string Child, string Parent)>();
        foreach (var mapping in partitioned)
        {
            foreach (var fk in mapping.ForeignKeys)
            {
                var reference = new DocumentMapping(fk.ReferenceDocumentType, _store.Options);
                if (reference.TenantPartitioned)
                {
                    edges.Add((tableFor(mapping), tableFor(reference)));
                }
            }
        }

        if (edges.Count == 0) return;

        var children = edges.Select(x => x.Child).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        foreach (var table in TenantDataCleaner.OrderChildrenFirst(children, edges))
        {
            foreach (var ordinal in ordinals)
            {
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = $"DELETE FROM {table} WHERE {DocumentMapping.TenantOrdinalColumn} = @ordinal;";
                cmd.Parameters.Add("@ordinal", SqlDbType.Int).Value = ordinal;
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            }
        }
    }
}
