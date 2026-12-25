using JasperFx;
using JasperFx.Events.Projections;
using Polecat.Linq;
using Polecat.Projections;
using Polecat.Tests.Harness;
using Polecat.Tests.Projections;
using Polecat.TestUtils;
using Weasel.Core;
using Weasel.SqlServer.Tables.Partitioning;

namespace Polecat.Tests.Storage;

public class PartitionedTenantDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

public class OptedOutTenantDoc
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
}

public record PartitionedTallyIncrement;

public class PartitionedVersionedTally
{
    public Guid Id { get; set; }
    public int Count { get; set; }
}

public partial class PartitionedVersionedTallyProjection : SingleStreamProjection<PartitionedVersionedTally, Guid>
{
    public PartitionedVersionedTally Create(PartitionedTallyIncrement _) => new() { Count = 1 };

    public void Apply(PartitionedTallyIncrement _, PartitionedVersionedTally tally) => tally.Count++;
}

/// <summary>
///     Covers #335 scopes 1 + 3 + 4 — managed per-tenant partitioning of conjoined document tables:
///     the AllDocumentsAreMultiTenantedWithPartitioning / PartitionMultiTenantedDocumentsUsingPolecatManagement
///     policies, the tenant_ordinal schema shape + server-side ordinal resolution on every write path
///     (upsert, insert, update, bulk), per-type opt-out, config guards, and the
///     AddPolecatManagedTenantsAsync / RemovePolecatManagedTenantsAsync runtime onboarding APIs with
///     TenantDropBehavior semantics.
/// </summary>
[Collection("tenant-partitioning")]
public class tenant_partitioned_documents_tests : IAsyncLifetime
{
    private const string Schema = "pt_docs";

    public async ValueTask InitializeAsync()
    {
        await TestSchema.DropSchemaTablesAsync(Schema);
        await PartitionTestCleanup.DropEventsPartitionObjectsAsync();
        await TestSchema.DropSequencesAsync(Schema);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static DocumentStore CreateStore(Action<StoreOptions>? configure = null)
    {
        return DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = Schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.Policies.AllDocumentsAreMultiTenantedWithPartitioning();
            configure?.Invoke(opts);
        });
    }

    [Fact]
    public void all_documents_policy_forces_conjoined_tenancy()
    {
        using var store = CreateStore();
        store.Options.Events.TenancyStyle.ShouldBe(TenancyStyle.Conjoined);
    }

    [Fact]
    public void management_only_policy_requires_conjoined_tenancy()
    {
        var ex = Should.Throw<InvalidOperationException>(() => DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            // TenancyStyle left at the default (Single)
            opts.Policies.PartitionMultiTenantedDocumentsUsingPolecatManagement();
        }));

        ex.Message.ShouldContain("Conjoined");
    }

    [Fact]
    public async Task document_table_is_partitioned_and_writes_carry_the_tenant_ordinal()
    {
        using var store = CreateStore();

        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            red.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "red-1" });
            red.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "red-2" });
            await red.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var blue = store.LightweightSession(new SessionOptions { TenantId = "Blue" }))
        {
            blue.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "blue-1" });
            await blue.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // The table carries tenant_ordinal, and every row's ordinal matches its tenant's
        // registry assignment — SQL Server's $PARTITION proves physical placement (RANGE RIGHT:
        // ordinal N lands in partition N + 1).
        (await TestSchema.ColumnExistsAsync(Schema, "pc_doc_partitionedtenantdoc", "tenant_ordinal"))
            .ShouldBeTrue();

        var rows = await TestSchema.QueryAsync($"""
            SELECT d.tenant_id, d.tenant_ordinal, tp.ordinal,
                   $PARTITION.pf_{Schema}_pc_doc_partitionedtenantdoc_tenant_ordinal(d.tenant_ordinal) AS p,
                   COUNT(*) AS c
            FROM [{Schema}].[pc_doc_partitionedtenantdoc] d
            JOIN [{Schema}].[pc_tenant_partitions] tp ON tp.tenant_id = d.tenant_id
            GROUP BY d.tenant_id, d.tenant_ordinal, tp.ordinal,
                     $PARTITION.pf_{Schema}_pc_doc_partitionedtenantdoc_tenant_ordinal(d.tenant_ordinal)
            ORDER BY d.tenant_id
            """);

        rows.Count.ShouldBe(2);
        rows.Select(r => r[3]).Distinct().Count().ShouldBe(2); // distinct physical partitions
        foreach (var row in rows)
        {
            ((int)row[1]).ShouldBe((int)row[2]); // row ordinal == registry ordinal
        }

        rows.Single(r => (string)r[0] == "Red")[4].ShouldBe(2);
        rows.Single(r => (string)r[0] == "Blue")[4].ShouldBe(1);
    }

    [Fact]
    public async Task load_update_and_delete_round_trip_per_tenant()
    {
        using var store = CreateStore();
        var redId = Guid.NewGuid();
        var blueId = Guid.NewGuid();

        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            red.Store(new PartitionedTenantDoc { Id = redId, Name = "red" });
            await red.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var blue = store.LightweightSession(new SessionOptions { TenantId = "Blue" }))
        {
            blue.Store(new PartitionedTenantDoc { Id = blueId, Name = "blue" });
            await blue.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // Cross-tenant isolation on loads.
        await using (var redQuery = store.QuerySession(new SessionOptions { TenantId = "Red" }))
        {
            (await redQuery.LoadAsync<PartitionedTenantDoc>(redId, TestContext.Current.CancellationToken))!.Name.ShouldBe("red");
            (await redQuery.LoadAsync<PartitionedTenantDoc>(blueId, TestContext.Current.CancellationToken)).ShouldBeNull();
        }

        // Update through the MERGE matched branch (partition-eliminated by tenant_ordinal).
        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            red.Store(new PartitionedTenantDoc { Id = redId, Name = "red-updated" });
            await red.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // session.Update (the update-only SQL path).
        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            red.Update(new PartitionedTenantDoc { Id = redId, Name = "red-updated-again" });
            await red.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // session.Insert (the insert-only MERGE path).
        var redSecondId = Guid.NewGuid();
        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            red.Insert(new PartitionedTenantDoc { Id = redSecondId, Name = "red-inserted" });
            await red.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var redQuery = store.QuerySession(new SessionOptions { TenantId = "Red" }))
        {
            (await redQuery.LoadAsync<PartitionedTenantDoc>(redId, TestContext.Current.CancellationToken))!.Name.ShouldBe("red-updated-again");
            (await redQuery.LoadAsync<PartitionedTenantDoc>(redSecondId, TestContext.Current.CancellationToken))!.Name.ShouldBe("red-inserted");
        }

        // Delete only touches the owning tenant.
        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            red.Delete<PartitionedTenantDoc>(redId);
            await red.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var redQuery = store.QuerySession(new SessionOptions { TenantId = "Red" }))
        {
            (await redQuery.LoadAsync<PartitionedTenantDoc>(redId, TestContext.Current.CancellationToken)).ShouldBeNull();
        }

        await using (var blueQuery = store.QuerySession(new SessionOptions { TenantId = "Blue" }))
        {
            (await blueQuery.LoadAsync<PartitionedTenantDoc>(blueId, TestContext.Current.CancellationToken))!.Name.ShouldBe("blue");
        }
    }

    [Fact]
    public async Task for_tenant_writes_resolve_the_override_tenants_ordinal()
    {
        using var store = CreateStore();
        var greenId = Guid.NewGuid();

        // A session for one tenant writing via ForTenant for another must provision + stamp the
        // OVERRIDE tenant's ordinal.
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            session.ForTenant("Green").Store(new PartitionedTenantDoc { Id = greenId, Name = "green" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        var rows = await TestSchema.QueryAsync($"""
            SELECT d.tenant_ordinal, tp.ordinal
            FROM [{Schema}].[pc_doc_partitionedtenantdoc] d
            JOIN [{Schema}].[pc_tenant_partitions] tp ON tp.tenant_id = 'Green'
            WHERE d.tenant_id = 'Green'
            """);
        rows.Count.ShouldBe(1);
        ((int)rows[0][0]).ShouldBe((int)rows[0][1]);

        await using var query = store.QuerySession(new SessionOptions { TenantId = "Green" });
        (await query.LoadAsync<PartitionedTenantDoc>(greenId, TestContext.Current.CancellationToken))!.Name.ShouldBe("green");
    }

    [Fact]
    public async Task bulk_insert_provisions_and_stamps_the_tenant_ordinal()
    {
        using var store = CreateStore();

        var docs = Enumerable.Range(1, 5)
            .Select(i => new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = $"bulk-{i}" })
            .ToArray();
        await store.Advanced.BulkInsertAsync(docs, BulkInsertMode.InsertsOnly, 2, "Bulky", TestContext.Current.CancellationToken);

        var rows = await TestSchema.QueryAsync($"""
            SELECT COUNT(*)
            FROM [{Schema}].[pc_doc_partitionedtenantdoc] d
            JOIN [{Schema}].[pc_tenant_partitions] tp ON tp.tenant_id = d.tenant_id
            WHERE d.tenant_id = 'Bulky' AND d.tenant_ordinal = tp.ordinal
            """);
        ((int)rows[0][0]).ShouldBe(5);
    }

    [Fact]
    public async Task per_type_opt_out_keeps_a_plain_conjoined_table()
    {
        using var store = CreateStore(opts =>
            opts.Policies.ForDocument<OptedOutTenantDoc>(p => p.DisableTenantPartitioning = true));

        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            session.Store(new OptedOutTenantDoc { Id = Guid.NewGuid(), Name = "plain" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        (await TestSchema.ColumnExistsAsync(Schema, "pc_doc_optedouttenantdoc", "tenant_ordinal"))
            .ShouldBeFalse();
    }

    [Fact]
    public void combining_with_range_partitioning_throws()
    {
        var ex = Should.Throw<NotSupportedException>(() => CreateStore(opts =>
            opts.Schema.For<PartitionedTenantDoc>()
                .PartitionByRange(x => x.Id, Guid.NewGuid())));

        ex.Message.ShouldContain("one partition scheme");
    }

    [Fact]
    public async Task add_managed_tenants_reports_per_table_statuses_and_splits_registered_tables()
    {
        using var store = CreateStore(opts => opts.Schema.For<PartitionedTenantDoc>());

        // Materialize the registered document table (plus the shared registry) up front.
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        var statuses = await store.Advanced.AddPolecatManagedTenantsAsync(
            CancellationToken.None, "t1", "t2");

        statuses.ShouldNotBeEmpty();
        statuses.ShouldContain(s =>
            s.Identifier.QualifiedName == $"{Schema}.pc_doc_partitionedtenantdoc"
            && s.Status == PartitionMigrationStatus.Complete);

        // Idempotent — a second add of the same tenants emits no failures and keeps ordinals.
        var again = await store.Advanced.AddPolecatManagedTenantsAsync(CancellationToken.None, "t1");
        again.ShouldAllBe(s => s.Status == PartitionMigrationStatus.Complete);

        var registry = await TestSchema.QueryAsync(
            $"SELECT tenant_id, ordinal FROM [{Schema}].[pc_tenant_partitions] ORDER BY ordinal");
        registry.Count.ShouldBe(2);

        // Writes for an onboarded tenant flow straight through (cached or registry-resolved).
        await using var session = store.LightweightSession(new SessionOptions { TenantId = "t1" });
        session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "onboarded" });
        await session.SaveChangesAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>
    ///     marten#6396 parity: Marten's <c>DeleteAllDocumentsAsync</c> truncated its managed tenant registry, which
    ///     unregistered every tenant of a partitioned store while their partitions stayed behind. The registry is
    ///     configuration, not documents; Polecat's clean only touches the document and flat tables.
    /// </summary>
    [Fact]
    public async Task deleting_all_documents_leaves_the_managed_tenant_registry_alone()
    {
        var ct = TestContext.Current.CancellationToken;
        using var store = CreateStore(opts => opts.Schema.For<PartitionedTenantDoc>());
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: ct);
        await store.Advanced.AddPolecatManagedTenantsAsync(ct, "t1", "t2");

        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "t1" }))
        {
            session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "before the clean" });
            await session.SaveChangesAsync(ct);
        }

        var before = await TestSchema.QueryAsync(
            $"SELECT tenant_id, ordinal FROM [{Schema}].[pc_tenant_partitions] ORDER BY ordinal");

        await store.Advanced.Clean.DeleteAllDocumentsAsync(ct);

        var after = await TestSchema.QueryAsync(
            $"SELECT tenant_id, ordinal FROM [{Schema}].[pc_tenant_partitions] ORDER BY ordinal");
        after.Count.ShouldBe(2);
        after.Select(r => (r[0], r[1])).ShouldBe(before.Select(r => (r[0], r[1])));

        await using var query = store.QuerySession("t1");
        (await query.Query<PartitionedTenantDoc>().CountAsync(ct)).ShouldBe(0);
    }

    [Fact]
    public async Task remove_managed_tenants_with_delete_data_purges_the_tenants_rows()
    {
        using var store = CreateStore();

        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Doomed" }))
        {
            session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "doomed-1" });
            session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "doomed-2" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Kept" }))
        {
            session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "kept" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await store.Advanced.RemovePolecatManagedTenantsAsync(
            ["Doomed"], TenantDropBehavior.DeleteData, TestContext.Current.CancellationToken);

        // Doomed's rows are physically gone, Kept's remain; the registry row is dropped.
        var rows = await TestSchema.QueryAsync(
            $"SELECT tenant_id, COUNT(*) FROM [{Schema}].[pc_doc_partitionedtenantdoc] GROUP BY tenant_id");
        rows.Count.ShouldBe(1);
        ((string)rows[0][0]).ShouldBe("Kept");

        var registry = await TestSchema.QueryAsync(
            $"SELECT tenant_id FROM [{Schema}].[pc_tenant_partitions]");
        registry.Count.ShouldBe(1);
        ((string)registry[0][0]).ShouldBe("Kept");

        // A removed tenant can be re-onboarded (fresh ordinal) and written again — the
        // in-process caches were evicted.
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Doomed" }))
        {
            session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "reborn" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using var query = store.QuerySession(new SessionOptions { TenantId = "Doomed" });
        var reborn = await query.Query<PartitionedTenantDoc>().ToListAsync(TestContext.Current.CancellationToken);
        reborn.Count.ShouldBe(1);
        reborn[0].Name.ShouldBe("reborn");
    }

    [Fact]
    public async Task remove_managed_tenants_with_retain_data_keeps_the_rows()
    {
        using var store = CreateStore();

        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Merged" }))
        {
            session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "merged" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await store.Advanced.RemovePolecatManagedTenantsAsync(["Merged"], TestContext.Current.CancellationToken);

        // Historical merge-only semantics: the boundary is gone but the rows survive.
        var rows = await TestSchema.QueryAsync(
            $"SELECT COUNT(*) FROM [{Schema}].[pc_doc_partitionedtenantdoc] WHERE tenant_id = 'Merged'");
        ((int)rows[0][0]).ShouldBe(1);

        var registry = await TestSchema.QueryAsync(
            $"SELECT COUNT(*) FROM [{Schema}].[pc_tenant_partitions] WHERE tenant_id = 'Merged'");
        ((int)registry[0][0]).ShouldBe(0);
    }

    [Fact]
    public async Task events_streams_and_documents_share_one_registry_and_ordinal()
    {
        using var store = CreateStore(opts =>
        {
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.EventGraph.UseTenantPartitionedEvents = true;
        });

        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Shared" }))
        {
            session.Events.StartStream(Guid.NewGuid(), new QuestStarted("Shared Quest"));
            session.Store(new PartitionedTenantDoc { Id = Guid.NewGuid(), Name = "shared" });
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        // One registry row; pc_events, pc_streams, and the document table all stamp the SAME ordinal.
        var rows = await TestSchema.QueryAsync($"""
            SELECT tp.ordinal,
                   (SELECT DISTINCT tenant_ordinal FROM [{Schema}].[pc_events] WHERE tenant_id = 'Shared'),
                   (SELECT DISTINCT tenant_ordinal FROM [{Schema}].[pc_streams] WHERE tenant_id = 'Shared'),
                   (SELECT DISTINCT tenant_ordinal FROM [{Schema}].[pc_doc_partitionedtenantdoc] WHERE tenant_id = 'Shared')
            FROM [{Schema}].[pc_tenant_partitions] tp WHERE tp.tenant_id = 'Shared'
            """);

        rows.Count.ShouldBe(1);
        var ordinal = (int)rows[0][0];
        ((int)rows[0][1]).ShouldBe(ordinal);
        ((int)rows[0][2]).ShouldBe(ordinal);
        ((int)rows[0][3]).ShouldBe(ordinal);
    }

    /// <summary>
    ///     #864: an inline projection queues its document inside the save's transaction, after the tenant
    ///     pass, so a save holding nothing but events used to skip that pass and the write found no
    ///     registry row. The events here are not partitioned, so nothing else provisions the tenant.
    /// </summary>
    [Fact]
    public async Task an_inline_projected_document_provisions_an_unseen_tenant()
    {
        using var store = CreateStore(opts => opts.Projections.Snapshot<QuestParty>(SnapshotLifecycle.Inline));

        var streamId = Guid.NewGuid();
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Newcomer" }))
        {
            session.Events.StartStream(streamId, new QuestStarted("Quest"));
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using var query = store.QuerySession(new SessionOptions { TenantId = "Newcomer" });
        (await query.LoadAsync<QuestParty>(streamId, TestContext.Current.CancellationToken)).ShouldNotBeNull();
    }

    [Fact]
    public async Task an_inline_projected_document_provisions_an_unseen_tenant_through_a_tenant_view()
    {
        using var store = CreateStore(opts => opts.Projections.Snapshot<QuestParty>(SnapshotLifecycle.Inline));

        var streamId = Guid.NewGuid();
        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Incumbent" }))
        {
            session.ForTenant("Newcomer").Events.StartStream(streamId, new QuestStarted("Quest"));
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using var query = store.QuerySession(new SessionOptions { TenantId = "Newcomer" });
        (await query.LoadAsync<QuestParty>(streamId, TestContext.Current.CancellationToken)).ShouldNotBeNull();
    }
    /// <summary>
    ///     #1089: the document table of a projection above version 1 is <c>pc_doc_{type}_{version}</c>, and it is
    ///     partitioned and keyed exactly as the unversioned table would be.
    /// </summary>
    [Fact]
    public async Task a_versioned_projection_table_is_partitioned_and_keyed_by_tenant_ordinal()
    {
        const string table = "pc_doc_partitionedversionedtally_2";

        using var store = CreateStore(opts => opts.Projections.Add(
            new PartitionedVersionedTallyProjection { Version = 2 }, ProjectionLifecycle.Inline));

        store.Options.Providers.GetProvider(typeof(PartitionedVersionedTally)).Mapping.TableName.ShouldBe(table);

        var redId = Guid.NewGuid();
        var blueId = Guid.NewGuid();

        await using (var red = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            red.Events.StartStream(redId, new PartitionedTallyIncrement(), new PartitionedTallyIncrement());
            await red.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        await using (var blue = store.LightweightSession(new SessionOptions { TenantId = "Blue" }))
        {
            blue.Events.StartStream(blueId, new PartitionedTallyIncrement());
            await blue.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        (await TestSchema.ColumnExistsAsync(Schema, table, "tenant_ordinal")).ShouldBeTrue();

        // The partition function is named from the versioned table, and every row sits in its tenant's partition.
        var rows = await TestSchema.QueryAsync($"""
            SELECT d.tenant_id, d.tenant_ordinal, tp.ordinal,
                   $PARTITION.pf_{Schema}_{table}_tenant_ordinal(d.tenant_ordinal) AS p
            FROM [{Schema}].[{table}] d
            JOIN [{Schema}].[pc_tenant_partitions] tp ON tp.tenant_id = d.tenant_id
            ORDER BY d.tenant_id
            """);

        rows.Count.ShouldBe(2);
        rows.Select(r => r[3]).Distinct().Count().ShouldBe(2);
        foreach (var row in rows)
        {
            ((int)row[1]).ShouldBe((int)row[2]);
        }

        // The primary key carries the tenant ordinal, as it does on any partitioned document table.
        var keyColumns = await TestSchema.QueryAsync($"""
            SELECT c.name
            FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.is_primary_key = 1 AND i.object_id = OBJECT_ID('[{Schema}].[{table}]')
            ORDER BY ic.key_ordinal
            """);
        keyColumns.Select(r => (string)r[0]).ShouldBe(["tenant_id", "id", "tenant_ordinal"]);

        // Managed tenant onboarding splits the versioned table too.
        var statuses = await store.Advanced.AddPolecatManagedTenantsAsync(CancellationToken.None, "Green");
        statuses.ShouldContain(s =>
            s.Identifier.QualifiedName == $"{Schema}.{table}" && s.Status == PartitionMigrationStatus.Complete);

        await using var redQuery = store.QuerySession(new SessionOptions { TenantId = "Red" });
        (await redQuery.LoadAsync<PartitionedVersionedTally>(redId, TestContext.Current.CancellationToken))!
            .Count.ShouldBe(2);

        await using var blueQuery = store.QuerySession(new SessionOptions { TenantId = "Blue" });
        (await blueQuery.LoadAsync<PartitionedVersionedTally>(blueId, TestContext.Current.CancellationToken))!
            .Count.ShouldBe(1);
    }
}
