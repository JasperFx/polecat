using JasperFx;
using JasperFx.Events;
using Polecat.Tests.Harness;
using Polecat.TestUtils;
using Shouldly;

namespace Polecat.Tests.Events;

/// <summary>
///     #1232 (parity with marten#6325): Wolverine's store-agnostic <c>Storage.AppendEvents&lt;T&gt;(id, events)</c>
///     does a plain <c>Append</c>, sets <see cref="StreamAction.AggregateType" /> to <c>typeof(T)</c>, and promises
///     to start the stream when it does not exist yet. Polecat has no <c>UseMandatoryStreamTypeDeclaration</c>
///     guard, so a plain <c>Append</c> to a missing stream always starts it. These pin that it does, and that the
///     declared aggregate type lands on the new <c>pc_streams</c> row exactly as <c>StartStream&lt;T&gt;</c> would
///     write it, for every stream identity, tenancy style and archived-partitioning setting.
/// </summary>
[Collection("integration")]
public class append_with_declared_aggregate_type_tests
{
    public static TheoryData<StreamIdentity, TenancyStyle, bool> Settings()
    {
        var data = new TheoryData<StreamIdentity, TenancyStyle, bool>();
        foreach (var identity in new[] { StreamIdentity.AsGuid, StreamIdentity.AsString })
        foreach (var tenancy in new[] { TenancyStyle.Single, TenancyStyle.Conjoined })
        foreach (var archivedPartitioning in new[] { false, true })
        {
            data.Add(identity, tenancy, archivedPartitioning);
        }

        return data;
    }

    private static string SchemaFor(StreamIdentity identity, TenancyStyle tenancy, bool archivedPartitioning)
        => $"append_typed_{(identity == StreamIdentity.AsGuid ? "g" : "s")}_{(tenancy == TenancyStyle.Single ? "single" : "conj")}{(archivedPartitioning ? "_arch" : "")}";

    private static async Task<DocumentStore> CreateStoreAsync(StreamIdentity identity, TenancyStyle tenancy,
        bool archivedPartitioning)
    {
        var schema = SchemaFor(identity, tenancy, archivedPartitioning);

        // The archived partition scheme and function are database-global and shared with other schemas'
        // pc_events tables (#1041), so only this schema's own tables and sequences are dropped.
        await TestSchema.DropSchemaTablesAsync(schema);
        await TestSchema.DropSequencesAsync(schema);

        var store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.Events.StreamIdentity = identity;
            opts.Events.TenancyStyle = tenancy;
            opts.EventGraph.UseArchivedStreamPartitioning = archivedPartitioning;
        });

        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);
        return store;
    }

    private static IDocumentSession OpenSession(DocumentStore store, TenancyStyle tenancy)
        => tenancy == TenancyStyle.Conjoined
            ? store.LightweightSession(new SessionOptions { TenantId = "tenant_a" })
            : store.LightweightSession();

    private static IQuerySession OpenQuery(DocumentStore store, TenancyStyle tenancy)
        => tenancy == TenancyStyle.Conjoined
            ? store.QuerySession(new SessionOptions { TenantId = "tenant_a" })
            : store.QuerySession();

    /// <summary>The exact shape Wolverine's <c>Storage.AppendEvents&lt;T&gt;</c> applies to the session.</summary>
    private static StreamAction AppendTyped<T>(IDocumentSession session, object id, params object[] events)
    {
        var action = id is Guid guid
            ? session.Events.Append(guid, events)
            : session.Events.Append((string)id, events);

        action.AggregateType = typeof(T);
        return action;
    }

    private static object NewId(StreamIdentity identity)
        => identity == StreamIdentity.AsGuid ? Guid.NewGuid() : "cart-" + Guid.NewGuid().ToString("N");

    private static async Task<StreamState?> FetchStateAsync(IQuerySession query, object id)
        => id is Guid guid
            ? await query.Events.FetchStreamStateAsync(guid, TestContext.Current.CancellationToken)
            : await query.Events.FetchStreamStateAsync((string)id, TestContext.Current.CancellationToken);

    private static async Task<string?> PersistedTypeAsync(string schema, object id)
    {
        var literal = id is Guid guid ? $"'{guid}'" : $"N'{id}'";
        var rows = await TestSchema.QueryAsync($"SELECT type FROM [{schema}].[pc_streams] WHERE id = {literal}");
        rows.Count.ShouldBe(1);
        return rows[0][0] as string;
    }

    [Theory]
    [MemberData(nameof(Settings))]
    public async Task append_with_an_aggregate_type_starts_a_missing_stream_and_records_the_type(
        StreamIdentity identity, TenancyStyle tenancy, bool archivedPartitioning)
    {
        using var store = await CreateStoreAsync(identity, tenancy, archivedPartitioning);
        var schema = SchemaFor(identity, tenancy, archivedPartitioning);
        var id = NewId(identity);

        await using (var session = OpenSession(store, tenancy))
        {
            if (identity == StreamIdentity.AsGuid)
                AppendTyped<AppendTypedCart>(session, id, new AppendTypedItemAdded("apple"),
                    new AppendTypedItemAdded("pear"));
            else
                AppendTyped<AppendTypedKeyedCart>(session, id, new AppendTypedItemAdded("apple"),
                    new AppendTypedItemAdded("pear"));

            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        var expectedType = identity == StreamIdentity.AsGuid ? typeof(AppendTypedCart) : typeof(AppendTypedKeyedCart);

        // The same type column StartStream<T> writes.
        (await PersistedTypeAsync(schema, id)).ShouldBe(store.Options.EventGraph.AggregateAliasFor(expectedType));

        await using var query = OpenQuery(store, tenancy);
        var state = await FetchStateAsync(query, id);
        state.ShouldNotBeNull();
        state.Version.ShouldBe(2);
        state.AggregateType.ShouldBe(expectedType);

        if (identity == StreamIdentity.AsGuid)
        {
            var cart = await query.Events.AggregateStreamAsync<AppendTypedCart>((Guid)id,
                token: TestContext.Current.CancellationToken);
            cart.ShouldNotBeNull();
            cart.Items.ShouldBe(["apple", "pear"]);
        }
        else
        {
            var cart = await query.Events.AggregateStreamAsync<AppendTypedKeyedCart>((string)id,
                token: TestContext.Current.CancellationToken);
            cart.ShouldNotBeNull();
            cart.Items.ShouldBe(["apple", "pear"]);
        }
    }

    /// <summary>
    ///     The second half of the <c>AppendEvents&lt;T&gt;</c> contract: once the stream exists, the same shape is an
    ///     ordinary append that moves the version on and leaves the recorded type alone.
    /// </summary>
    [Theory]
    [MemberData(nameof(Settings))]
    public async Task append_with_an_aggregate_type_onto_an_existing_stream_keeps_appending(
        StreamIdentity identity, TenancyStyle tenancy, bool archivedPartitioning)
    {
        using var store = await CreateStoreAsync(identity, tenancy, archivedPartitioning);
        var schema = SchemaFor(identity, tenancy, archivedPartitioning);
        var id = NewId(identity);
        var expectedType = identity == StreamIdentity.AsGuid ? typeof(AppendTypedCart) : typeof(AppendTypedKeyedCart);

        for (var i = 0; i < 2; i++)
        {
            await using var session = OpenSession(store, tenancy);
            if (identity == StreamIdentity.AsGuid)
                AppendTyped<AppendTypedCart>(session, id, new AppendTypedItemAdded("item" + i));
            else
                AppendTyped<AppendTypedKeyedCart>(session, id, new AppendTypedItemAdded("item" + i));

            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        (await PersistedTypeAsync(schema, id)).ShouldBe(store.Options.EventGraph.AggregateAliasFor(expectedType));

        await using var query = OpenQuery(store, tenancy);
        var state = await FetchStateAsync(query, id);
        state.ShouldNotBeNull();
        state.Version.ShouldBe(2);
        state.AggregateType.ShouldBe(expectedType);
    }

    /// <summary>
    ///     Polecat has no mandatory stream type declaration, so an append with NO aggregate type still starts a
    ///     missing stream; the stream row simply carries no type. Pinned so a guard added later is a deliberate
    ///     change rather than an accident.
    /// </summary>
    [Theory]
    [MemberData(nameof(Settings))]
    public async Task append_without_an_aggregate_type_starts_a_missing_stream_with_no_type(
        StreamIdentity identity, TenancyStyle tenancy, bool archivedPartitioning)
    {
        using var store = await CreateStoreAsync(identity, tenancy, archivedPartitioning);
        var schema = SchemaFor(identity, tenancy, archivedPartitioning);
        var id = NewId(identity);

        await using (var session = OpenSession(store, tenancy))
        {
            if (id is Guid guid)
                session.Events.Append(guid, new AppendTypedItemAdded("apple"));
            else
                session.Events.Append((string)id, new AppendTypedItemAdded("apple"));

            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        (await PersistedTypeAsync(schema, id)).ShouldBeNull();

        await using var query = OpenQuery(store, tenancy);
        var state = await FetchStateAsync(query, id);
        state.ShouldNotBeNull();
        state.Version.ShouldBe(1);
        state.AggregateType.ShouldBeNull();
    }
}

/// <summary>
///     #1232 under per-tenant event partitioning, which needs conjoined tenancy and owns database-global
///     partition objects, so it runs in the tenant-partitioning collection with its cleanup.
/// </summary>
[Collection("tenant-partitioning")]
public class append_with_declared_aggregate_type_partitioned_tests : IAsyncLifetime
{
    private const string Schema = "append_typed_pt";

    public async ValueTask InitializeAsync()
    {
        await TestSchema.DropSchemaTablesAsync(Schema);
        await PartitionTestCleanup.DropEventsPartitionObjectsAsync();
        await TestSchema.DropSequencesAsync(Schema);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Theory]
    [InlineData(StreamIdentity.AsGuid)]
    [InlineData(StreamIdentity.AsString)]
    public async Task append_with_an_aggregate_type_starts_a_missing_stream_and_records_the_type(StreamIdentity identity)
    {
        using var store = DocumentStore.For(opts =>
        {
            opts.ConnectionString = ConnectionSource.ConnectionString;
            opts.DatabaseSchemaName = Schema;
            opts.AutoCreateSchemaObjects = AutoCreate.All;
            opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
            opts.Events.StreamIdentity = identity;
            opts.Events.TenancyStyle = TenancyStyle.Conjoined;
            opts.EventGraph.UseTenantPartitionedEvents = true;
        });
        await store.Database.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);

        object id = identity == StreamIdentity.AsGuid ? Guid.NewGuid() : "cart-" + Guid.NewGuid().ToString("N");
        var expectedType = identity == StreamIdentity.AsGuid ? typeof(AppendTypedCart) : typeof(AppendTypedKeyedCart);

        await using (var session = store.LightweightSession(new SessionOptions { TenantId = "Red" }))
        {
            var action = id is Guid guid
                ? session.Events.Append(guid, new AppendTypedItemAdded("apple"))
                : session.Events.Append((string)id, new AppendTypedItemAdded("apple"));
            action.AggregateType = expectedType;

            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        var literal = id is Guid g ? $"'{g}'" : $"N'{id}'";
        var rows = await TestSchema.QueryAsync($"SELECT type FROM [{Schema}].[pc_streams] WHERE id = {literal}");
        rows.Count.ShouldBe(1);
        (rows[0][0] as string).ShouldBe(store.Options.EventGraph.AggregateAliasFor(expectedType));

        await using var query = store.QuerySession(new SessionOptions { TenantId = "Red" });
        var state = id is Guid streamId
            ? await query.Events.FetchStreamStateAsync(streamId, TestContext.Current.CancellationToken)
            : await query.Events.FetchStreamStateAsync((string)id, TestContext.Current.CancellationToken);

        state.ShouldNotBeNull();
        state.Version.ShouldBe(1);
        state.AggregateType.ShouldBe(expectedType);
    }
}

public record AppendTypedItemAdded(string Name);

public class AppendTypedCart
{
    public Guid Id { get; set; }
    public List<string> Items { get; set; } = [];

    public void Apply(AppendTypedItemAdded e) => Items.Add(e.Name);
}

public class AppendTypedKeyedCart
{
    public string Id { get; set; } = "";
    public List<string> Items { get; set; } = [];

    public void Apply(AppendTypedItemAdded e) => Items.Add(e.Name);
}
