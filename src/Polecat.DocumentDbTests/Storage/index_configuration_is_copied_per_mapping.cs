using JasperFx;
using Polecat.Storage;
using Weasel.Core;

namespace Polecat.Tests.Storage;

/// <summary>
///     #1219 item 1: a document's mapping is built inside a <c>ConcurrentDictionary.GetOrAdd</c> factory, which runs
///     twice when two threads use the type for the first time at once. Each run re-rendered the configured
///     <see cref="DocumentIndex" /> under the store's naming policy in place, re-keying its <c>SqlTypeByPath</c>
///     dictionary from two threads while the mapping already handed out read it. Each mapping now re-renders a copy,
///     and the configured index is never written after configuration.
/// </summary>
/// <remarks>
///     In memory: building a document mapping touches no database.
/// </remarks>
public class index_configuration_is_copied_per_mapping
{
    private const int Trials = 200;
    private const int Threads = 8;

    public class SnakeBucket
    {
        public Guid Id { get; set; }
        public string ServiceName { get; set; } = string.Empty;
        public DateTimeOffset BucketEnd { get; set; }
    }

    private static DocumentStore buildStore()
    {
        var options = new StoreOptions
        {
            ConnectionString = ConnectionSource.ConnectionString,
            AutoCreateSchemaObjects = AutoCreate.None,
            DatabaseSchemaName = "index_copy"
        };

        options.ConfigureSerialization(casing: Casing.SnakeCase);
        options.Schema.For<SnakeBucket>().Index(x => new { x.ServiceName, x.BucketEnd },
            index => index.SqlTypeByPath["$.bucketEnd"] = "datetime2");

        return new DocumentStore(options);
    }

    private static DocumentIndex configuredIndex(DocumentStore store) =>
        store.Options.Schema.Expressions.OfType<DocumentMappingExpression<SnakeBucket>>().Single().Indexes.Single();

    private static void assertRendered(DocumentIndex index)
    {
        index.JsonPaths.ShouldBe(["$.service_name", "$.bucket_end"]);
        index.SqlTypeByPath.Count.ShouldBe(1);
        index.ResolveSqlType("$.bucket_end", typeof(DateTimeOffset)).ShouldBe("datetime2");
    }

    [Fact]
    public async Task the_mapping_renders_a_copy_and_leaves_the_configured_index_alone()
    {
        await using var store = buildStore();

        var mapped = store.Options.Providers.GetProvider<SnakeBucket>().Mapping.Indexes.Single();
        assertRendered(mapped);

        var configured = configuredIndex(store);
        configured.ShouldNotBeSameAs(mapped);
        configured.JsonPaths.ShouldBe(["$.serviceName", "$.bucketEnd"]);
        configured.SqlTypeByPath.Keys.ToArray().ShouldBe(["$.bucketEnd"]);
    }

    [Fact]
    public async Task concurrent_first_uses_of_a_type_each_see_a_fully_rendered_index()
    {
        for (var trial = 0; trial < Trials; trial++)
        {
            await using var store = buildStore();
            using var barrier = new Barrier(Threads);

            var mapped = await Task.WhenAll(Enumerable.Range(0, Threads).Select(_ => Task.Run(() =>
            {
                barrier.SignalAndWait(TestContext.Current.CancellationToken);

                var index = store.Options.Providers.GetProvider<SnakeBucket>().Mapping.Indexes.Single();
                for (var i = 0; i < 20; i++)
                {
                    index.ResolveSqlType("$.bucket_end", typeof(DateTimeOffset)).ShouldBe("datetime2");
                }

                return index;
            }, TestContext.Current.CancellationToken)));

            foreach (var index in mapped)
            {
                assertRendered(index);
            }

            configuredIndex(store).SqlTypeByPath.Keys.ToArray().ShouldBe(["$.bucketEnd"], $"trial {trial}");
        }
    }
}
