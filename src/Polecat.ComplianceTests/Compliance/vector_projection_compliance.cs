using JasperFx.Events;
using JasperFx.Events.ComplianceTests.DotNet;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using JasperFx.Events.Vectors;
using Polecat.Projections.Vectors;

namespace JasperFx.Events.ComplianceTests.DotNet
{
    // #1250: the suite's embedding documents are partial so a store can give them its own document contract. Polecat's
    // vector projection writes an IVectorized<TId> document.
    public partial class ComplianceArticleEmbedding : IVectorized<string>;

    public partial class ComplianceMemoEmbedding : IVectorized<string>;
}

namespace Polecat.Tests.Compliance
{
    /// <summary>A Polecat vector projection whose map is declared by a delegate, for the shared suite's projections.</summary>
    public class ComplianceVectorProjection<TDoc>(IEmbeddingProvider provider, Action<VectorProjectionMap<string>> configure)
        : VectorProjection<TDoc, string>(provider)
        where TDoc : class, IVectorized<string>, new()
    {
        protected override void Configure(VectorProjectionMap<string> map) => configure(map);
    }

    // One type per registered projection, so each has a name of its own
    public class ComplianceArticleVectorProjection(IEmbeddingProvider provider)
        : ComplianceVectorProjection<ComplianceArticleEmbedding>(provider, ComplianceVectorMaps.Articles);

    public class ComplianceMemoVectorProjection(IEmbeddingProvider provider)
        : ComplianceVectorProjection<ComplianceMemoEmbedding>(provider, ComplianceVectorMaps.Memos);

    /// <summary>
    ///     #1250: Polecat's side of the shared vector projection suite (jasperfx#1475). Its documents need SQL Server's
    ///     <c>VECTOR</c> type, so the suite skips on a server without it (the SQL Server 2022 edge leg).
    /// </summary>
    public class PolecatVectorProjectionFixture : VectorProjectionComplianceFixture
    {
        private static readonly SemaphoreSlim Lock = new(1, 1);
        private static readonly ComplianceEmbeddingProvider Provider = new();
        private static DocumentStore? _store;

        private IProjectionDaemon? _daemon;

        private static DocumentStore Store => _store ?? throw new InvalidOperationException("Not initialized");

        public override ComplianceEmbeddingProvider Embeddings => Provider;

        public override async ValueTask InitializeAsync()
        {
            if (_store != null || !ConnectionSource.SupportsVector) return;

            await Lock.WaitAsync(Cancellation);
            try
            {
                if (_store != null) return;

                var store = DocumentStore.For(opts =>
                {
                    opts.ConnectionString = ConnectionSource.ConnectionString;
                    opts.DatabaseSchemaName = "vector_projection_compliance";
                    opts.UseNativeJsonType = ConnectionSource.SupportsNativeJson;
                    opts.AutoCreateSchemaObjects = JasperFx.AutoCreate.All;
                    opts.Events.StreamIdentity = StreamIdentity.AsString;

                    opts.Schema.For<ComplianceArticleEmbedding>().VectorIndex(x => x.Embedding, 3);
                    opts.Schema.For<ComplianceMemoEmbedding>().VectorIndex(x => x.Embedding, 3);

                    // Both async: Polecat refuses an Inline vector projection, since embedding is a metered network
                    // call that Inline would put inside every SaveChangesAsync. Marten runs the event-mapped one inline.
                    opts.Projections.Add(new ComplianceArticleVectorProjection(Provider), ProjectionLifecycle.Async);
                    opts.Projections.Add(new ComplianceMemoVectorProjection(Provider), ProjectionLifecycle.Async);
                });

                await store.Advanced.Clean.CompletelyRemoveAllAsync(Cancellation);
                await store.Database.ApplyAllConfiguredChangesToDatabaseAsync();
                _store = store;
            }
            finally
            {
                Lock.Release();
            }
        }

        public override async ValueTask DisposeAsync()
        {
            if (_daemon != null)
            {
                await _daemon.StopAllAsync();
                _daemon.Dispose();
            }
        }

        public override async Task ProjectAsync(string streamKey, params object[] events)
        {
            await using (var session = Store.LightweightSession())
            {
                session.Events.Append(streamKey, events);
                await session.SaveChangesAsync(Cancellation);
            }

            if (_daemon == null)
            {
                _daemon = await Store.BuildProjectionDaemonAsync();
                await _daemon.StartAllAsync();
            }

            await _daemon.WaitForNonStaleData(TimeSpan.FromSeconds(30));
        }

        public override Task<ComplianceStoredEmbedding?> LoadArticleAsync(string id)
            => loadAsync<ComplianceArticleEmbedding>(id);

        public override Task<ComplianceStoredEmbedding?> LoadMemoAsync(string id)
            => loadAsync<ComplianceMemoEmbedding>(id);

        public override async Task SeedArticleAsync(string id, string content, string contentHash)
        {
            await using var session = Store.LightweightSession();
            session.Store(new ComplianceArticleEmbedding
            {
                Id = id, Content = content, ContentHash = contentHash, Embedding = [0f, 0f, 0f]
            });
            await session.SaveChangesAsync(Cancellation);
        }

        public override object BuildProjection(Action<VectorProjectionMap<string>> configure)
            => new ComplianceVectorProjection<ComplianceArticleEmbedding>(Provider, configure);

        public override async Task ApplyDirectlyAsync(Action<VectorProjectionMap<string>> configure,
            IReadOnlyList<IEvent> events)
        {
            var projection = new ComplianceVectorProjection<ComplianceArticleEmbedding>(Provider, configure);

            await using var session = Store.LightweightSession();
            await projection.ApplyAsync(session, events, Cancellation);
            await session.SaveChangesAsync(Cancellation);
        }

        private async Task<ComplianceStoredEmbedding?> loadAsync<TDoc>(string id) where TDoc : class, IVectorized<string>
        {
            await using var session = Store.QuerySession();
            var document = await session.LoadAsync<TDoc>(id, Cancellation);
            return document == null ? null : new ComplianceStoredEmbedding(id, document.Content, document.ContentHash);
        }
    }

    public class vector_projection_compliance : VectorProjectionCompliance<PolecatVectorProjectionFixture>
    {
        public override async ValueTask InitializeAsync()
        {
            Assert.SkipUnless(ConnectionSource.SupportsVector,
                "This SQL Server build has no VECTOR type (Azure SQL Edge, or pre-2025).");
            await base.InitializeAsync();
        }
    }
}
