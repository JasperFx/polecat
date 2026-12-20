using System.Diagnostics.CodeAnalysis;
using JasperFx.Events;
using JasperFx.Events.Daemon;
using Microsoft.EntityFrameworkCore;
using Polecat.Internal;

namespace Polecat.EntityFrameworkCore;

/// <summary>
///     IProjectionStorage implementation backed by EF Core DbContext.
///     All mutations go through DbContext change tracking and are flushed
///     at commit time by the DbContextTransactionParticipant.
/// </summary>
/// <remarks>
///     The <c>TDoc</c> DAM constraint mirrors the requirements
///     <see cref="DbContext.Find{TEntity}(object[])"/> and
///     <see cref="DbContext.FindAsync{TEntity}(object[], System.Threading.CancellationToken)"/>
///     declare on their generic argument — Constructors / Fields / Properties /
///     Interfaces, both public and non-public — so the trimmer keeps the
///     entity members EF Core's change-tracker reaches. Callers that close
///     <c>TDoc</c> with a concrete entity type satisfy it implicitly.
/// </remarks>
internal class EfCoreProjectionStorage<
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors
        | DynamicallyAccessedMemberTypes.NonPublicConstructors
        | DynamicallyAccessedMemberTypes.PublicFields
        | DynamicallyAccessedMemberTypes.NonPublicFields
        | DynamicallyAccessedMemberTypes.PublicProperties
        | DynamicallyAccessedMemberTypes.NonPublicProperties
        | DynamicallyAccessedMemberTypes.Interfaces)]
    TDoc, TId, TDbContext> : IProjectionStorage<TDoc, TId>
    where TDoc : class
    where TId : notnull
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;
    private readonly DocumentSessionBase? _session;
    private readonly SemaphoreSlim _dbContextLock = new(1, 1);

    public EfCoreProjectionStorage(TDbContext dbContext, string tenantId, DocumentSessionBase? session = null)
    {
        _dbContext = dbContext;
        TenantId = tenantId;
        _session = session;
    }

    /// <summary>
    ///     #846: every read this storage makes belongs to the session's unit of work, on whichever
    ///     connection the context was given, so it gets what the session's own commands get.
    /// </summary>
    /// <remarks>
    ///     <see cref="IProjectionStorage{TDoc,TId}.Store(TDoc)" /> and <c>Delete</c> are synchronous
    ///     members of the JasperFx contract, so their reads have to be too. That is no longer a pool
    ///     question: inside a transaction they run on the connection the session already holds.
    /// </remarks>
    private TDoc? Find(object?[] key)
    {
        return _session == null
            ? _dbContext.Find<TDoc>(key)
            : _session.ExecuteInUnitOfWork(() => _dbContext.Find<TDoc>(key));
    }

    /// <inheritdoc cref="Find" />
    private ValueTask<TDoc?> FindAsync(object?[] key, CancellationToken token)
    {
        return _session == null
            ? _dbContext.FindAsync<TDoc>(key, token)
            : _session.ExecuteInUnitOfWorkAsync(t => _dbContext.FindAsync<TDoc>(key, t), token);
    }

    /// <summary>
    ///     Expose DbContext so projection classes can extract it from the storage.
    /// </summary>
    public TDbContext DbContext => _dbContext;

    public string TenantId { get; }

    /// <summary>
    ///     #489 / jasperfx#683: this storage cannot take concurrently applied slices, so the async
    ///     daemon must apply them one at a time.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     <see cref="AggregationRunner{TDoc,TId,TOperations,TQuerySession}" /> applies every slice in
    ///     a range through a fixed 10-wide block, and hands every slice in a tenant group this same
    ///     storage instance. This one wraps a single <see cref="DbContext" />, which is not
    ///     thread-safe, so a multi-stream projection with custom grouping — where one event fans out
    ///     into many slices — otherwise has up to ten threads calling <c>Entry()</c> / <c>Find</c>
    ///     against one change tracker. Reported against Marten's identically shaped storage as
    ///     marten#5266: an <see cref="InvalidOperationException" /> out of <c>Dictionary.TryInsert</c>
    ///     and a <see cref="NullReferenceException" /> out of <c>ChangeDetector.DetectChanges</c>.
    ///     </para>
    ///     <para>
    ///     ⚠️ <see cref="_dbContextLock" /> does not make this <see langword="true" />. It serializes
    ///     each individual member, but between calls the aggregation on one thread mutates entities
    ///     that another thread's <c>Entry()</c> is running change detection over — which is the
    ///     <c>ChangeDetector</c> failure above. The fan-out itself has to stop, and only the runner
    ///     can stop it. The lock stays as protection for any non-daemon caller.
    ///     </para>
    /// </remarks>
    public bool IsThreadSafe => false;

    public void SetIdentity(TDoc document, TId identity)
    {
        _dbContextLock.Wait();
        try
        {
            SetIdentityUnsafe(document, identity);
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    private void SetIdentityUnsafe(TDoc document, TId identity)
    {
        var entry = _dbContext.Entry(document);
        var pk = entry.Metadata.FindPrimaryKey();
        if (pk != null)
        {
            var prop = pk.Properties[0];
            entry.Property(prop.Name).CurrentValue = identity;
        }
    }

    public TId Identity(TDoc document)
    {
        _dbContextLock.Wait();
        try
        {
            return IdentityUnsafe(document);
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    private TId IdentityUnsafe(TDoc document)
    {
        var entry = _dbContext.Entry(document);
        var pk = entry.Metadata.FindPrimaryKey();
        if (pk != null)
        {
            var prop = pk.Properties[0];
            return (TId)entry.Property(prop.Name).CurrentValue!;
        }

        throw new InvalidOperationException($"Cannot determine primary key for {typeof(TDoc).Name}");
    }

    public void Store(TDoc snapshot)
    {
        _dbContextLock.Wait();
        try
        {
            AddOrUpdateUnsafe(snapshot);
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    public void Store(TDoc snapshot, TId id, string tenantId)
    {
        _dbContextLock.Wait();
        try
        {
            SetIdentityUnsafe(snapshot, id);
            AddOrUpdateUnsafe(snapshot);
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    public void Delete(TId identity)
    {
        _dbContextLock.Wait();
        try
        {
            var existing = Find([identity]);
            if (existing != null)
                _dbContext.Remove(existing);
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    public void Delete(TId identity, string tenantId)
    {
        Delete(identity);
    }

    public void HardDelete(TDoc snapshot)
    {
        _dbContextLock.Wait();
        try
        {
            _dbContext.Remove(snapshot);
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    public void HardDelete(TDoc snapshot, string tenantId)
    {
        HardDelete(snapshot);
    }

    public void UnDelete(TDoc snapshot)
    {
        // No soft-delete concept for EF Core projection storage
    }

    public void UnDelete(TDoc snapshot, string tenantId)
    {
        // No soft-delete concept for EF Core projection storage
    }

    public async Task<TDoc> LoadAsync(TId id, CancellationToken cancellation)
    {
        await _dbContextLock.WaitAsync(cancellation);
        try
        {
            return (await FindAsync([id], cancellation))!;
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    // Ids per LoadManyAsync query. Keeps the IN list well below SQL Server's 2,100 parameter limit however the
    // provider translates a parameterized collection, while still costing one round trip per thousand slices
    private const int LoadManyChunkSize = 1000;

    /// <summary>
    ///     marten#6345. Loads the aggregates of every slice in a page. Ids are queried in chunks instead of one
    ///     <c>FindAsync</c> round trip each, which made rebuilds of EF Core projections bound by database round
    ///     trips, especially for custom groupings that fan one event out into many slices.
    /// </summary>
    public async Task<IReadOnlyDictionary<TId, TDoc>> LoadManyAsync(TId[] identities,
        CancellationToken cancellationToken)
    {
        await _dbContextLock.WaitAsync(cancellationToken);
        try
        {
            var dict = new Dictionary<TId, TDoc>();
            if (identities.Length == 0)
            {
                return dict;
            }

            // Entities the DbContext already tracks are returned as they are, exactly as FindAsync resolves
            // them, including ones added earlier in the same batch that are not in the database yet
            var local = _dbContext.Set<TDoc>().Local;
            var untracked = new List<TId>();
            foreach (var id in identities)
            {
                var entry = local.FindEntry(id);
                if (entry != null)
                {
                    dict[id] = entry.Entity;
                }
                else
                {
                    untracked.Add(id);
                }
            }

            var keyName = primaryKeyName();
            foreach (var chunk in untracked.Chunk(LoadManyChunkSize))
            {
                // A list rather than the chunk array: with C# 14's first-class spans, array.Contains can bind to
                // MemoryExtensions.Contains, which not every supported EF Core version translates
                var ids = chunk.ToList();
                var query = _dbContext.Set<TDoc>()
                    .AsTracking()
                    .Where(x => ids.Contains(EF.Property<TId>(x, keyName)));

                // #846: the read belongs to the session's unit of work, like every other read this storage makes
                var entities = _session == null
                    ? await query.ToListAsync(cancellationToken)
                    : await _session.ExecuteInUnitOfWorkAsync(
                        async t => await query.ToListAsync(t), cancellationToken);

                foreach (var entity in entities)
                {
                    dict[IdentityUnsafe(entity)] = entity;
                }
            }

            return dict;
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    private string primaryKeyName()
    {
        var entityType = _dbContext.Model.FindEntityType(typeof(TDoc))
                         ?? throw new InvalidOperationException(
                             $"{typeof(TDoc).Name} is not mapped in {typeof(TDbContext).Name}");

        var pk = entityType.FindPrimaryKey()
                 ?? throw new InvalidOperationException(
                     $"{typeof(TDoc).Name} has no primary key configured in {typeof(TDbContext).Name}");

        return pk.Properties[0].Name;
    }

    public void StoreProjection(TDoc aggregate, IEvent? lastEvent, AggregationScope scope)
    {
        _dbContextLock.Wait();
        try
        {
            AddOrUpdateUnsafe(aggregate);
        }
        finally
        {
            _dbContextLock.Release();
        }
    }

    public void ArchiveStream(TId sliceId, string tenantId)
    {
        // Not applicable for EF Core projection storage
    }

    private void AddOrUpdateUnsafe(TDoc entity)
    {
        var entry = _dbContext.Entry(entity);
        switch (entry.State)
        {
            case EntityState.Detached:
                // Try to find existing
                var pk = entry.Metadata.FindPrimaryKey();
                if (pk != null)
                {
                    var keyValues = pk.Properties
                        .Select(p => entry.Property(p.Name).CurrentValue)
                        .ToArray();
                    var existing = Find(keyValues);
                    if (existing != null)
                    {
                        var existingEntry = _dbContext.Entry(existing);
                        existingEntry.CurrentValues.SetValues(entity);
                        existingEntry.State = EntityState.Modified;
                        return;
                    }
                }

                _dbContext.Add(entity);
                break;
            case EntityState.Unchanged:
                entry.State = EntityState.Modified;
                break;
                // Added, Modified — already tracked correctly
        }
    }
}
