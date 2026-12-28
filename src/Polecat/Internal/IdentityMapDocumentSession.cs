using JasperFx.Events.Projections;
using Polecat.Events;
using Polecat.Internal.Sessions;

namespace Polecat.Internal;

/// <summary>
///     Session with identity map. Loading the same document by id returns the same
///     object reference. Documents queued via Store/Insert/Update are also tracked.
/// </summary>
internal class IdentityMapDocumentSession : DocumentSessionBase
{
    private readonly Dictionary<Type, Dictionary<object, object>> _identityMap = new();

    public IdentityMapDocumentSession(
        StoreOptions options,
        IAlwaysConnectedLifetime lifetime,
        DocumentProviderRegistry providers,
        DocumentTableEnsurer tableEnsurer,
        EventGraph eventGraph,
        IInlineProjection<IDocumentSession>[] inlineProjections,
        string tenantId,
        IReadOnlyList<IDocumentSessionListener>? sessionListeners = null,
        IReadOnlyList<JasperFx.Events.Documents.IDocumentCommitListener>? sessionCommitListeners = null)
        : base(options, lifetime, providers, tableEnsurer, eventGraph, inlineProjections, tenantId, sessionListeners,
            sessionCommitListeners)
    {
    }

    protected override void OnDocumentStored(Type documentType, object id, object document)
    {
        var typeMap = GetOrCreateTypeMap(documentType);
        typeMap[id] = document;
    }

    protected override async Task<T?> LoadInternalAsync<T>(object id, CancellationToken token) where T : default
    {
        // #462: guard here too -- an identity-map hit short-circuits before the base class's guard.
        assertNotDisposed();

        // Check identity map first
        if (_identityMap.TryGetValue(typeof(T), out var typeMap) && typeMap.TryGetValue(id, out var cached))
        {
            return (T)cached;
        }

        // Load from database
        var result = await base.LoadInternalAsync<T>(id, token).ConfigureAwait(false);

        // Cache in identity map
        if (result != null)
        {
            var map = GetOrCreateTypeMap(typeof(T));
            map[id] = result;
        }

        return result;
    }

    protected override async Task<IReadOnlyList<T>> LoadManyInternalAsync<T>(
        List<object> ids, CancellationToken token)
    {
        // #462: guard here too -- a fully-satisfied identity-map read never reaches the base class.
        assertNotDisposed();

        var results = new List<T>();
        var missingIds = new List<object>();

        // Check identity map for each id
        _identityMap.TryGetValue(typeof(T), out var typeMap);

        foreach (var id in ids)
        {
            if (typeMap != null && typeMap.TryGetValue(id, out var cached))
            {
                results.Add((T)cached);
            }
            else
            {
                missingIds.Add(id);
            }
        }

        // Load missing from database
        if (missingIds.Count > 0)
        {
            var loaded = await base.LoadManyInternalAsync<T>(missingIds, token).ConfigureAwait(false);
            var map = GetOrCreateTypeMap(typeof(T));

            foreach (var doc in loaded)
            {
                var provider = _providers.GetProvider<T>();
                var id = provider.Mapping.GetId(doc);
                map[id] = doc;
                results.Add(doc);
            }
        }

        return results;
    }

    internal override bool TryGetTrackedDocument<T>(object id, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out T? document)
        where T : class
    {
        if (_identityMap.TryGetValue(typeof(T), out var typeMap) && typeMap.TryGetValue(id, out var tracked)
            && tracked is T typed)
        {
            document = typed;
            return true;
        }

        document = null;
        return false;
    }

    protected override void OnDocumentEjected(Type documentType, object id)
    {
        if (_identityMap.TryGetValue(documentType, out var typeMap))
        {
            typeMap.Remove(id);
        }
    }

    protected override void OnHierarchyDocumentEjected(Type rootType, object id)
    {
        foreach (var (type, typeMap) in _identityMap)
        {
            if (rootType.IsAssignableFrom(type)) typeMap.Remove(id);
        }
    }

    protected override void OnAllOfTypeEjected(Type documentType)
    {
        _identityMap.Remove(documentType);
    }

    private Dictionary<object, object> GetOrCreateTypeMap(Type type)
    {
        if (!_identityMap.TryGetValue(type, out var map))
        {
            map = new Dictionary<object, object>();
            _identityMap[type] = map;
        }

        return map;
    }

    // #273: shared-runtime identity-map hooks (Weasel.Storage.IStorageSession). The closed-shape
    // selectors call these when materializing/queueing documents; route them into the bespoke
    // identity map so both paths agree until phase E makes the shared runtime authoritative.

    // #273 phase E1: identity-map sessions resolve the IdentityMap closed-shape flavor.
    internal override Weasel.Storage.IDocumentStorage<T> SelectClosedShapeStorage<T>(
        Weasel.Storage.DocumentProvider<T> provider)
        => provider.IdentityMap;

    public override void MarkAsAddedForStorage(object id, object document)
    {
        GetOrCreateTypeMap(document.GetType())[id] = document;
    }

    public override void MarkAsDocumentLoaded(object id, object document)
    {
        GetOrCreateTypeMap(document.GetType())[id] = document;
    }
}
