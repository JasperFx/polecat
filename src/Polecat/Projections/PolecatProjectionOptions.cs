using System.Diagnostics.CodeAnalysis;
using ImTools;
using JasperFx.Core.Reflection;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using JasperFx.Events.Projections.Composite;
using JasperFx.Events.Subscriptions;
using Polecat.Events;
using Polecat.Events.Projections;
using Polecat.Internal;
using Polecat.Projections.Flattened;
using Polecat.Storage;
using Polecat.Subscriptions;

namespace Polecat.Projections;

/// <summary>
///     Projection registration and configuration for Polecat.
///     Extends ProjectionGraph to integrate with the JasperFx async daemon framework.
/// </summary>
public class PolecatProjectionOptions
    : ProjectionGraph<IProjection, IDocumentSession, IQuerySession>
{
    private readonly EventGraph _events;
    private StoreOptions? _storeOptions;

    // #1217: the only writes to projection registration after the store is built are the #1131 auto-registrations,
    // and they all happen under this lock, as does every build of the inline projection set.
    private readonly object _registrationLock = new();

    // #1217: projections registered after the store was built, by aggregate type. Never added to
    // ProjectionGraph.All, which is a plain List that JasperFx and Polecat read without a lock, so All is not written
    // after bootstrap. Copy-on-write: replaced under _registrationLock, read lock-free.
    private ImHashMap<Type, IProjectionSource<IDocumentSession, IQuerySession>> _registeredAfterBuild =
        ImHashMap<Type, IProjectionSource<IDocumentSession, IQuerySession>>.Empty;

    // #1217: bumped under _registrationLock by every registration after the store was built. A cached inline set or
    // provider list from an earlier generation is stale.
    private int _registrationGeneration;
    private InlineProjectionSet? _inlineProjections;
    private Lazy<DocumentProvider[]> _inlineProjectedProviders;

    internal PolecatProjectionOptions(EventGraph events) : base(events, "polecat")
    {
        _events = events;

        // #548: see InlineProjectedProviders. Lazy, not eager, because registration is still open when
        // this runs — StoreOptions constructs the graph before any Projections.Add call, and wires
        // StoreOptions.Providers later still, when the DocumentStore is built.
        _inlineProjectedProviders = inlineProjectedProviders(_registeredAfterBuild);
    }

    private sealed record InlineProjectionSet(int Generation, IInlineProjection<IDocumentSession>[] Projections);

    // Built over one snapshot of the late registrations, so a list computed while a registration is published cannot
    // be cached without it
    private Lazy<DocumentProvider[]> inlineProjectedProviders(
        ImHashMap<Type, IProjectionSource<IDocumentSession, IQuerySession>> registeredAfterBuild) =>
        new(() => sourcesIncluding(registeredAfterBuild)
            .Where(x => x.Lifecycle == ProjectionLifecycle.Inline)
            .SelectMany(x => x.PublishedTypes())
            .Distinct()
            .Where(t => !_storeOptions!.CustomProjectionStorageProviders.ContainsKey(t))
            .Select(t => _storeOptions!.Providers.GetProvider(t))
            .ToArray());

    private IEnumerable<IProjectionSource<IDocumentSession, IQuerySession>> sourcesIncluding(
        ImHashMap<Type, IProjectionSource<IDocumentSession, IQuerySession>> registeredAfterBuild) =>
        registeredAfterBuild.IsEmpty ? All : All.Concat(registeredAfterBuild.Enumerate().Select(x => x.Value));

    /// <summary>
    ///     #1217: every registered projection source: <see cref="ProjectionGraph{TProjection,TOperations,TQuerySession}.All" />
    ///     and the Inline projections a first fetch by natural key registered after the store was built (#1131).
    /// </summary>
    /// <remarks>
    ///     <c>All</c> is a plain <c>List</c> in JasperFx 3.23 and is read without a lock, by JasperFx as well as by
    ///     Polecat, so Polecat no longer appends to it once the store is built. The late registrations live in a
    ///     copy-on-write map instead, and the Polecat paths that have to see them read through here or through
    ///     <see cref="TryFindAggregate" />. Once JasperFx makes <c>All</c> copy-on-write (jasperfx#1413), the late
    ///     registration can go back into <c>All</c> and this can go.
    /// </remarks>
    internal IEnumerable<IProjectionSource<IDocumentSession, IQuerySession>> AllIncludingRegisteredAfterBuild() =>
        sourcesIncluding(Volatile.Read(ref _registeredAfterBuild));

    /// <summary>
    ///     #1217: the aggregate types of the projections registered after the store was built.
    /// </summary>
    internal IEnumerable<Type> AggregateTypesRegisteredAfterBuild() =>
        Volatile.Read(ref _registeredAfterBuild).Enumerate().Select(x => x.Key);

    /// <summary>
    ///     Find the aggregate projection for <paramref name="documentType" />, including one registered by a first
    ///     fetch by natural key after the store was built (#1131, #1217).
    /// </summary>
    public new bool TryFindAggregate(Type documentType, [NotNullWhen(true)] out IAggregateProjection? projection)
    {
        if (base.TryFindAggregate(documentType, out projection)) return true;

        if (Volatile.Read(ref _registeredAfterBuild).TryFind(documentType, out var late)
            && late is IAggregateProjection aggregate)
        {
            projection = aggregate;
            return true;
        }

        projection = null;
        return false;
    }

    /// <summary>
    ///     #1131: an Inline projection registered after the store was built, which is what a first fetch by an
    ///     owned natural key does for an aggregate with no projection. The inline projections and their published
    ///     types are worked out again on next use, so the next save runs it and keeps its lookup.
    /// </summary>
    /// <remarks>
    ///     #1217: the check and the add are one step under the registration lock, so two first fetches register one
    ///     projection between them. <paramref name="build" /> runs under the lock, only when nothing is registered
    ///     for <paramref name="aggregateType" /> yet. The projection is published to a copy-on-write map rather than
    ///     appended to <c>All</c> (see <see cref="AllIncludingRegisteredAfterBuild" />), and the generation bump makes
    ///     every cached inline set stale, so a rebuild that started before this cannot be kept over it.
    /// </remarks>
    /// <param name="afterPublishing">
    ///     #1254: what has to happen before another fetch may use the published projection, run under the same lock
    ///     (the natural key lookup table's schema check being forgotten). A fetch that finds a projection registered
    ///     this way waits for it through <see cref="WaitForAnyRegistrationInFlight" />.
    /// </param>
    internal IAggregateProjection RegisterInlineAggregateAfterTheStoreWasBuilt(Type aggregateType,
        Func<IProjectionSource<IDocumentSession, IQuerySession>> build, Action? afterPublishing = null)
    {
        lock (_registrationLock)
        {
            if (TryFindAggregate(aggregateType, out var existing)) return existing;

            var projection = build();
            var registered = _registeredAfterBuild.AddOrUpdate(aggregateType, projection);
            var generation = _registrationGeneration + 1;

            Volatile.Write(ref _registeredAfterBuild, registered);
            Volatile.Write(ref _inlineProjectedProviders, inlineProjectedProviders(registered));
            Volatile.Write(ref _registrationGeneration, generation);

            AfterRuntimeRegistrationForTesting?.Invoke(aggregateType);
            afterPublishing?.Invoke();

            return (IAggregateProjection)projection;
        }
    }

    /// <summary>
    ///     #1254 (port of marten#6404): whether <paramref name="aggregateType" />'s projection was registered after the
    ///     store was built. Such a registration publishes the projection before it has finished, inside the
    ///     registration lock.
    /// </summary>
    internal bool WasRegisteredAfterBuild(Type aggregateType)
        => Volatile.Read(ref _registeredAfterBuild).TryFind(aggregateType, out _);

    /// <summary>
    ///     #1254: wait for a registration that may still be between publishing its projection and finishing, by taking
    ///     the registration lock once.
    /// </summary>
    internal void WaitForAnyRegistrationInFlight()
    {
        lock (_registrationLock)
        {
        }
    }

    /// <summary>
    ///     #1254: called inside the registration lock after a runtime registration publishes its projection and before
    ///     it finishes. Lets a test hold a registration at the one point where another fetch can already see the
    ///     projection but its lookup table may not exist yet.
    /// </summary>
    internal Action<Type>? AfterRuntimeRegistrationForTesting { get; set; }

    internal void SetStoreOptions(StoreOptions options) => _storeOptions = options;

    /// <summary>
    ///     #852: when set, the async daemon's high water mark moves past an append that is still in flight
    ///     once it has been held behind that append for this long, so that a transaction left open cannot
    ///     stall every projection and subscription for good. Null, the default, never knowingly steps over
    ///     an append in flight. Mirrors Marten's option of the same name.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>The trade is a stall for a lost event, and only the stall is recoverable.</b> If the
    ///         skipped append goes on to commit, its events are behind the mark and no async projection or
    ///         subscription will read them short of a rebuild. Nothing reports that afterwards. The skip
    ///         itself logs a warning naming the range, and that is all the evidence there is, which is why
    ///         this is off unless you turn it on.
    ///     </para>
    ///     <para>
    ///         Without it the daemon holds and tells you: <c>DaemonSettings.HighWaterProgressStallThreshold</c>
    ///         warns, and <c>Advanced.AdvanceHighWaterMarkToLatestAsync()</c> moves the mark by hand. Set this
    ///         if an unattended stall is worse for you than the risk above, well above the longest
    ///         transaction you expect to run. Stale gaps that are not held by an append are skipped after
    ///         <c>DaemonSettings.StaleSequenceThreshold</c> regardless.
    ///     </para>
    ///     <para>
    ///         The clock is the detector's, in memory, and starts when it first sees the mark held. A daemon
    ///         restart starts it again, which errs towards holding. A value below
    ///         <c>StaleSequenceThreshold</c> has no effect below that threshold, because this is only
    ///         considered once the mark has been held for that long.
    ///     </para>
    /// </remarks>
    public TimeSpan? SkipStaleGapsDespiteLiveTransactionsAfter { get; set; }

    /// <summary>
    ///     #1054 (marten#6007): how long the async daemon keeps checking a sequence range the high water mark
    ///     skipped for events that commit late. Such an event is recorded in <c>pc_high_water_late_events</c>,
    ///     logged as a warning and counted in the <c>polecat.daemon.late_events</c> metric, and the async
    ///     single-stream projections that handle it rebuild its stream. A range that is still empty after this
    ///     long is not checked again. Requires <see cref="EnableLateEventDetection" /> and
    ///     <c>Events.EnableHighWaterSkipTracking</c>. Default is one hour.
    /// </summary>
    public TimeSpan LateEventDetectionWindow { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    ///     #1054: how often the async daemon checks the skipped ranges described in
    ///     <see cref="LateEventDetectionWindow" />, when <see cref="EnableLateEventDetection" /> is on. Default is
    ///     10 seconds.
    /// </summary>
    public TimeSpan LateEventProbeInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    ///     #1226 (marten#6309): check the sequence ranges the high water mark skipped for events that commit late,
    ///     as described in <see cref="LateEventDetectionWindow" />. <b>Off by default since Polecat 6.2.</b> Skips are
    ///     recorded in <c>pc_high_water_skips</c> either way (<c>Events.EnableHighWaterSkipTracking</c>, which this
    ///     also requires).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         An opt-in safety net. Turn it on when an async projection or subscription must not miss an event whose
    ///         append committed after the high water mark gave up waiting for it, typically a long transaction that
    ///         outlived <c>SkipStaleGapsDespiteLiveTransactionsAfter</c>.
    ///     </para>
    ///     <para>
    ///         When it is on, only the node whose daemon runs the database's lead shard (the first of the store's async
    ///         shards by identity) records late events and closes skips; the probe reads <c>pc_events</c> only while an
    ///         open skip still has gaps to check; and each database probes at its own place in
    ///         <see cref="LateEventProbeInterval" />. Stream compaction waits on open skips only while this is on,
    ///         because nothing closes a skip otherwise.
    ///     </para>
    /// </remarks>
    public bool EnableLateEventDetection { get; set; }

    private TimeSpan? _highWaterSkipRetention = TimeSpan.FromDays(7);

    /// <summary>
    ///     #1226 (marten#6312): how long the rows of <c>pc_high_water_skips</c> and <c>pc_high_water_late_events</c>
    ///     are kept. Default is 7 days. Set it to null to keep every row, as before Polecat 6.2.
    /// </summary>
    /// <remarks>
    ///     The node that runs the database's lead shard (the same node that owns late event detection) deletes, about
    ///     once an hour:
    ///     <list type="bullet">
    ///         <item>the skips closed longer ago than this. With <see cref="EnableLateEventDetection" /> off nothing
    ///         ever closes a skip or reads an open one, so skips recorded longer ago than this go too;</item>
    ///         <item>the late events detected longer ago than this, once every async single-stream projection of the
    ///         store has taken them in, and while no open skip still covers them.</item>
    ///     </list>
    ///     An open skip is never deleted while detection is on, so the compaction guard and the probe always see it.
    ///     A retention shorter than <see cref="LateEventDetectionWindow" /> is treated as the window. Requires
    ///     <c>Events.EnableHighWaterSkipTracking</c>, without which nothing is recorded.
    /// </remarks>
    public TimeSpan? HighWaterSkipRetention
    {
        get => _highWaterSkipRetention;
        set
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value,
                    "HighWaterSkipRetention must be positive, or null to keep every row.");
            }

            _highWaterSkipRetention = value;
        }
    }

    /// <summary>
    ///     Every flat table projection in the store, including the members of a composite, which
    ///     <see cref="ProjectionGraph{TProjection,TOperations,TQuerySession}.All" /> does not list.
    /// </summary>
    internal IEnumerable<FlatTableProjection> AllFlatTableProjections() => All
        .SelectMany(x => x is CompositeProjection<IDocumentSession, IQuerySession> composite
            ? composite.AllProjections()
            : [x])
        .OfType<FlatTableProjection>();

    /// <summary>
    ///     Register <see cref="IChangeListener" />s that fire ONLY within the async daemon, at the commit
    ///     boundary of each projection batch. Use these for post-commit side effects — such as flushing a
    ///     cache after an aggregate snapshot has been durably updated — that must not run before the
    ///     database commit. Mirrors Marten's <c>Projections.AsyncListeners</c>. Listeners are suppressed
    ///     during projection rebuilds.
    /// </summary>
    public List<IChangeListener> AsyncListeners { get; } = new();

    /// <summary>
    ///     Opt into a performance optimization that directs Polecat to use a session-level
    ///     identity map for aggregates fetched via FetchForWriting() or FetchLatest().
    ///     See <see cref="EventGraph.UseIdentityMapForAggregates"/> for details.
    /// </summary>
    public bool UseIdentityMapForAggregates
    {
        get => _events.UseIdentityMapForAggregates;
        set => _events.UseIdentityMapForAggregates = value;
    }

    protected override void onAddProjection(object projection)
    {
        if (projection is ProjectionBase pb)
        {
            foreach (var eventType in pb.IncludedEventTypes)
            {
                _events.AddEventType(eventType);
            }
        }

        if (projection is FlatTableProjection flatTable)
        {
            flatTable.Compile(_events);
        }
    }

    /// <summary>
    ///     Register a snapshot (self-aggregating) projection for the document type
    ///     <typeparamref name="T"/>. Behaves identically to Marten's
    ///     <c>Projections.Snapshot&lt;T&gt;()</c> — under the hood it builds and registers a
    ///     <see cref="SingleStreamProjection{TDoc, TId}"/> with the appropriate identity type
    ///     resolved from <typeparamref name="T"/>'s <c>Id</c> property.
    /// </summary>
    /// <typeparam name="T">
    ///     The aggregate document type. Must be self-aggregating — i.e. it has its own
    ///     <c>Apply</c>/<c>Create</c> methods. To register a custom <see cref="SingleStreamProjection{TDoc, TId}"/>
    ///     subclass, use <see cref="ProjectionGraph{TProjection,TOperations,TQuerySession}.Add{T}"/> instead.
    /// </typeparam>
    /// <param name="lifecycle">
    ///     The snapshot lifecycle: <see cref="SnapshotLifecycle.Inline"/> updates the snapshot in the
    ///     same transaction as the events; <see cref="SnapshotLifecycle.Async"/> updates via the async daemon.
    /// </param>
    [RequiresDynamicCode("Closes SingleStreamProjection<,> over (T, T.Id) via Type.MakeGenericType. AOT consumers should register a concrete SingleStreamProjection<TDoc, TId> subclass via Projections.Add() instead.")]
    [RequiresUnreferencedCode("Resolves T's Id property via DocumentMapping reflection. AOT consumers must preserve T's Id member through DynamicallyAccessedMembers or source generation.")]
    public void Snapshot<T>(SnapshotLifecycle lifecycle) where T : notnull
    {
        AddSnapshotProjection<T>(lifecycle.ToProjectionLifecycle());
    }

    [RequiresDynamicCode("Closes SingleStreamProjection<,> over (T, T.Id) via Type.MakeGenericType.")]
    [RequiresUnreferencedCode("Resolves T's Id property via DocumentMapping reflection.")]
    private void AddSnapshotProjection<T>(ProjectionLifecycle lifecycle) where T : notnull
    {
        if (typeof(T).CanBeCastTo<ProjectionBase>())
        {
            throw new InvalidOperationException(
                $"This registration mechanism can only be used for an aggregate type that is 'self-aggregating'. " +
                $"Please use the Projections.Add() API instead to register {typeof(T).FullNameInCode()}.");
        }

        // Resolve the Id type the same way DocumentMapping does
        var identityType = new DocumentMapping(typeof(T), _storeOptions!).AggregateIdType;

        // jasperfx#1420: an [AggregateByTag] document is a single-tag projection over its identity member, folding every
        // event carrying its tag rather than one stream's
        var source = AggregateByTagProjections.FindAttribute(typeof(T)) is { } byTag
            ? AggregateByTagProjections.Build(typeof(T), byTag.TagType, identityType)
            : typeof(SingleStreamProjection<,>).CloseAndBuildAs<ProjectionBase>(typeof(T), identityType);
        source.Lifecycle = lifecycle;
        source.AssembleAndAssertValidity();

        Add((IProjectionSource<IDocumentSession, IQuerySession>)source, lifecycle);
    }

    /// <summary>
    ///     Register a composite projection that orchestrates multiple projections
    ///     in ordered stages. Stages run sequentially; projections within a stage
    ///     run in parallel. Composite projections always run asynchronously.
    /// </summary>
    public void CompositeProjectionFor(string name, Action<PolecatCompositeProjection> configure)
    {
        var composite = new PolecatCompositeProjection(name, _storeOptions!);
        configure(composite);

        // #1089, as Marten: every member takes the composite's version, so bumping the composite gives each
        // member its own progression row and, above version 1, its own document table.
        //
        // #1147 (jasperfx#684): except with KeepUnchangedMembers on. Then each member runs under its own version, and
        // a member is kept across a bump of the composite by keeping its version, which it couldn't do if it took the
        // composite's. You bump the members you changed as well as the composite.
        if (!composite.MembersKeepTheirOwnVersions)
        {
            foreach (var member in composite.AllProjections())
            {
                member.OverwriteVersion(composite.Version);
            }
        }

        composite.AssembleAndAssertValidity();

        // Register event types from all child projections
        foreach (var child in composite.AllProjections())
        {
            if (child is ProjectionBase pb)
            {
                foreach (var eventType in pb.IncludedEventTypes)
                {
                    _events.AddEventType(eventType);
                }
            }
        }

        All.Add((IProjectionSource<IDocumentSession, IQuerySession>)composite);
    }

    /// <summary>
    ///     Register a subscription for push-based event processing.
    /// </summary>
    public void Subscribe(Subscriptions.ISubscription subscription, Action<ISubscriptionOptions>? configure = null)
    {
        var source = subscription as ISubscriptionSource<IDocumentSession, IQuerySession>
            ?? new SubscriptionWrapper(subscription);

        if (source is ISubscriptionOptions options)
            configure?.Invoke(options);

        registerSubscription(source);
    }

    /// <summary>
    ///     Register a subscription by type. The subscription must have a parameterless constructor.
    /// </summary>
    public void Subscribe<T>(Action<ISubscriptionOptions>? configure = null)
        where T : Subscriptions.ISubscription, new()
    {
        Subscribe(new T(), configure);
    }

    /// <summary>
    ///     #1131 (marten#6150): a natural key of the store's own stream identity type, a bare <c>string</c> on a
    ///     string-identity store or a <c>Guid</c> on a Guid one, can never be fetched by. <c>FetchForWriting&lt;T,
    ///     string&gt;</c> and the other fetches by <c>string</c> are fetches by stream key there, which would
    ///     silently find nothing, or start a new stream named after the key. A bare <c>string</c> key on a
    ///     Guid-identity store is a natural key, and is unaffected.
    /// </summary>
    internal void AssertNaturalKeysAreNotStreamIdentities()
    {
        var streamIdentityType = _events.StreamIdentity == StreamIdentity.AsGuid ? typeof(Guid) : typeof(string);

        var messages = AllAggregateProjections()
            .SelectMany(aggregate => new[] { aggregate.NaturalKeyDefinition }
                .Concat(aggregate.MappedNaturalKeyDefinitions)
                .OfType<NaturalKeyDefinition>()
                .Where(x => x.OuterType == streamIdentityType)
                .Select(x =>
                    $"Natural key {aggregate.AggregateType.FullNameInCode()}.{x.Member.Name} has type {streamIdentityType.FullNameInCode()}, the same type as this store's stream identity ({_events.StreamIdentity}), so fetching by it would fetch by stream identity instead. Wrap it in a strong-typed identifier, such as a record struct with a single Value property."))
            .ToArray();

        if (messages.Length > 0)
        {
            throw new InvalidProjectionException(messages);
        }
    }

    /// <summary>
    ///     #1153 (marten#6186): <c>SubscribeFromPriorVersionMark()</c> starts a new projection version where the prior
    ///     version left off, on the understanding that a backfill of the same name applies the events up to that mark.
    ///     Polecat runs no projection backfills (polecat#1055, <c>BackfillCompliance</c> is excused), and a new
    ///     <c>Version</c> of a single-stream or multi-stream projection writes to a new, empty table (#1089), so every
    ///     document it built would be missing its history. Refuse that at startup rather than build those documents
    ///     silently. Event projections, version 1 and inline projections are left alone.
    /// </summary>
    internal void AssertNoPriorVersionMarkOnVersionedAggregates()
    {
        var messages = new List<string>();

        foreach (var aggregate in All.OfType<IAggregateProjection>())
        {
            if (aggregate.Lifecycle != ProjectionLifecycle.Async || aggregate.Version <= 1) continue;
            if (!aggregate.Options.StartsFromPriorVersionMark) continue;

            messages.Add(priorVersionMarkMessage(
                $"Aggregate projection for {aggregate.AggregateType.FullNameInCode()}", aggregate.Version));
        }

        foreach (var composite in All.OfType<CompositeProjection<IDocumentSession, IQuerySession>>())
        {
            if (composite.Version <= 1 || !composite.Options.StartsFromPriorVersionMark) continue;

            // A member normally carries the composite's version, so every aggregate member writes to a new table. With
            // KeepUnchangedMembers (#1147) a member keeps its own version, and one still at version 1 keeps its table
            // and its progress, so only the members above version 1 can be the new, empty ones.
            var aggregates = aggregatesIn(composite)
                .Where(x => x.Version > 1)
                .Select(x => x.AggregateType.FullNameInCode())
                .Distinct()
                .ToArray();
            if (aggregates.Length == 0) continue;

            messages.Add(priorVersionMarkMessage(
                $"Composite projection '{composite.Name}', which projects {string.Join(", ", aggregates)},",
                composite.Version));
        }

        if (messages.Count > 0)
        {
            throw new InvalidProjectionException(messages.ToArray());
        }
    }

    private static string priorVersionMarkMessage(string subject, uint version) =>
        $"{subject} is at Version {version} and calls Options.SubscribeFromPriorVersionMark(). A new version of an aggregate projection writes its documents to a new, empty table, and Polecat does not run projection backfills (https://github.com/JasperFx/polecat/issues/1055), so the events before the prior version's mark would never be applied and every document would be built without its history. Remove SubscribeFromPriorVersionMark() to let the new version catch up over the whole event history, or rebuild it.";

    private static IEnumerable<IAggregateProjection> aggregatesIn(
        CompositeProjection<IDocumentSession, IQuerySession> composite)
    {
        foreach (var member in composite.AllProjections())
        {
            if (member is IAggregateProjection aggregate) yield return aggregate;

            if (member is CompositeProjection<IDocumentSession, IQuerySession> nested)
            {
                foreach (var inner in aggregatesIn(nested)) yield return inner;
            }
        }
    }

    /// <summary>
    /// Find a registered natural key definition for the given aggregate type, if any.
    /// </summary>
    public NaturalKeyDefinition? FindNaturalKeyDefinition(Type aggregateType)
    {
        if (TryFindAggregate(aggregateType, out var projection))
        {
            return projection.NaturalKeyDefinition;
        }

        return null;
    }

    /// <summary>
    ///     Build the inline projection instances. Called once at DocumentStore construction.
    /// </summary>
    /// <remarks>
    ///     #1217: cached per registration generation. The fast path is a lock-free read. A build runs under the
    ///     registration lock, so concurrent first saves build one set between them, and a set built from the
    ///     registrations before a natural-key auto-registration can never be kept after it.
    /// </remarks>
    internal IInlineProjection<IDocumentSession>[] BuildInlineProjections()
    {
        var current = Volatile.Read(ref _inlineProjections);
        if (current != null && current.Generation == Volatile.Read(ref _registrationGeneration))
        {
            return current.Projections;
        }

        lock (_registrationLock)
        {
            current = _inlineProjections;
            if (current != null && current.Generation == _registrationGeneration) return current.Projections;

            var built = buildInlineProjections(sourcesIncluding(_registeredAfterBuild).ToArray());
            Volatile.Write(ref _inlineProjections, new InlineProjectionSet(_registrationGeneration, built));
            return built;
        }
    }

    private IInlineProjection<IDocumentSession>[] buildInlineProjections(
        IProjectionSource<IDocumentSession, IQuerySession>[] sources)
    {
        // Ensure any FlatTableProjections are compiled
        foreach (var source in sources)
        {
            if (source is FlatTableProjection flatTable)
            {
                flatTable.Compile(_events);
            }
        }

        var inlineList = sources
            .Where(x => x.Lifecycle == ProjectionLifecycle.Inline)
            .Select(x => x.BuildForInline())
            .ToList();

        // Add natural key inline projections for any aggregate projections with natural keys
        foreach (var source in sources)
        {
            if (source is IAggregateProjection { NaturalKeyDefinition: not null } aggProjection)
            {
                inlineList.Add(new NaturalKeyProjection(aggProjection.NaturalKeyDefinition, _events));
            }
        }

        return inlineList.ToArray();
    }

    /// <summary>
    ///     The document providers for every type published by an <see cref="ProjectionLifecycle.Inline" />
    ///     projection, so <c>SaveChangesAsync</c> can pre-create those tables before the projections run.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         #548: this set is derived entirely from configuration — it cannot change between saves —
    ///         but it used to be rebuilt from <see cref="ProjectionGraph{T,TOperations,TQuerySession}.All" />
    ///         on <em>every</em> save that touched a stream in a store with any inline projection. Computed
    ///         once here instead.
    ///     </para>
    ///     <para>
    ///         Deferred to first use rather than computed when the store is constructed, because
    ///         projections can be registered right up until the store is built and
    ///         <see cref="StoreOptions.Providers" /> is not wired until then either. Same discipline as
    ///         <see cref="BuildInlineProjections" /> above, which the store wraps in a <c>Lazy</c> for the
    ///         same reason.
    ///     </para>
    ///     <para>
    ///         #846: types with custom projection storage are excluded, for the reason given on
    ///         <c>ConfiguredDocumentProviders.MaterializeConfigured</c>: an EF Core projection's document
    ///         lives in a <c>DbContext</c>, not in a <c>pc_doc_*</c> table. This list missed that rule, so
    ///         the first save to reach an EF projection created a table nothing uses, and did it from
    ///         inside the save's transaction on a connection of its own, which at <c>Max Pool Size=1</c>
    ///         could never open.
    ///     </para>
    /// </remarks>
    internal DocumentProvider[] InlineProjectedProviders => Volatile.Read(ref _inlineProjectedProviders).Value;
}
