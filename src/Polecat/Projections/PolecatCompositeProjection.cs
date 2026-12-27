using System.Diagnostics.CodeAnalysis;
using JasperFx.Core.Reflection;
using JasperFx.Events.Projections;
using JasperFx.Events.Projections.Composite;
using Polecat.Events;
using Polecat.Storage;

namespace Polecat.Projections;

/// <summary>
///     Polecat-specific composite projection that composes multiple projections
///     into ordered stages. Stages run sequentially, projections within a stage
///     run in parallel.
/// </summary>
public class PolecatCompositeProjection : CompositeProjection<IDocumentSession, IQuerySession>
{
    private readonly StoreOptions _options;

    internal PolecatCompositeProjection(string name, StoreOptions options) : base(name)
    {
        _options = options;
        Lifecycle = ProjectionLifecycle.Async;
    }

    /// <summary>
    ///     #1147 (jasperfx#684): <c>KeepUnchangedMembers</c> is on and this composite has the single stage it needs, so
    ///     each member keeps its own version. A multi-stage composite replays every member whatever the setting.
    /// </summary>
    internal bool MembersKeepTheirOwnVersions =>
        KeepUnchangedMembers && Stages.Count(x => x.Projections.Count > 0) <= 1;

    /// <summary>
    ///     Add a projection source to be executed within this composite.
    /// </summary>
    public void Add(IProjectionSource<IDocumentSession, IQuerySession> projection, int stageNumber = 1)
    {
        if (projection is ProjectionBase b)
        {
            b.Lifecycle = ProjectionLifecycle.Async;
            b.AssembleAndAssertValidity();
        }

        StageFor(stageNumber).Add(projection);
    }

    /// <summary>
    ///     Add a custom IProjection implementation to be executed within this composite.
    ///     The projection will be wrapped for composite-safe execution. A rebuild tears down the documents it
    ///     names through <see cref="IPublishesTypes" />, if it implements it (#1279).
    /// </summary>
    public void Add(IProjection projection, int stageNumber = 1)
    {
        var wrapper = new CompositeProjectionSource<IDocumentSession, IQuerySession>(projection);
        StageFor(stageNumber).Add(wrapper);
    }

    /// <summary>
    ///     Add a custom <see cref="IProjection" /> implementation to be executed within this composite,
    ///     declaring what it writes so that a rebuild can tear that data down first.
    /// </summary>
    /// <remarks>
    ///     #439 / marten#5175: a raw <see cref="IProjection" /> describes neither its storage nor its
    ///     teardown, so a composite rebuild has nothing to delete for it and would replay onto surviving
    ///     rows. Use this overload — typically
    ///     <c>options =&gt; options.DeleteViewTypeOnTeardown&lt;MyView&gt;()</c> — for any custom
    ///     projection that writes documents and does not implement <see cref="IPublishesTypes" />. A member
    ///     that derives from <c>ProjectionBase</c>, or implements <see cref="IPublishesTypes" /> (#1279),
    ///     already says what it writes and needs no declaration here.
    /// </remarks>
    /// <param name="projection">The custom IProjection implementation.</param>
    /// <param name="configure">Configures the member's async options, principally its teardown rules.</param>
    /// <param name="stageNumber">Optionally move the execution to a later stage. The default is 1.</param>
    public void Add(IProjection projection, Action<AsyncOptions> configure, int stageNumber = 1)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var wrapper = new CompositeProjectionSource<IDocumentSession, IQuerySession>(projection);
        configure(wrapper.Options);
        StageFor(stageNumber).Add(wrapper);
    }

    /// <summary>
    ///     Add a projection source by type to be executed within this composite.
    /// </summary>
    public void Add<T>(int stageNumber = 1) where T : IProjectionSource<IDocumentSession, IQuerySession>, new()
    {
        Add(new T(), stageNumber);
    }

    /// <summary>
    ///     Add a snapshot (self-aggregating) projection for the document type <typeparamref name="T"/>
    ///     to this composite. Behaves identically to Marten's <c>composite.Snapshot&lt;T&gt;()</c> —
    ///     under the hood it builds and registers a <see cref="SingleStreamProjection{TDoc, TId}"/>
    ///     with the appropriate identity type resolved from <typeparamref name="T"/>'s <c>Id</c> property.
    ///     Composite snapshots always run asynchronously.
    /// </summary>
    /// <typeparam name="T">
    ///     The aggregate document type. Must be self-aggregating (has its own <c>Apply</c>/<c>Create</c> methods).
    /// </typeparam>
    /// <param name="stageNumber">
    ///     Optionally move the execution of this snapshot projection to a later stage. The default is 1.
    /// </param>
    [RequiresDynamicCode("Closes SingleStreamProjection<,> over (T, T.Id) via Type.MakeGenericType. AOT consumers should register a concrete SingleStreamProjection<TDoc, TId> subclass via composite.Add() instead.")]
    [RequiresUnreferencedCode("Resolves T's Id property via DocumentMapping reflection. AOT consumers must preserve T's Id member through DynamicallyAccessedMembers or source generation.")]
    public void Snapshot<T>(int stageNumber = 1) where T : notnull
    {
        if (typeof(T).CanBeCastTo<ProjectionBase>())
        {
            throw new InvalidOperationException(
                $"This registration mechanism can only be used for an aggregate type that is 'self-aggregating'. " +
                $"Please use composite.Add() instead to register {typeof(T).FullNameInCode()}.");
        }

        var identityType = new DocumentMapping(typeof(T), _options).AggregateIdType;

        // jasperfx#1420: an [AggregateByTag] document is a single-tag projection over its identity member
        var source = AggregateByTagProjections.FindAttribute(typeof(T)) is { } byTag
            ? AggregateByTagProjections.Build(typeof(T), byTag.TagType, identityType)
            : typeof(SingleStreamProjection<,>).CloseAndBuildAs<ProjectionBase>(typeof(T), identityType);
        source.Lifecycle = ProjectionLifecycle.Async;
        source.AssembleAndAssertValidity();

        StageFor(stageNumber).Add((IProjectionSource<IDocumentSession, IQuerySession>)source);
    }
}
