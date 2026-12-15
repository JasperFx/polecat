using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.ExceptionServices;
using JasperFx.Core.Reflection;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Projections;
using JasperFx.Events.Daemon;
using JasperFx;

namespace Polecat;

/// <summary>
///     #1169 (jasperfx#1322): <c>Advanced.RebuildSingleStreamAsync&lt;T&gt;</c> reachable from code that holds only an
///     <see cref="IEventStore" /> and a document type or projection name, such as a monitoring console or its agent.
/// </summary>
/// <remarks>
///     <para>
///         <b>Reachability, not new behaviour.</b> Both overloads check what the contract refuses, then close the
///         generic method over the document type and call it, so the three paths are exactly the generic method's:
///         through this process's daemon when it runs the shard, refused with <c>IdentityRebuildRefusedException</c>
///         when the shard is live on another node, and otherwise aggregated and stored here (the only path for an
///         inline or live projection, or a store with no daemon).
///     </para>
///     <para>
///         <b>The refusals come first</b>, because the generic method would not make them: it stores whatever
///         <c>AggregateStreamAsync&lt;T&gt;</c> answers for any type. A type no projection produces, or an unknown
///         name, is <see cref="ArgumentException" />; a projection that is not a single-stream aggregation is
///         <see cref="InvalidOperationException" />; an identity that is not this store's stream identity type is
///         <see cref="ArgumentOutOfRangeException" />. A null tenant is the default tenant.
///     </para>
/// </remarks>
[UnconditionalSuppressMessage("Trimming", "IL2026",
    Justification = "jasperfx#1322: closes Advanced.RebuildSingleStreamAsync<T> over a registered projection's aggregate type, which Polecat's projection and storage paths already require to be preserved. The explicit IEventStore implementation cannot carry the annotation itself (IL2046).")]
[UnconditionalSuppressMessage("AOT", "IL3050",
    Justification = "jasperfx#1322: MakeGenericMethod over a registered aggregate type. An AOT consumer calls the strong-typed Advanced.RebuildSingleStreamAsync<T>. The explicit IEventStore implementation cannot carry the annotation itself (IL3051).")]
[UnconditionalSuppressMessage("Trimming", "IL2060",
    Justification = "jasperfx#1322: see the IL2026 justification.")]
public partial class DocumentStore
{
    private static MethodInfo? _rebuildSingleStream;

    bool IEventStore.SupportsSingleStreamRebuild => true;

    /// <summary>jasperfx#1420: <c>Advanced.RebuildSingleTagAsync&lt;T&gt;</c> rebuilds one tag value's document.</summary>
    bool IEventStore.SupportsSingleTagRebuild => true;

    /// <summary>
    ///     jasperfx#1420: <c>Advanced.RebuildSingleTagAsync&lt;T&gt;</c> for a document type known only as a <see cref="Type" />.
    /// </summary>
    Task IEventStore.RebuildSingleTagAsync(Type documentType, object tagValue, string? tenantId,
        CancellationToken token)
        => Advanced.RebuildSingleTagAsync(documentType, tagValue, tenantId, token);

    Task IEventStore.RebuildSingleStreamAsync(Type documentType, object streamIdentity, string? tenantId,
        CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(documentType);

        var producers = Options.Projections.All
            .Where(x => x is IAggregateProjection aggregate && aggregate.AggregateType == documentType)
            .ToList();

        if (producers.Count == 0)
        {
            throw new ArgumentException(
                $"No projection registered on this store produces '{documentType.FullNameInCode()}', so there is no "
                + "stream to rebuild it from.", nameof(documentType));
        }

        var projection = producers.FirstOrDefault(isSingleStream) ?? producers[0];
        return rebuildSingleStreamAsync(projection, streamIdentity, tenantId, token);
    }

    Task IEventStore.RebuildSingleStreamAsync(string projectionName, object streamIdentity, string? tenantId,
        CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrEmpty(projectionName);

        var projection = Options.Projections.All.FirstOrDefault(x => x.Name == projectionName)
                         ?? throw new ArgumentException(
                             $"No projection named '{projectionName}' is registered on this store. Registered: "
                             + string.Join(", ", Options.Projections.All.Select(x => x.Name)) + ".",
                             nameof(projectionName));

        return rebuildSingleStreamAsync(projection, streamIdentity, tenantId, token);
    }

    private static bool isSingleStream(IProjectionSource<IDocumentSession, IQuerySession> source)
        => source is IAggregateProjection { Scope: AggregationScope.SingleStream };

    private async Task rebuildSingleStreamAsync(IProjectionSource<IDocumentSession, IQuerySession> projection,
        object streamIdentity, string? tenantId, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(streamIdentity);

        if (!isSingleStream(projection))
        {
            throw new InvalidOperationException(
                $"Projection '{projection.Name}' is not a single-stream aggregation, so one stream is not the source of "
                + "one of its documents and it cannot be rebuilt one stream at a time. Rebuild the projection, or one "
                + "identity of it through its daemon.");
        }

        var documentType = ((IAggregateProjection)projection).AggregateType;

        // What IdentityRebuildGuard.CoerceIdentity throws for the same mistake on the daemon path
        var expected = Events.StreamIdentity == StreamIdentity.AsGuid ? typeof(Guid) : typeof(string);
        if (streamIdentity.GetType() != expected)
        {
            throw new ArgumentOutOfRangeException(nameof(streamIdentity),
                $"Projection '{projection.Name}' is keyed by {expected.FullNameInCode()}, but the identity to rebuild "
                + $"was a {streamIdentity.GetType().FullNameInCode()}.");
        }

        _rebuildSingleStream ??= typeof(DocumentStore).GetMethod(nameof(RebuildSingleStreamForAsync),
            BindingFlags.NonPublic | BindingFlags.Instance)!;

        try
        {
            await ((Task)_rebuildSingleStream.MakeGenericMethod(documentType)
                    .Invoke(this, [streamIdentity, tenantId, token])!)
                .ConfigureAwait(false);
        }
        catch (TargetInvocationException e) when (e.InnerException is not null)
        {
            ExceptionDispatchInfo.Capture(e.InnerException).Throw();
            throw;
        }
    }

    private Task RebuildSingleStreamForAsync<T>(object streamIdentity, string? tenantId, CancellationToken token)
        where T : class
    {
        // A null tenant is the default tenant, which is what the tenant-less overloads use
        return (streamIdentity, tenantId) switch
        {
            (Guid id, null) => Advanced.RebuildSingleStreamAsync<T>(id, token),
            (Guid id, { } tenant) => Advanced.RebuildSingleStreamAsync<T>(id, tenant, token),
            (string key, null) => Advanced.RebuildSingleStreamAsync<T>(key, token),
            (string key, { } tenant) => Advanced.RebuildSingleStreamAsync<T>(key, tenant, token),
            _ => throw new ArgumentOutOfRangeException(nameof(streamIdentity))
        };
    }
}
