using JasperFx.Events;
using JasperFx.Events.Tags;
using Polecat.Linq;

namespace Polecat.Events;

/// <summary>
///     Polecat's read-side event-store API.
/// </summary>
/// <remarks>
/// Polecat 4 dedupe pillar: the database-agnostic surface (FetchStreamAsync,
/// AggregateStreamAsync, AggregateStreamToLastKnownAsync, LoadAsync,
/// FetchStreamStateAsync) now lives in <see cref="JasperFx.Events.IQueryEventStore"/>.
/// This interface adds the Polecat-specific LINQ-returning methods that return
/// <see cref="IPolecatQueryable{T}"/>.
/// </remarks>
public interface IQueryEventStore : JasperFx.Events.IQueryEventStore
{
    /// <summary>
    ///     Query directly against ONLY the raw event data for a specific event type.
    ///     Warning: this searches the entire event table and is primarily intended
    ///     for diagnostics and troubleshooting.
    /// </summary>
    IPolecatQueryable<T> QueryRawEventDataOnly<T>() where T : class;

    /// <summary>
    ///     Query directly against the raw event data across all event types.
    ///     Returns IEvent wrappers with full metadata.
    /// </summary>
    /// <remarks>
    ///     Archived events are left out unless a predicate opts in, with
    ///     <see cref="Polecat.Events.Archiving.ArchivedEventExtensions.MaybeArchived" /> for live and
    ///     archived events together, or by naming <see cref="IEvent.IsArchived" />, which replaces the
    ///     implicit filter.
    /// </remarks>
    IPolecatQueryable<IEvent> QueryAllRawEvents();

    /// <summary>
    ///     Fetch the latest aggregate state for a stream by Guid id.
    ///     Convenience wrapper around AggregateStreamAsync. Available from the
    ///     read-only query session; the write-side equivalent on
    ///     <see cref="IEventOperations"/> additionally includes events appended
    ///     in the current unit of work.
    /// </summary>
    ValueTask<T?> FetchLatest<T>(Guid id, CancellationToken cancellation = default) where T : class;

    /// <summary>
    ///     Fetch the latest aggregate state for a stream by string key.
    ///     Convenience wrapper around AggregateStreamAsync.
    /// </summary>
    ValueTask<T?> FetchLatest<T>(string key, CancellationToken cancellation = default) where T : class;

    /// <summary>
    ///     Lightweight existence check: are there any events matching the given tag query? Useful for DCB guard
    ///     clauses. Every condition's tag type must be registered.
    /// </summary>
    /// <remarks>
    ///     #1179: on the read side, so a plain <see cref="IQuerySession" /> answers it as a document session does.
    /// </remarks>
    Task<bool> EventsExistAsync(EventTagQuery query, CancellationToken cancellation = default);

    /// <summary>
    ///     The events matching any of the OR'd conditions of a tag query, in sequence order, whichever streams they
    ///     are in.
    /// </summary>
    Task<IReadOnlyList<IEvent>> QueryByTagsAsync(EventTagQuery query, CancellationToken cancellation = default);

    /// <summary>
    ///     <see cref="QueryByTagsAsync(EventTagQuery, CancellationToken)" />, reading back every tag each returned
    ///     event carries when <paramref name="includeTags" /> is true (jasperfx#1318).
    /// </summary>
    Task<IReadOnlyList<IEvent>> QueryByTagsAsync(EventTagQuery query, bool includeTags,
        CancellationToken cancellation = default);

    /// <summary>
    ///     The events a tag query matches, folded live into <typeparamref name="T" />; null when nothing matches.
    /// </summary>
    Task<T?> AggregateByTagsAsync<T>(EventTagQuery query, CancellationToken cancellation = default) where T : class;
}
