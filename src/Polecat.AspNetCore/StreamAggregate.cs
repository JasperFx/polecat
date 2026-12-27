using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using JasperFx.Events.AspNetCore;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Metadata;

namespace Polecat.AspNetCore;

/// <summary>
/// Minimal-API endpoint return value that streams the latest projected state of an
/// event-sourced aggregate as JSON to the HTTP response.
/// <para>
/// Returns HTTP <c>404</c> if no aggregate exists for the supplied id,
/// <see cref="OnFoundStatus"/> (default 200) if it does.
/// </para>
/// <para>
/// <b>StreamAggregate vs StreamOne.</b> Use <see cref="StreamAggregate{T}"/>
/// for event-sourced aggregates — Polecat rebuilds (or reads the snapshot of) the
/// latest aggregate state from events before streaming. Use <see cref="StreamOne{T}"/>
/// for regular documents that are stored directly (not event-sourced).
/// </para>
/// </summary>
/// <typeparam name="T">The aggregate type.</typeparam>
/// <remarks>
/// The constraint is <c>where T : class</c>, as on Marten's <c>StreamAggregate&lt;T&gt;</c> and on
/// <c>FetchLatest&lt;T&gt;</c> itself, so an aggregate built by a static <c>Create</c> method or a
/// positional record works too (polecat#1228). The session parameter is <see cref="IQuerySession"/>,
/// which Marten narrows to <c>IDocumentSession</c>: an <see cref="IDocumentSession"/> converts to it, so
/// code written against Marten's signature compiles unchanged, and a read-only endpoint can still pass
/// a query session.
/// </remarks>
public sealed class StreamAggregate<T> : IResult, IEndpointMetadataProvider where T : class
{
    private readonly IQuerySession _session;
    private readonly Guid _guidId;
    private readonly string? _stringId;
    private readonly bool _useGuid;

    /// <summary>
    /// Stream the latest aggregate state of type <typeparamref name="T"/> for
    /// the aggregate whose stream is identified by <paramref name="id"/>.
    /// </summary>
    public StreamAggregate(IQuerySession session, Guid id)
    {
        _session = session ?? throw new ArgumentNullException(nameof(session));
        _guidId = id;
        _stringId = null;
        _useGuid = true;
    }

    /// <summary>
    /// Stream the latest aggregate state of type <typeparamref name="T"/> for
    /// the aggregate whose stream is identified by string <paramref name="id"/>
    /// (for stores configured with string-keyed streams).
    /// </summary>
    public StreamAggregate(IQuerySession session, string id)
    {
        _session = session ?? throw new ArgumentNullException(nameof(session));
        _stringId = id ?? throw new ArgumentNullException(nameof(id));
        _guidId = Guid.Empty;
        _useGuid = false;
    }

    /// <summary>
    /// Status code written when the aggregate is found. Defaults to 200.
    /// </summary>
    public int OnFoundStatus { get; init; } = StatusCodes.Status200OK;

    /// <summary>
    /// Response content type. Defaults to <c>application/json</c>.
    /// </summary>
    public string ContentType { get; init; } = "application/json";

    /// <summary>
    /// When <c>true</c> (the default), an <c>ETag</c> response header carrying the stream version
    /// is emitted on a hit, and an incoming <c>If-None-Match</c> that matches the current version
    /// yields <c>304 Not Modified</c> with an empty body — skipping the aggregation entirely. Set to
    /// <c>false</c> to restore the pre-ETag behavior exactly (no header, no conditional handling).
    /// </summary>
    public bool EmitETag { get; init; } = true;

    /// <inheritdoc />
    [UnconditionalSuppressMessage("Trimming", "IL2046",
        Justification = "IResult.ExecuteAsync is not RUC-annotated; the contract lives on this override.")]
    [UnconditionalSuppressMessage("AOT", "IL3051",
        Justification = "IResult.ExecuteAsync is not RDC-annotated; the contract lives on this override.")]
    [RequiresDynamicCode("StreamAggregate<T>.ExecuteAsync serializes the live-projected aggregate with the store's ISerializer, which uses STJ runtime codegen by default. AOT consumers must configure the store with a source-generator-backed serializer for T.")]
    [RequiresUnreferencedCode("StreamAggregate<T>.ExecuteAsync reflects over T's properties through the store's ISerializer (STJ by default). AOT consumers must preserve T's serialized members through DynamicallyAccessedMembers or source generation. The underlying FetchLatest<T> call also goes through the source-generated projection dispatcher — see the partial-class requirement on aggregate document types.")]
    public async Task ExecuteAsync(HttpContext httpContext)
    {
        ArgumentNullException.ThrowIfNull(httpContext);

        // Read the stream's version cheaply BEFORE folding so a 304 skips the aggregation entirely.
        var state = _useGuid
            ? await _session.Events.FetchStreamStateAsync(_guidId, httpContext.RequestAborted)
            : await _session.Events.FetchStreamStateAsync(_stringId!, httpContext.RequestAborted);

        // #1284: the shared 200 / 304 / 404 decision (jasperfx#1537), made on the stream's version before
        // the fold. Only a miss or a 304 is written here; the ETag header waits for the aggregate.
        var etag = EmitETag && state is not null ? HttpETags.Format(state.Version) : null;
        switch (ConditionalResponses.Decide(httpContext, state is not null, etag))
        {
            case ConditionalOutcome.NotFound:
                ConditionalResponses.WriteNotFound(httpContext);
                return;

            case ConditionalOutcome.NotModified:
                ConditionalResponses.WriteNotModified(httpContext, etag!);
                return;
        }

        var aggregate = _useGuid
            ? await _session.Events.FetchLatest<T>(_guidId, httpContext.RequestAborted)
            : await _session.Events.FetchLatest<T>(_stringId!, httpContext.RequestAborted);

        if (ConditionalResponses.Apply(httpContext, aggregate is not null, etag) != ConditionalOutcome.WriteBody)
        {
            return;
        }

        httpContext.Response.StatusCode = OnFoundStatus;
        httpContext.Response.ContentType = ContentType;
        // #1236: the store's serializer, not JsonSerializer's defaults, so the aggregate has the casing
        // (and enum storage, converters) of the stored JSON StreamOne<T> sends for the same document.
        var writer = httpContext.Response.BodyWriter;
        StoreJson.Write(_session.Serializer, aggregate, writer);
        await writer.FlushAsync(httpContext.RequestAborted);
    }

    /// <summary>
    /// Populates endpoint metadata so OpenAPI correctly advertises a
    /// <c>200: T</c> and <c>404</c> response for this endpoint.
    /// </summary>
    public static void PopulateMetadata(MethodInfo method, EndpointBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Metadata.Add(new ProducesResponseTypeMetadata(
            StatusCodes.Status200OK, typeof(T), ["application/json"]));
        builder.Metadata.Add(new ProducesResponseTypeMetadata(
            StatusCodes.Status304NotModified, typeof(void), []));
        builder.Metadata.Add(new ProducesResponseTypeMetadata(
            StatusCodes.Status404NotFound, typeof(void), []));
    }
}
