using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using JasperFx.Events.AspNetCore;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Metadata;
using Polecat.Events;

namespace Polecat.AspNetCore;

/// <summary>
/// Minimal-API / Wolverine.Http endpoint return value that streams the latest projected state of an event-sourced
/// aggregate as JSON, found by any key <c>FetchLatest&lt;T, TKey&gt;</c> takes (#1269, port of marten#6322): a
/// natural key (<c>[NaturalKey]</c> or <c>[MappedNaturalKey&lt;TSource&gt;]</c>), a strong-typed identifier wrapping
/// the stream id, or the stream id itself. The key is resolved exactly as <c>FetchLatest&lt;T, TKey&gt;</c> resolves
/// it, the session's tenant included.
/// <para>
/// Returns HTTP <c>404</c> if no live stream has the key (a null key and an archived stream included),
/// <see cref="OnFoundStatus"/> (default 200) if one does.
/// </para>
/// <para>
/// Use <see cref="StreamAggregate{T}"/> when the endpoint has the <c>Guid</c> or <c>string</c> stream id. This form
/// behaves the same way, ETag and <c>If-None-Match</c> included.
/// </para>
/// </summary>
/// <typeparam name="T">The aggregate type.</typeparam>
/// <typeparam name="TKey">The key type: a natural key, a strong-typed identifier, or <c>Guid</c> / <c>string</c>.</typeparam>
public sealed class StreamAggregate<T, TKey> : IResult, IEndpointMetadataProvider where T : class where TKey : notnull
{
    private readonly IQuerySession _session;
    private readonly TKey _key;

    /// <summary>
    /// Stream the latest aggregate state of type <typeparamref name="T"/> for the stream that
    /// <paramref name="key"/> names. Takes an <see cref="IQuerySession"/> or an <see cref="IDocumentSession"/>.
    /// </summary>
    public StreamAggregate(IQuerySession session, TKey key)
    {
        _session = session ?? throw new ArgumentNullException(nameof(session));
        _key = key;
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
    /// When <c>true</c> (the default), an <c>ETag</c> response header carrying the version of the stream the key
    /// names is emitted on a hit, and an incoming <c>If-None-Match</c> that matches it yields <c>304 Not
    /// Modified</c> with an empty body. The key and its stream's version are read in one statement before the
    /// aggregate is fetched, so a cache hit skips the aggregation, and the aggregate written is that same stream's.
    /// </summary>
    public bool EmitETag { get; init; } = true;

    /// <inheritdoc />
    [UnconditionalSuppressMessage("Trimming", "IL2046",
        Justification = "IResult.ExecuteAsync is not RUC-annotated; the contract lives on this override.")]
    [UnconditionalSuppressMessage("AOT", "IL3051",
        Justification = "IResult.ExecuteAsync is not RDC-annotated; the contract lives on this override.")]
    [RequiresDynamicCode("StreamAggregate<T, TKey>.ExecuteAsync serializes the aggregate with the store's ISerializer, which uses STJ runtime codegen by default.")]
    [RequiresUnreferencedCode("StreamAggregate<T, TKey>.ExecuteAsync reflects over T's properties through the store's ISerializer (STJ by default).")]
    public async Task ExecuteAsync(HttpContext httpContext)
    {
        ArgumentNullException.ThrowIfNull(httpContext);

        var events = EventStreamExtensions.EventStoreOf(_session.Events);
        var stream = await events.ResolveStreamAsync<T, TKey>(_key, httpContext.RequestAborted)
            .ConfigureAwait(false);

        // #1284: the shared 200 / 304 / 404 decision (jasperfx#1537), made on the stream's version before
        // the fold. Only a miss or a 304 is written here; the ETag header waits for the aggregate.
        var etag = EmitETag && stream != null ? HttpETags.Format(stream.Value.Version) : null;
        switch (ConditionalResponses.Decide(httpContext, stream != null, etag))
        {
            case ConditionalOutcome.NotFound:
                ConditionalResponses.WriteNotFound(httpContext);
                return;

            case ConditionalOutcome.NotModified:
                ConditionalResponses.WriteNotModified(httpContext, etag!);
                return;
        }

        // The stream the ETag describes, by its id, rather than resolving the key a second time
        var resolved = stream!.Value;
        var aggregate = resolved.StreamId is Guid id
            ? await events.FetchLatest<T>(id, httpContext.RequestAborted).ConfigureAwait(false)
            : await events.FetchLatest<T>((string)resolved.StreamId, httpContext.RequestAborted)
                .ConfigureAwait(false);

        if (ConditionalResponses.Apply(httpContext, aggregate is not null, etag) != ConditionalOutcome.WriteBody)
        {
            return;
        }

        httpContext.Response.StatusCode = OnFoundStatus;
        httpContext.Response.ContentType = ContentType;
        var writer = httpContext.Response.BodyWriter;
        StoreJson.Write(events.SessionSerializer, aggregate, writer);
        await writer.FlushAsync(httpContext.RequestAborted).ConfigureAwait(false);
    }

    /// <summary>
    /// Populates endpoint metadata so OpenAPI correctly advertises a
    /// <c>200: T</c>, <c>304</c> and <c>404</c> response for this endpoint.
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
