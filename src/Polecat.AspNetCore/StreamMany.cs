using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Metadata;
using Polecat.Linq;

namespace Polecat.AspNetCore;

/// <summary>
/// Minimal-API endpoint return value that streams a JSON array of Polecat documents
/// to the HTTP response.
/// <para>
/// Unlike <see cref="StreamOne{T}"/>, this type never returns 404: an empty result
/// set yields an empty JSON array (<c>[]</c>) with status <see cref="OnFoundStatus"/>
/// (default 200).
/// </para>
/// </summary>
/// <typeparam name="T">The document type contained in the array.</typeparam>
public sealed class StreamMany<T> : IResult, IEndpointMetadataProvider
{
    private readonly IQueryable<T> _queryable;

    /// <summary>
    /// Create a <see cref="StreamMany{T}"/> wrapping a Polecat <see cref="IQueryable{T}"/>.
    /// All matching documents are streamed as a JSON array.
    /// </summary>
    public StreamMany(IQueryable<T> queryable)
    {
        _queryable = queryable ?? throw new ArgumentNullException(nameof(queryable));
    }

    /// <summary>
    /// Status code written with the response. Defaults to 200.
    /// </summary>
    public int OnFoundStatus { get; init; } = StatusCodes.Status200OK;

    /// <summary>
    /// Response content type. Defaults to <c>application/json</c>.
    /// </summary>
    public string ContentType { get; init; } = "application/json";

    /// <inheritdoc />
    // IResult.ExecuteAsync isn't annotated [RequiresDynamicCode] / [RequiresUnreferencedCode]
    // in the BCL, so propagating the contract from our override produces IL2046 / IL3051
    // "annotations must match across all interface implementations" warnings. The contract
    // is genuinely required here (default STJ reflective serialization over T); suppress
    // the interface-mismatch codes with explicit justification + carry the consumer-facing
    // RUC/RDC on the override.
    [UnconditionalSuppressMessage("Trimming", "IL2046",
        Justification = "IResult.ExecuteAsync is not RUC-annotated; the contract lives on this override.")]
    [UnconditionalSuppressMessage("AOT", "IL3051",
        Justification = "IResult.ExecuteAsync is not RDC-annotated; the contract lives on this override.")]
    [RequiresDynamicCode("StreamMany<T>.ExecuteAsync serializes each row with the store's ISerializer, which uses STJ runtime codegen by default. AOT consumers must configure the store with a source-generator-backed serializer for T.")]
    [RequiresUnreferencedCode("StreamMany<T>.ExecuteAsync reflects over T's properties through the store's ISerializer (STJ by default). AOT consumers must preserve T's serialized members through DynamicallyAccessedMembers or source generation.")]
    public async Task ExecuteAsync(HttpContext httpContext)
    {
        ArgumentNullException.ThrowIfNull(httpContext);

        // #1236: each row is written with the store's serializer, so the array has the same casing (and
        // enum storage, converters) as the stored JSON StreamOne<T> and StreamPaged<T> send.
        var serializer = StoreJson.SerializerFor(_queryable);

        // #801: the rows go from the reader to the response pipe one at a time, so the whole result set
        // is never in memory, at the cost of a chunked (unknown-length) response. The query runs on the
        // first read, before anything is written, so a query that fails still fails the request with
        // nothing sent (stream_many_fails_a_refused_query_before_writing_anything). Only a failure after
        // rows are flowing can cut the body short, which no streaming response can avoid.
        var token = httpContext.RequestAborted;
        await using var rows = _queryable.ToAsyncEnumerable(token).GetAsyncEnumerator(token);
        var hasRow = await rows.MoveNextAsync();

        httpContext.Response.StatusCode = OnFoundStatus;
        httpContext.Response.ContentType = ContentType;

        var writer = httpContext.Response.BodyWriter;
        writer.Write("["u8);

        var written = 0;
        while (hasRow)
        {
            if (written > 0)
            {
                writer.Write(","u8);
            }

            StoreJson.Write(serializer, rows.Current, writer);
            written++;

            // Hand what has accumulated to the socket now and then, rather than buffering the whole array.
            if (written % FlushEvery == 0)
            {
                await writer.FlushAsync(token);
            }

            hasRow = await rows.MoveNextAsync();
        }

        writer.Write("]"u8);
        await writer.FlushAsync(token);
    }

    private const int FlushEvery = 100;

    /// <summary>
    /// Populates endpoint metadata so OpenAPI correctly advertises a
    /// <c>200: T[]</c> response for this endpoint. No 404 is advertised
    /// because an empty array is a valid response.
    /// </summary>
    public static void PopulateMetadata(MethodInfo method, EndpointBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Metadata.Add(new ProducesResponseTypeMetadata(
            StatusCodes.Status200OK, typeof(IReadOnlyList<T>), ["application/json"]));
    }
}
