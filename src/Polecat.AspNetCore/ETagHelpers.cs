using JasperFx.Events.AspNetCore;
using Microsoft.AspNetCore.Http;

namespace Polecat.AspNetCore;

/// <summary>
/// Helpers for HTTP conditional requests (ETag / If-None-Match → 304 Not Modified). Since #1284 every
/// member forwards to <see cref="HttpETags"/> in the shared <c>JasperFx.Events.AspNetCore</c> package
/// (jasperfx#1537), so Polecat, Marten and Fisher format and match entity tags the same way: the
/// <c>*</c> wildcard, comma-separated <c>If-None-Match</c> lists, and the weak comparison RFC 9110
/// requires for <c>If-None-Match</c>, with a <c>W/</c> prefix ignored in either case (<c>w/</c> too).
/// A null or empty tag never matches, <c>*</c> included. This type stays public so code compiled
/// against it keeps working.
/// </summary>
public static class ETagHelpers
{
    /// <summary>
    /// Formats a <see cref="Guid"/> document/stream version as a quoted, opaque ETag value.
    /// </summary>
    public static string Format(Guid version) => HttpETags.Format(version);

    /// <summary>
    /// Formats a <see cref="long"/> document/stream version as a quoted, opaque ETag value.
    /// </summary>
    public static string Format(long version) => HttpETags.Format(version);

    /// <summary>
    /// Returns <c>true</c> when the request's <c>If-None-Match</c> header matches
    /// <paramref name="etag"/> (weak comparison), or contains the <c>*</c> wildcard. A missing or
    /// empty header returns <c>false</c>, and so does an empty <paramref name="etag"/>.
    /// </summary>
    public static bool IfNoneMatchMatches(HttpContext context, string etag)
        => HttpETags.IfNoneMatchMatches(context, etag);
}
