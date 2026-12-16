using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using Polecat.Internal;
using Polecat.Linq;
using Polecat.Serialization;

namespace Polecat.AspNetCore;

/// <summary>
/// #1236: every <c>Stream*</c> result writes its body with the store's serializer, so a response has
/// the casing, enum storage and converters the stored JSON has, whichever result shape the endpoint
/// uses. <see cref="StreamOne{T}"/> and <see cref="StreamPaged{T}"/> stream the stored JSON itself;
/// the results that serialize a .NET value (an aggregate, a row, an event DTO) come through here.
/// </summary>
internal static class StoreJson
{
    private static readonly byte[] NullLiteral = "null"u8.ToArray();

    /// <summary>
    /// The serializer of the session a Polecat <see cref="IQueryable{T}"/> was created from.
    /// </summary>
    internal static ISerializer SerializerFor<T>(IQueryable<T> queryable)
    {
        if (queryable.Provider is not PolecatLinqQueryProvider provider)
        {
            throw new InvalidOperationException(
                $"{typeof(T).Name} results can only be streamed from a Polecat IQueryable (session.Query<T>()).");
        }

        return provider.Session.Serializer;
    }

    /// <summary>
    /// Write <paramref name="value"/> as UTF-8 JSON with the store's serializer, or <c>null</c> for a
    /// null value (a scalar <c>Select()</c> can yield one, and <see cref="ISerializer.ToJson(object, IBufferWriter{byte})"/>
    /// needs an instance).
    /// </summary>
    [RequiresUnreferencedCode("Serializes through the store's ISerializer, which uses STJ reflection by default.")]
    [RequiresDynamicCode("Serializes through the store's ISerializer, which uses STJ reflection by default.")]
    internal static void Write(ISerializer serializer, object? value, IBufferWriter<byte> writer)
    {
        if (value is null)
        {
            writer.Write(NullLiteral);
            return;
        }

        serializer.ToJson(value, writer);
    }
}
