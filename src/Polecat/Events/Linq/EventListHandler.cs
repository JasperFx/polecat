using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using JasperFx.Events;
using Microsoft.Data.SqlClient;
using Polecat.Serialization;
using Polecat.Internal.Sessions;

namespace Polecat.Events.Linq;

/// <summary>
///     Reads IEvent objects from a multi-column result set on pc_events.
///     Column layout: seq_id, id, stream_id, version, data, type, timestamp, tenant_id, dotnet_type,
///     is_archived, bdata (#388), then the optional metadata columns.
/// </summary>
[UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
    Justification = "Class-level: hydrates IEvent via EventGraph.Wrap (which routes through ISerializer.FromJson). Event types are preserved by EventGraph registration on the caller side per the AOT publishing guide.")]
[UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
    Justification = "Class-level: ISerializer.FromJson and Event<T>.MakeGenericType for envelope construction are annotated RDC. AOT consumers register concrete event types ahead of time.")]
internal class EventListHandler
{
    private readonly ISerializer _serializer;
    private readonly EventGraph _events;

    public EventListHandler(ISerializer serializer, EventGraph events)
    {
        _serializer = serializer;
        _events = events;
    }

    public async Task<IReadOnlyList<IEvent>> HandleAsync(DbDataReader reader, CancellationToken token)
    {
        // #1279 item 4: through the reader every hydration path shares
        var rowReader = _events.RowReaderFor(_serializer);
        var results = new List<IEvent>();

        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            results.Add(await rowReader.ReadOrThrowAsync(reader, token).ConfigureAwait(false));
        }

        return results;
    }
}
