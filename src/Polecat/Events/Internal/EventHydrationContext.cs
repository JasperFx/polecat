using JasperFx.Events;
using Polecat.Serialization;

namespace Polecat.Events.Internal;

/// <summary>
///     Per-call context for reading <c>pc_events</c> rows into a raw
///     <see cref="JasperFx.Descriptors.EventRecord"/> (the <see cref="IEventStore"/>
///     explorer's <c>ReadStreamAsync</c>, through <see cref="PcEventsRowReader.ReadEventRecord"/>).
///     A row becomes an <see cref="IEvent"/> through <see cref="PolecatEventRowReader"/> instead (#1279 item 4).
/// </summary>
/// <remarks>
///     <see cref="DefaultTenantId"/> is the fallback when the row's <c>tenant_id</c> column is NULL.
/// </remarks>
internal sealed class EventHydrationContext
{
    public EventHydrationContext(
        EventGraph eventGraph,
        ISerializer serializer,
        object streamId,
        string defaultTenantId)
    {
        EventGraph = eventGraph;
        Serializer = serializer;
        StreamId = streamId;
        DefaultTenantId = defaultTenantId;
    }

    public EventGraph EventGraph { get; }
    public ISerializer Serializer { get; }

    /// <summary>
    ///     The stream id the caller is reading (<see cref="System.Guid"/> or
    ///     <see cref="string"/> depending on the active
    ///     <see cref="JasperFx.Events.StreamIdentity"/>).
    ///     <see cref="PcEventsRowReader.ReadEventRecord"/> reads each row's own <c>stream_id</c> instead.
    /// </summary>
    public object StreamId { get; }

    /// <summary>
    ///     Tenant id substituted when a row's <c>tenant_id</c> column is
    ///     NULL.
    /// </summary>
    public string DefaultTenantId { get; }
}
