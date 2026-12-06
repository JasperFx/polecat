using JasperFx;

namespace Polecat.Exceptions;

/// <summary>
///     Thrown by <c>FetchForWriting</c>, <c>FetchForExclusiveWriting</c>, <c>FetchManyForWriting</c> and
///     <c>FetchLatest</c> for an aggregate projected with <c>ProjectionLifecycle.Async</c>, when the
///     aggregate's snapshot document exists but its stream does not, as after
///     <c>DeleteAllEventDataAsync</c>, which leaves documents in place. Mirrors Marten's exception of the
///     same name.
/// </summary>
/// <remarks>
///     There is no stream to append to, and a new stream started under that id would have the async daemon
///     fold its events onto the old snapshot, so neither the snapshot nor a new, empty aggregate is a right
///     answer. Delete the snapshot document, or restore the stream.
/// </remarks>
public class SnapshotWithoutStreamException : Exception
{
    /// <summary>
    ///     #1181: ends with a "See &lt;link&gt;" line pointing at this exception's page in the error reference, so the
    ///     link survives into a log line or a dead letter.
    /// </summary>
    public override string Message => ExceptionHelpLink.AppendTo(base.Message, HelpLink);

    public SnapshotWithoutStreamException(Type aggregateType, object id)
        : base($"The snapshot of {aggregateType.FullName} '{id}' exists, but its stream does not. Delete the snapshot "
               + "document, or restore the stream.")
    {
        HelpLink = PolecatErrorReference.SnapshotWithoutStream;
        AggregateType = aggregateType;
        Id = id;
    }

    /// <summary>The aggregate type being fetched.</summary>
    public Type AggregateType { get; }

    /// <summary>The identity of the stream being fetched.</summary>
    public object Id { get; }
}
