using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using JasperFx.Core.Reflection;
using JasperFx.Events;
using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Polecat.Internal;

namespace Polecat.Events.Daemon;

/// <summary>
///     marten#6003 / #1053: reads the DCB tags of events the daemon loaded, from the <c>pc_event_tag_*</c> tables, for
///     a projection that slices by them (<c>IdentityFromTag</c>, which sets <c>IncludeEventTags</c>). Tags are written
///     at append and never read back otherwise, so without this an async projection grouped by tag sees no tags.
/// </summary>
/// <remarks>
///     One read per registered tag type over the page's sequence range. Under conjoined tenancy a tag row is matched to
///     its event by tenant and sequence, because tenant-partitioned events number each tenant's events on their own.
/// </remarks>
[UnconditionalSuppressMessage("Trimming", "IL2072:DynamicallyAccessedMembers",
    Justification = "The tag types are registered with the store, which preserves them.")]
internal static class EventTagHydrator
{
    private static readonly ConcurrentDictionary<Type, Func<object, object>> _wrappers = new();

    public static async Task HydrateAsync(SqlConnectionSource connections, EventGraph events, IReadOnlyList<IEvent> loaded,
        string? tenantId, CancellationToken token)
    {
        if (loaded.Count == 0 || events.TagTypes.Count == 0) return;

        await using var conn = connections.Create();
        await conn.OpenAsync(token).ConfigureAwait(false);

        await HydrateAsync(conn, events, loaded, tenantId, token).ConfigureAwait(false);
    }

    public static async Task HydrateAsync(SqlConnection conn, EventGraph events, IReadOnlyList<IEvent> loaded,
        string? tenantId, CancellationToken token)
    {
        if (loaded.Count == 0 || events.TagTypes.Count == 0) return;

        var conjoined = events.TenancyStyle == TenancyStyle.Conjoined;
        var floor = long.MaxValue;
        var ceiling = long.MinValue;
        var bySequence = new Dictionary<(string Tenant, long Sequence), IEvent>(loaded.Count);
        foreach (var @event in loaded)
        {
            floor = Math.Min(floor, @event.Sequence);
            ceiling = Math.Max(ceiling, @event.Sequence);
            bySequence[(conjoined ? @event.TenantId : string.Empty, @event.Sequence)] = @event;
        }

        foreach (var registration in events.TagTypes)
        {
            var wrap = wrapperFor(registration);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = conjoined
                ? $"SELECT value, seq_id, tenant_id FROM {tableFor(events, registration)} WHERE seq_id >= @floor AND seq_id <= @ceiling{(tenantId == null ? "" : " AND tenant_id = @tenant")} ORDER BY seq_id;"
                : $"SELECT value, seq_id FROM {tableFor(events, registration)} WHERE seq_id >= @floor AND seq_id <= @ceiling ORDER BY seq_id;";
            cmd.Parameters.Add("@floor", SqlDbType.BigInt).Value = floor;
            cmd.Parameters.Add("@ceiling", SqlDbType.BigInt).Value = ceiling;
            if (conjoined && tenantId != null) cmd.Parameters.AddKey("@tenant", tenantId, events.UnicodeKeys);

            await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
            while (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                var key = (conjoined ? reader.GetString(2) : string.Empty, reader.GetInt64(1));
                if (!bySequence.TryGetValue(key, out var @event)) continue;

                var tag = wrap(reader.GetValue(0));
                if (@event.Tags is { Count: > 0 } tags && tags.Any(x => x.TagType == registration.TagType && Equals(x.Value, tag)))
                {
                    continue;
                }

                @event.AddTag(new EventTag(registration.TagType, tag));
            }
        }
    }

    /// <summary>
    ///     #1166 (jasperfx#1318): give every event a read returned ALL of its tags, for
    ///     <c>EventQuery.IncludeTags</c> and <c>QueryByTagsAsync(query, includeTags: true)</c>.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>One round trip per page, keyed on the page's own sequences</b>, with a statement per
    ///         registered tag type in it. The daemon's overload above reads a sequence RANGE, which is right for
    ///         a daemon page that is dense; a filtered read is not, and a range over a sparse page would read
    ///         every tag between its first and last event. Run through the session, so it is inside the
    ///         resilience pipeline and, in a writing session, the session's transaction.
    ///     </para>
    ///     <para>
    ///         Every event comes back with a tag list, empty when it carries none: <c>Tags == null</c> means
    ///         "not asked for", and only a read that did not ask leaves it that way. A tag row is matched to its
    ///         event by tenant as well as sequence under conjoined tenancy, as above.
    ///     </para>
    /// </remarks>
    public static async Task HydrateForReadAsync(QuerySession session, EventGraph events,
        IReadOnlyList<IEvent> loaded, CancellationToken token)
    {
        if (loaded.Count == 0) return;

        var collected = new Dictionary<(string Tenant, long Sequence), List<EventTag>>(loaded.Count);
        var conjoined = events.TenancyStyle == TenancyStyle.Conjoined;
        foreach (var @event in loaded)
        {
            collected[(conjoined ? @event.TenantId : string.Empty, @event.Sequence)] = [];
        }

        var registrations = events.TagTypes.ToArray();
        if (registrations.Length > 0)
        {
            // The sequences travel as one JSON array, so a page of any size is one parameter per statement.
            var sequences = "[" + string.Join(",", loaded.Select(x => x.Sequence).Distinct()
                .Select(x => x.ToString(System.Globalization.CultureInfo.InvariantCulture))) + "]";

            await using var batch = new SqlBatch();
            foreach (var registration in registrations)
            {
                var command = new SqlBatchCommand(
                    $"SELECT value, seq_id{(conjoined ? ", tenant_id" : "")} FROM {tableFor(events, registration)} "
                    + "WHERE seq_id IN (SELECT CAST([value] AS bigint) FROM OPENJSON(@seqs)) ORDER BY seq_id;");
                command.Parameters.Add(new SqlParameter("@seqs", SqlDbType.NVarChar, -1) { Value = sequences });
                batch.BatchCommands.Add(command);
            }

            await using var reader = await session.ExecuteReaderAsync(batch, token).ConfigureAwait(false);
            for (var i = 0; i < registrations.Length; i++)
            {
                if (i > 0) await reader.NextResultAsync(token).ConfigureAwait(false);

                var registration = registrations[i];
                var wrap = wrapperFor(registration);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    var key = (conjoined ? reader.GetString(2) : string.Empty, reader.GetInt64(1));
                    if (!collected.TryGetValue(key, out var tags)) continue;

                    var tag = new EventTag(registration.TagType, wrap(reader.GetValue(0)));
                    if (!tags.Contains(tag)) tags.Add(tag);
                }
            }
        }

        foreach (var @event in loaded)
        {
            @event.ReplaceTags(collected[(conjoined ? @event.TenantId : string.Empty, @event.Sequence)]);
        }
    }

    private static string tableFor(EventGraph events, ITagTypeRegistration registration)
        => Polecat.Internal.SqlEscaping.QualifiedName(events.DatabaseSchemaName, EventGraph.TagTableNameFor(registration));

    // The stored simple value back into the tag type the projection slices by
    private static Func<object, object> wrapperFor(ITagTypeRegistration registration)
        => _wrappers.GetOrAdd(registration.TagType, static (tagType, simpleType) =>
        {
            if (tagType == simpleType) return value => Polecat.Events.Dcb.TagValueSql.FromDatabase(value, simpleType);

            // #1239: the shared codec's wrapper rule, so a BookingDay(DateOnly) tag reads back too
            if (TagValueCodec.TryResolveWrapper(tagType, out var info))
            {
                return value => StrongTypedIdResolver.Wrap(info, Convert.ChangeType(
                    Polecat.Events.Dcb.TagValueSql.FromDatabase(value, info.SimpleType), info.SimpleType,
                    System.Globalization.CultureInfo.InvariantCulture));
            }

            throw new InvalidOperationException(
                $"Polecat can't read tags of type {tagType.FullNameInCode()} back for an async projection: it is not "
                + $"{simpleType.FullNameInCode()} or a strong-typed identifier wrapping one.");
        }, registration.SimpleType);
}
