using System.Data;
using System.Globalization;
using JasperFx.Events.Tags;
using Microsoft.Data.SqlClient;
using Polecat.Internal;

namespace Polecat.Storage;

// jasperfx#1317: one DCB tag type's values, paged by value, for a by-value view of a tag
public partial class PolecatDatabase
{
    /// <summary>
    ///     jasperfx#1317: the values of one registered tag type, in value order, each with how many live events
    ///     carry it and the first and last of their sequences — paged by value with a keyset, so a page is a
    ///     range read of the tag table and never an offset.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <b>A string tag pages along the tag table's primary key</b>, which leads with <c>value</c>: the
    ///         page is an ordered range read from <c>After</c>, grouped as it goes. Each tag row is joined to its
    ///         event so an archived event is left out, as the async daemon leaves it out; a value carried only by
    ///         archived events is not listed.
    ///     </para>
    ///     <para>
    ///         <b>Every tag type pages in SQL Server's own order of the stored value</b> (jasperfx#1323, decision
    ///         4), the order the primary key keeps, so a page is one index range read for every type. For a
    ///         <c>Guid</c> tag that is <c>uniqueidentifier</c> order, which compares the last bytes first and is not
    ///         the order of the strings; a numeric tag orders as a number. <c>After</c> is converted to the
    ///         column's type, and one that cannot be is a position nothing follows.
    ///     </para>
    ///     <para>
    ///         <b><c>Prefix</c> is matched ordinally and case-insensitively</b> against the value's
    ///         canonical string, whatever the database's collation, so a pasted Guid in upper case still finds its
    ///         value. That part is a residual predicate, not a seek. <b>The tenant</b> narrows only under conjoined tenancy;
    ///         under single tenancy every event is the default tenant's and it narrows nothing. A null tenant
    ///         counts every tenant's events together under one row per value.
    ///     </para>
    ///     <para>
    ///         The tag is named by its CLR type's name or its table suffix, in any case. An unknown name is
    ///         refused rather than answered with an empty page, which would read as "no values". A database whose
    ///         event storage does not exist yet holds no tagged events, and lists none.
    ///     </para>
    /// </remarks>
    public async Task<TagValuePage> FetchTagValuesAsync(TagValueQuery query, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        query.AssertIsWellFormed();

        var registration = _events.TagTypes.FirstOrDefault(x =>
                               string.Equals(x.TagType.Name, query.TagName, StringComparison.OrdinalIgnoreCase)
                               || string.Equals(x.TableSuffix, query.TagName, StringComparison.OrdinalIgnoreCase))
                           ?? throw new ArgumentException(
                               $"'{query.TagName}' is not a registered tag type. Registered: "
                               + string.Join(", ", _events.TagTypes.Select(x => $"{x.TagType.Name} ('{x.TableSuffix}')"))
                               + ".", nameof(query));

        try
        {
            return await executeAsync(static async (state, ct) =>
            {
                var (database, registration, query) = state;

                await using var conn = database.Connections.Create();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                database.writeTagValuesCommand(cmd, registration, query);

                var values = new List<TagValueSummary>(Math.Min(query.PageSize, 1000) + 1);
                await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    values.Add(new TagValueSummary(
                        // #1239: a date column reads back as a DateTime, so it goes through the tag's own type
                        TagValueCodec.Format(Polecat.Events.Dcb.TagValueSql.FromDatabase(reader.GetValue(0),
                            registration.SimpleType)),
                        reader.GetInt64(1),
                        reader.GetInt64(2),
                        reader.GetInt64(3)));
                }

                // One row past the page says there is another page, without asking for its size
                if (values.Count <= query.PageSize) return new TagValuePage(values, null);

                values.RemoveAt(values.Count - 1);
                return new TagValuePage(values, values[^1].Value);
            }, (this, registration, query), token).ConfigureAwait(false);
        }
        catch (Exception e) when (MissingStorageDetection.IsMissingStorage(e))
        {
            return TagValuePage.Empty;
        }
    }

    private void writeTagValuesCommand(SqlCommand cmd, ITagTypeRegistration registration, TagValueQuery query)
    {
        var simple = registration.SimpleType;
        var isString = simple == typeof(string);

        var conditions = new List<string> { "e.is_archived = 0" };

        if (_events.TenancyStyle == TenancyStyle.Conjoined && query.TenantId != null)
        {
            conditions.Add("t.tenant_id = @tenant");
            cmd.Parameters.AddKey("@tenant", query.TenantId, _events.UnicodeKeys);
        }

        if (query.After != null)
        {
            if (isString)
            {
                conditions.Add("t.value > @after");
                cmd.Parameters.Add(_events.UnicodeKeys
                    ? new SqlParameter("@after", SqlDbType.NVarChar, 4000) { Value = query.After }
                    : new SqlParameter("@after", SqlDbType.VarChar, 8000) { Value = query.After });
            }
            else
            {
                // In the column's own type and order. An After that does not convert is a position nothing follows.
                // #1239: a date After is the yyyy-MM-dd this listing returned, which style 23 reads under any DATEFORMAT
                conditions.Add(simple == typeof(DateOnly)
                    ? "t.value > TRY_CONVERT(date, @after, 23)"
                    : $"t.value > TRY_CONVERT({EventTagTableType(registration)}, @after)");
                cmd.Parameters.Add(new SqlParameter("@after", SqlDbType.NVarChar, 4000) { Value = query.After });
            }
        }

        if (!string.IsNullOrEmpty(query.Prefix))
        {
            // The canonical string, upper-cased on both sides and compared under a binary collation: ordinal and
            // case-insensitive, whatever the database's collation says about accents or case.
            var text = Polecat.Events.Dcb.TagValueSql.ToNVarChar(simple, "t.value");
            conditions.Add($"UPPER({text}) COLLATE Latin1_General_100_BIN2 LIKE @prefix ESCAPE '\\'");
            cmd.Parameters.Add(new SqlParameter("@prefix", SqlDbType.NVarChar, 4000)
            {
                Value = EscapeLike(query.Prefix.ToUpperInvariant()) + "%"
            });
        }

        cmd.Parameters.Add(new SqlParameter("@take", SqlDbType.Int) { Value = query.PageSize + 1 });

        cmd.CommandText = $"""
                           SELECT TOP (@take) t.value, COUNT_BIG(*), MIN(t.seq_id), MAX(t.seq_id)
                           FROM {_events.TagTableName(registration)} t
                           INNER JOIN {_events.EventsTableName} e ON {_events.TagToEventJoin("t", "e")}
                           WHERE {string.Join(" AND ", conditions)}
                           GROUP BY t.value
                           ORDER BY t.value;
                           """;
    }

    private string EventTagTableType(ITagTypeRegistration registration)
        => Polecat.Events.Schema.EventTagTable.SqlServerTypeFor(registration.SimpleType, _events.UnicodeKeys);

    private static string EscapeLike(string value)
        => value.Replace("\\", "\\\\").Replace("%", "\\%").Replace("_", "\\_").Replace("[", "\\[");
}
