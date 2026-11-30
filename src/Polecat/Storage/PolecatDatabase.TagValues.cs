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
    ///         <b>A <c>Guid</c> tag is ordered by its canonical string</b> (lowercase, hyphenated), the form
    ///         <see cref="TagValueStringifier" /> gives and <c>EventQuery.TagValues</c> takes back, because SQL
    ///         Server orders <c>uniqueidentifier</c> by a byte order no reader would recognise and a keyset has to
    ///         page in the order it lists. That order is computed, so a Guid tag's page sorts the type's values
    ///         rather than seeking. A numeric tag orders as a number.
    ///     </para>
    ///     <para>
    ///         <b><c>Prefix</c> is matched case-insensitively</b>, whatever the database's collation, so a pasted
    ///         Guid in upper case still finds its value. <b>The tenant</b> narrows only under conjoined tenancy;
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

                await using var conn = new SqlConnection(database._connectionString);
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await using var cmd = conn.CreateCommand();
                database.writeTagValuesCommand(cmd, registration, query);

                var values = new List<TagValueSummary>(Math.Min(query.PageSize, 1000) + 1);
                await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    values.Add(new TagValueSummary(
                        TagValueStringifier.Stringify(reader.GetValue(0)),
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
        var isGuid = simple == typeof(Guid);

        // What the page is ordered and keyed by: the column itself, except for a Guid (see the remarks)
        var key = isGuid ? "LOWER(CONVERT(char(36), t.value))" : "t.value";

        var conditions = new List<string> { "e.is_archived = 0" };

        if (_events.TenancyStyle == TenancyStyle.Conjoined && query.TenantId != null)
        {
            conditions.Add("t.tenant_id = @tenant");
            cmd.Parameters.AddKey("@tenant", query.TenantId, _events.UnicodeKeys);
        }

        if (query.After != null)
        {
            if (isString || isGuid)
            {
                conditions.Add($"{key} > @after");
                cmd.Parameters.Add(isString ? stringParameter("@after", query.After) : stringParameter("@after", query.After.ToLowerInvariant()));
            }
            else
            {
                // A numeric tag pages as a number. An After that is not one is a position nothing follows.
                conditions.Add($"t.value > TRY_CONVERT({EventTagTableType(registration)}, @after)");
                cmd.Parameters.Add(new SqlParameter("@after", SqlDbType.NVarChar, 4000) { Value = query.After });
            }
        }

        if (!string.IsNullOrEmpty(query.Prefix))
        {
            var text = isString ? "t.value" : isGuid ? key : "CONVERT(nvarchar(40), t.value)";
            conditions.Add($"UPPER({text}) LIKE @prefix ESCAPE '\\'");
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
                           ORDER BY {(isGuid ? "LOWER(CONVERT(char(36), t.value))" : "t.value")};
                           """;

        SqlParameter stringParameter(string name, string value) => _events.UnicodeKeys
            ? new SqlParameter(name, SqlDbType.NVarChar, 4000) { Value = value }
            : new SqlParameter(name, SqlDbType.VarChar, 8000) { Value = value };
    }

    private string EventTagTableType(ITagTypeRegistration registration)
        => Polecat.Events.Schema.EventTagTable.SqlServerTypeFor(registration.SimpleType, _events.UnicodeKeys);

    private static string EscapeLike(string value)
        => value.Replace("\\", "\\\\").Replace("%", "\\%").Replace("_", "\\_").Replace("[", "\\[");
}
