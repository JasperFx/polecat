# ColumnValueOutsideCodePageException

`Polecat.Exceptions.ColumnValueOutsideCodePageException` in the `Polecat` package.

Polecat refused to write a value its `varchar` column can't hold: an event's `correlation_id` or `dotnet_type`, a
string DCB tag value, or a document subclass alias in `doc_type`. SQL Server would keep something else with no error,
and what that costs depends on the column:

- `correlation_id` just loses its text.
- A tag value that becomes `??` is the same value as every other such tag, so a tag query finds events it shouldn't,
  and a DCB boundary conflicts with writes it has nothing to do with.
- A type name that is no longer the type's name can't be read back at all.

`Column` names the column, `Value` is the value as the application gave it, and `CodePage` is the column's code page.

## What to do

- Use a value within the column's code page.
- Or store these columns as Unicode with `StoreOptions.Advanced.UseUnicodeKeys`, which covers the metadata columns and
  string tag values as well as the keys.

## Related

- [StringIdOutsideCodePageException](./string-id-outside-code-page-exception)
- [TenantIdOutsideCodePageException](./tenant-id-outside-code-page-exception)

<AiSkillCallout covers="Polecat.Exceptions.ColumnValueOutsideCodePageException" />
