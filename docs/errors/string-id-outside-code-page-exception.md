# StringIdOutsideCodePageException

`Polecat.Exceptions.StringIdOutsideCodePageException` in the `Polecat` package.

A string document id or stream key can't be stored in its `varchar` column, because the column's code page can't
represent it. SQL Server would keep a different value with no error: under the default collation `東京` and `大阪` are
both `??`, so two different ids would become one row, and the second write would overwrite the first.

## What to do

- Use ids within the column's code page.
- Or use Guid ids, and for streams `StreamIdentity.AsGuid`.
- Or store keys as Unicode with `StoreOptions.Advanced.UseUnicodeKeys`, keeping in mind that each character then takes
  two bytes of the [key length limit](./key-too-long-exception).

## Related

- [TenantIdOutsideCodePageException](./tenant-id-outside-code-page-exception)
- [ColumnValueOutsideCodePageException](./column-value-outside-code-page-exception)

<AiSkillCallout covers="Polecat.Exceptions.StringIdOutsideCodePageException" />
