# TenantIdOutsideCodePageException

`Polecat.Exceptions.TenantIdOutsideCodePageException` in the `Polecat` package.

A session was opened for a tenant id that the `varchar` `tenant_id` columns can't hold. SQL Server would keep a
different value with no error: under the default collation `東京` and `大阪` are both `??`, so two different tenants
would become one, and each would read and overwrite the other's documents and streams.

## What to do

- Use tenant ids within the column's code page.
- Or store keys as Unicode with `StoreOptions.Advanced.UseUnicodeKeys`.

## Related

- [StringIdOutsideCodePageException](./string-id-outside-code-page-exception)
- [ColumnValueOutsideCodePageException](./column-value-outside-code-page-exception)

<AiSkillCallout covers="Polecat.Exceptions.TenantIdOutsideCodePageException" />
