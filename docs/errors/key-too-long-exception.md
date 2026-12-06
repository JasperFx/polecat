# KeyTooLongException

`Polecat.Exceptions.KeyTooLongException` in the `Polecat` package.

SQL Server refused a write because the row's key is longer than an index can hold (Msg 1946): 900 bytes in a clustered
key, 1,700 in a nonclustered one. With `StoreOptions.Advanced.UseUnicodeKeys` every character of a key column takes two
bytes, so some keys are declared wider than the limit, and a row is refused only when its own key passes it.
`TenantId` and `Id` say which write it was, when Polecat could tell. The `InnerException` is SQL Server's error.

## What to do

- Keep the string columns of one key, such as a tenant id and a string id, under 450 characters together.
- Use shorter ids, or a Guid id, for documents and streams whose natural keys can be long.

<AiSkillCallout covers="Polecat.Exceptions.KeyTooLongException" />
