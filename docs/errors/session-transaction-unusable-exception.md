# SessionTransactionUnusableException

`Polecat.Exceptions.SessionTransactionUnusableException` in the `Polecat` package.

The session can't be used any more, because the transaction it was relying on ended without committing. Nothing further
has been written. The `InnerException`, when there is one, is the original failure.

There are two ways to get here:

- **SQL Server ended the transaction.** A deadlock (1205), a snapshot update conflict (3960) and a few rarer errors roll
  the transaction back on the server while the connection stays open. Anything sent afterwards would run outside it, in
  autocommit, without the locks the transaction held.
- **A failed save rolled it back.** A save that fails on the client, with a `ConcurrencyException` or a cancelled token,
  rolls the transaction back itself.

A session that held nothing that mattered, a `ReadCommitted` session whose transaction belonged to the save that
failed, keeps working. A session that took `FetchForExclusiveWriting`'s or `AppendExclusive`'s lock, or that runs at
`Snapshot` or `Serializable`, decided what to write while it held that lock or that view of the data, and a new
transaction can't put either back.

## What to do

- Dispose the session, open a new one and do the work again from its inputs. Recovery belongs above the session; a
  Wolverine message retry does exactly that.
- Fix whatever the inner exception reports, such as the deadlock or the conflict.

## Related

- [ConcurrencyException](https://shared-libs.jasperfx.net/errors/concurrency-exception)
- [Resiliency Policies](/configuration/retries)

<AiSkillCallout covers="Polecat.Exceptions.SessionTransactionUnusableException" />
