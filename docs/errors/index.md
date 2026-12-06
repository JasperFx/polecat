# Error Reference <Badge type="tip" text="6.0" />

These pages explain the exceptions Polecat itself throws, and what to do about each one.

Each of these exceptions points at its page in two places:

- `Exception.HelpLink`
- the last line of its message, `See https://polecat.jasperfx.net/errors/...`

So the link survives into a log line or a dead letter.

| Exception | Namespace |
| --- | --- |
| [SessionTransactionUnusableException](./session-transaction-unusable-exception) | `Polecat.Exceptions` |
| [SnapshotWithoutStreamException](./snapshot-without-stream-exception) | `Polecat.Exceptions` |
| [InvalidTenantForDatabaseException](./invalid-tenant-for-database-exception) | `Polecat.Exceptions` |
| [KeyTooLongException](./key-too-long-exception) | `Polecat.Exceptions` |
| [NativeJsonNumberException](./native-json-number-exception) | `Polecat.Exceptions` |
| [StringIdOutsideCodePageException](./string-id-outside-code-page-exception) | `Polecat.Exceptions` |
| [TenantIdOutsideCodePageException](./tenant-id-outside-code-page-exception) | `Polecat.Exceptions` |
| [ColumnValueOutsideCodePageException](./column-value-outside-code-page-exception) | `Polecat.Exceptions` |

## Exceptions shared with Marten and Fisher

Polecat also throws exceptions from JasperFx and JasperFx.Events, the libraries it shares with Marten and Fisher. Those
have one page each for all three stores, in the [shared error reference](https://shared-libs.jasperfx.net/errors/):

- [ConcurrencyException](https://shared-libs.jasperfx.net/errors/concurrency-exception)
- [StreamLockedException](https://shared-libs.jasperfx.net/errors/stream-locked-exception)
- [EventStreamUnexpectedMaxEventIdException](https://shared-libs.jasperfx.net/errors/event-stream-unexpected-max-event-id-exception)
- [DcbConcurrencyException](https://shared-libs.jasperfx.net/errors/dcb-concurrency-exception)
- [ExistingStreamIdCollisionException](https://shared-libs.jasperfx.net/errors/existing-stream-id-collision-exception)
- [NonExistentStreamException](https://shared-libs.jasperfx.net/errors/non-existent-stream-exception)
- [ArchivedStreamException](https://shared-libs.jasperfx.net/errors/archived-stream-exception)
- [UnknownTenantIdException](https://shared-libs.jasperfx.net/errors/unknown-tenant-id-exception)
- [DisabledTenantException](https://shared-libs.jasperfx.net/errors/disabled-tenant-exception)
- [InvalidProjectionException](https://shared-libs.jasperfx.net/errors/invalid-projection-exception)
- [ApplyEventException](https://shared-libs.jasperfx.net/errors/apply-event-exception)
- [ProgressionProgressOutOfOrderException](https://shared-libs.jasperfx.net/errors/progression-progress-out-of-order-exception)
- [UnknownEventTypeException](https://shared-libs.jasperfx.net/errors/unknown-event-type-exception)
- [EventDeserializationFailureException](https://shared-libs.jasperfx.net/errors/event-deserialization-failure-exception)

The `JFXEVT` build diagnostics from the event source generator Polecat bundles are listed on the shared
[Build Diagnostics](https://shared-libs.jasperfx.net/codegen/diagnostics) page.
