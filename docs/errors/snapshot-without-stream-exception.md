# SnapshotWithoutStreamException

`Polecat.Exceptions.SnapshotWithoutStreamException` in the `Polecat` package.

`FetchForWriting`, `FetchForExclusiveWriting`, `FetchManyForWriting` or `FetchLatest` found the snapshot document of
an aggregate projected with `ProjectionLifecycle.Async`, but not its stream. That happens after
`DeleteAllEventDataAsync()`, which deletes the events and leaves documents in place.

Neither answer Polecat could give is right. There's no stream to append to, and a new stream started under that id
would have the async daemon fold its events onto the old snapshot.

## What to do

- Delete the snapshot document, if the stream is really gone.
- Or restore the stream.
- In tests, clean documents and events together, with `DeleteAllDocumentsAsync()` beside `DeleteAllEventDataAsync()`.

<AiSkillCallout covers="Polecat.Exceptions.SnapshotWithoutStreamException" />
