# Resiliency Policies

Polecat executes every database command through a [Polly](https://github.com/App-vNext/Polly)
resilience pipeline on `StoreOptions.ResiliencePipeline`, which you can replace or extend.

## Default behaviour: nothing is retried

::: warning
**Polecat's default pipeline adds no strategy at all.** It does not retry deadlocks, lock timeouts,
or anything else. This page previously claimed the opposite — that Polecat "retries on transient SQL
Server errors (deadlocks, timeouts, connection failures) with an exponential backoff strategy" — and
that was wrong in the most unhelpful direction, because it implied a retry was already in place and
had been thought through.
:::

Two separate things are easy to conflate here:

| | what retries it | which errors |
|---|---|---|
| **Connection open** | Microsoft.Data.SqlClient's own `SqlConnection.RetryLogicProvider` | SqlClient's transient baseline, **minus 1205 and 1222** |
| **Command execution** | nothing, by default | — |

The connection-open list excludes the deadlock victim (1205) and lock request timeout (1222)
deliberately: neither can happen while a connection opens. Nor are they the same failure once one is
open. A deadlock rolls the transaction back, so nothing worth calling a retry is possible at the
command level — it would have to be a replay of the whole unit of work. A lock timeout aborts the
statement and leaves the transaction open. Either way, on the exclusive append paths you get a
`StreamLockedException` and retry at the application layer, e.g. with a Wolverine
`OnException<StreamLockedException>().RetryWithCooldown(...)` policy. If a strategy on this pipeline
retries the deadlock first, you get `SessionTransactionUnusableException` instead, because the replay
is refused. `PolecatRetryPredicates.IsUnsafeToReplay` tells a strategy not to, so compose it in, handle
that exception too, or leave 1205 out of the strategy.

## Before you add a retry

::: danger A retry here replays one command, not the code that computed it
The pipeline wraps each command, not the unit of work. By the time it sees a failure, your application
code has already read, decided, and handed the session a set of operations. A retry re-issues **the
command that failed**. It does not re-run the method that produced it, so it cannot recompute anything
against fresh data, and it does not re-run the commands before it in the same transaction.

For most failures that is fine. For a **snapshot update conflict it is a silent lost update**, because
such a conflict means precisely that the snapshot those operations were derived from is no longer a
valid basis for them. The replay opens a fresh snapshot in which the conflict no longer exists, and
the second write lands over the first.

This is not hypothetical: it is [marten#5528](https://github.com/JasperFx/marten/issues/5528), where
a `Serializable` session lost a committed write exactly this way.
:::

Both preconditions are reachable in Polecat — `SessionOptions.IsolationLevel` is public and sets the
level of every transaction a document session runs ([see below](#what-the-isolation-level-covers)), and
the hooks below invite the retry — so the rule is:

| error | meaning | what happens to the transaction | safe to replay? |
|---|---|---|---|
| **3960** | snapshot isolation update conflict | rolled back | **never** — only the application can resolve it, by re-reading and recomputing |
| **1205** | deadlock victim | rolled back | **never inside a transaction**, at any level: the work before this command is gone, and replaying the command cannot bring it back. Outside one (a plain read), yes at `ReadCommitted`; **no** under `Snapshot` / `Serializable` |
| **1222** | lock request timeout | **stays open**, only the statement is aborted | yes at `ReadCommitted`; **no** under `Snapshot` / `Serializable`, where it replays stale-snapshot work |
| *no number* | connection pool timeout, raised as a plain `InvalidOperationException` | there isn't one: no connection was obtained, so nothing ran | yes at every level, [but think about it first](#connection-pool-timeouts) |

`PolecatRetryPredicates` encodes that table so you do not have to carry the numbers. An error number
cannot tell the two rows of 1205 apart, so at `ReadCommitted` the predicate answers "safe" for a
deadlock and the protection sits below it, as described next. That costs one attempt: the replay is
refused, the predicate answers "unsafe" for the refusal, and the retry stops there.

### Connection pool timeouts

When every pooled connection is in use and `Connect Timeout` runs out, SqlClient raises a plain
`InvalidOperationException` with no `SqlException` or `TimeoutException` inside it. A strategy that
handles only `SqlException` will not retry it, and the connection-open retry in the table at the top of
this page does not see it either.

A retry is safe, because nothing ran. It may still not be what you want: every attempt has already
waited out the whole `Connect Timeout`, 15 seconds by default, and a pool timeout means the application
is out of capacity, which a retry adds to rather than relieves. If you do retry one, keep the attempts
few and the delay long.

The async daemon handles it on its own pipeline, described [below](#the-async-daemon-s-pipeline). A
projection that hits a pool timeout never dead-letters or parks the event. The daemon builds the batch
again a few times, and if the pool is still dry, the shard pauses with `ShardFailure.IsTransient` set, so
a supervisor knows it is worth restarting. A restart picks up from the shard's persisted progress without
losing anything. If nothing in your application supervises the daemon, the shard stays paused until
something restarts it, as it does after any other failure. Wolverine's managed subscription distribution
is one such supervisor.

```cs
using Polecat.Resilience;

opts.ExtendPolly(builder =>
{
    builder.AddRetry(new RetryStrategyOptions
    {
        MaxRetryAttempts = 3,
        BackoffType = DelayBackoffType.Exponential,
        Delay = TimeSpan.FromMilliseconds(200),

        // The important line. Without it, a 3960 is replayed and a committed write is lost.
        ShouldHandle = args => ValueTask.FromResult(
            args.Outcome.Exception is not null
            && !PolecatRetryPredicates.IsUnsafeToReplay(args.Outcome.Exception))
    });
});
```

Pass the isolation level your sessions use if it is not `ReadCommitted` — it is a per-session
setting, so the predicate cannot read it for you:

```cs
ShouldHandle = args => ValueTask.FromResult(
    args.Outcome.Exception is not null
    && !PolecatRetryPredicates.IsUnsafeToReplay(
        args.Outcome.Exception, IsolationLevel.Snapshot))
```

Polecat does **not** override a strategy you configured. A store that quietly refused to honour an
explicit policy would be a worse surprise than the one it prevents, so the predicate is yours to
compose.

The predicate knows when a failure ended the transaction its command was in, so a strategy that asks
stops at the failure itself, at any isolation level, and the caller sees what happened.

The one thing Polecat will not do is run a command outside a transaction the session believes it is
inside. A strategy that retries a command whose transaction has gone without asking the predicate
has the replay refused with `SessionTransactionUnusableException`, which carries
the original failure as its `InnerException`. Without that refusal the replay would autocommit: every
later statement in the save would be durable, and the commit would then report that the save failed.

## When SQL Server ends the transaction

A deadlock (1205), a snapshot update conflict (3960) and a handful of rarer errors roll the transaction
back on the server while the connection stays open. What happens next depends on what the session was
relying on that transaction for:

| the transaction was... | what is gone with it | what the session does |
|---|---|---|
| holding an exclusive lock (`FetchForExclusiveWriting`, `AppendExclusive`, natural-key exclusive fetches) | the lock the caller made decisions under | **finished** |
| any transaction of a session at another isolation level, such as `Snapshot` or `Serializable` | the view of the data the caller read | **finished** |
| only the failed save's own, in a `ReadCommitted` session | nothing the caller has seen | keeps working: that save failed atomically, nothing is durable, and the next save begins a clean transaction with the work still pending |

A finished session refuses everything from then on, reads included, with
`SessionTransactionUnusableException`, and writes nothing. Dispose it, open a new session and redo the
work from its inputs. Under Wolverine a message retry does exactly that.

A lock timeout (1222) is not on this list. The statement failed, the transaction and every lock it holds
are still there, and the session carries on.

### Concurrent saves of many new documents

Storing a document that does not exist yet locks the gap its id falls into, up to the next id in the
table, until the save commits. Two sessions that each save a batch of new documents with neighbouring
ids, such as `"{traceId}:{spanId}"`, used to deadlock routinely, because each wrote its batch in the
order it was queued and so took those gaps in a different order from the other.

Polecat now sends the writes in each run of consecutive writes to one table in id order, so concurrent
saves take their locks in the same order (polecat#1172). It leaves a table alone when queue order can
matter, which is when the table has a unique index or a foreign key to itself. It never moves a write
past a write to another table or past any other operation, and writes to the same id keep the order they
were queued in. The unit of work, and so `IChangeSet` and every listener, still sees the queued order.

That makes these deadlocks far less frequent (in Polecat's own measurement, from most such saves to a
few percent of them), but it cannot rule them out. While a save runs, another session's uncommitted
insert can become the next id after one of its keys, so the order the locks are taken in can still differ.
Treat 1205 on these saves as retryable, as a Wolverine message retry already does.

## When a failed save rolls the transaction back

A save that fails on the client, with a `ConcurrencyException`, a cancelled token or an exception from a
listener, rolls its transaction back itself. If the caller was relying on that transaction, what it was
relying on has gone just as surely, so the session stops writing rather than carry on without it:

| the transaction was... | what the session does |
|---|---|
| holding an exclusive lock, in a `ReadCommitted` session | **refuses to write**, and goes on reading |
| any transaction of a session at another isolation level | **finished**: it refuses reads as well |
| only the failed save's own, in a `ReadCommitted` session | keeps working: the next save begins a clean transaction with the work still pending |

Refused means `SessionTransactionUnusableException`, carrying the original failure as its
`InnerException`, from `SaveChangesAsync`, `FetchForExclusiveWriting` and `AppendExclusive`. Taking the lock
again on the same session is refused too, because the work queued under the first lock is still pending and
a second lock would cover it falsely. `EjectAllPendingChanges` does not lift the refusal either: whatever the
caller stores next was decided under the same lock.

Reads go on working in the first case because a `ReadCommitted` read runs outside any transaction and reports
what is there, which is true whatever the session has lost. At any other level the next read would begin a new
transaction, and with it a different view of the data from the one the caller has been reading.

Recovery is the same as for a finished session: dispose it, open a new one and redo the work from its inputs.

## What the isolation level covers

`SessionOptions.IsolationLevel` applies to every document session, however it was opened, and to every
transaction that session runs, not just the first. At anything but `ReadCommitted` the session also
runs its reads inside a transaction, beginning one with the first command and the next one with the
first command after each commit, so a read and the save that follows it are one transaction. That
transaction stays open between commands, so keep these sessions short.

A **query session** never opens a transaction, so the option does nothing there: each read takes its own
connection and runs in autocommit at `ReadCommitted`. For several reads against one snapshot, use a
document session at that level.

### Document writes at `Snapshot`

In a `Snapshot` session, `Store` and `Update` on a document with no concurrency check raise a snapshot
update conflict (3960) over a concurrent write, as event appends and your own queued SQL do. So does
`Store` over a row inserted or deleted since the session's snapshot. Two sessions truly racing to write
the same new id can get a duplicate key (2627) instead, as a plain `INSERT` would. Either way nothing is
overwritten, and the save fails. A document using numeric revisions counts as having no check when its
revision is 0, because that asks for the next revision and has nothing to fail.

At every other level those writes are `MERGE ... WITH (HOLDLOCK)`, which is what makes concurrent first
writes of one id safe. SQL Server raises no conflict for a statement carrying that hint, so a `Snapshot`
session uses `UPDLOCK` for them instead.

The rest of what a `Snapshot` session writes reads the current row, and so reports differently:

| write | what it reports over a concurrent write |
|---|---|
| a document using [optimistic concurrency](/documents/storage) | `ConcurrencyException` from the version check, because that check has to see the current row |
| a document using numeric revisions, with an explicit revision | `ConcurrencyException`, the same way |
| `Insert` | `DocumentAlreadyExistsException` |

::: warning These `Snapshot` writes still overwrite
Documents written by an inline projection do not raise 3960, and a concurrent write to the same row is
silently replaced. An append to the same stream raises 3960 first, so this only reaches a document that
other streams or writers also change.

Flat table projections also keep `HOLDLOCK`, but lose nothing by it: each statement is computed by SQL
from the current row, so `Increment` on a concurrently changed row gives the right total.
:::

## Custom Polly configuration

### Replace the default pipeline

```cs
opts.ConfigurePolly(builder =>
{
    builder.AddRetry(new RetryStrategyOptions
    {
        MaxRetryAttempts = 5,
        BackoffType = DelayBackoffType.Exponential,
        Delay = TimeSpan.FromMilliseconds(200),
        ShouldHandle = args => ValueTask.FromResult(
            args.Outcome.Exception is not null
            && !PolecatRetryPredicates.IsUnsafeToReplay(args.Outcome.Exception))
    });
});
```

### Extend the default pipeline

The defaults are applied first, then your additions — which, since the defaults are empty, means your
additions are the whole pipeline.

```cs
opts.ExtendPolly(builder =>
{
    builder.AddTimeout(TimeSpan.FromSeconds(30));
});
```

## The async daemon's pipeline

The async daemon builds each projection batch through a pipeline of its own, set with
`ConfigureDaemonPolly()` ([JasperFx 3.11](https://shared-libs.jasperfx.net/migration-guide#key-changes-in-3-11-0)).
When a build fails for a transient reason, like a connection pool timeout during a load spike, a deadlock
or a dropped connection, the daemon builds the batch again. That holds under every `ApplyErrors` setting, and
whether one slice failed or several. A failure in your projection's own code is never handed to this
pipeline. It parks, pauses or skips as `ApplyErrors` says.

By default the batch is built again up to 3 times, after 100ms and then doubling, with jitter. When that runs
out, the shard pauses with `ShardFailure.IsTransient` true.

Building a batch again is safe in a way that replaying a command is not. Nothing has been written when the
build fails, and the batch is sliced again from the same events. It's a separate pipeline because the
commands a build runs already go through `StoreOptions.ResiliencePipeline`, and a retry on both would
multiply. See [Transient failures](https://shared-libs.jasperfx.net/events/parked-identities#transient-failures) in
the JasperFx documentation for what counts as transient, and how this fits with parking, pausing and skipping.

```cs
// More patience for a load spike
opts.ConfigureDaemonPolly(builder =>
{
    builder.AddRetry(new RetryStrategyOptions
    {
        MaxRetryAttempts = 5,
        BackoffType = DelayBackoffType.Exponential,
        Delay = TimeSpan.FromMilliseconds(500)
    });
});

// Or pause the shard on the first transient failure, as Polecat 6.0.0-alpha.8 and earlier did
opts.ConfigureDaemonPolly(_ => { });
```

To keep the default and add to it, start the builder with `AddPolecatDaemonDefaults()`. It retries a SQL Server
error on the transient list (a deadlock, a lock timeout, a command timeout, a dropped connection, an Azure SQL
throttle or failover), SqlClient's connection pool timeout, a `TimeoutException` or a dropped socket, up to 3 times,
so a batch is built at most 4 times. Polly runs the strategies in the order you add them, so a strategy added before
it wraps Polecat's retries and one added after it runs inside each attempt. This one waits out a longer outage:

<!-- snippet: sample_configure_daemon_polly_from_the_default -->
<a id='snippet-sample_configure_daemon_polly_from_the_default'></a>
```cs
// Keep Polecat's default retries, and when they run out, wait 5 seconds
// and run them once more before the shard pauses
opts.ConfigureDaemonPolly(builder => builder
    .AddRetry(new RetryStrategyOptions
    {
        MaxRetryAttempts = 1,
        Delay = TimeSpan.FromSeconds(5)
    })
    .AddPolecatDaemonDefaults());
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/Resilience/daemon_pipeline_defaults.cs#L68-L80' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_configure_daemon_polly_from_the_default' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Don't add Polly's `AddTimeout()` to this pipeline. A timed-out attempt throws Polly's `TimeoutRejectedException`,
which isn't a `TimeoutException`, so JasperFx doesn't count it as transient.

## Circuit breaker

A circuit breaker has none of the replay hazard above — it fails fast rather than re-issuing work:

```cs
opts.ExtendPolly(builder =>
{
    builder.AddCircuitBreaker(new CircuitBreakerStrategyOptions
    {
        FailureRatio = 0.5,
        MinimumThroughput = 10,
        SamplingDuration = TimeSpan.FromSeconds(30),
        BreakDuration = TimeSpan.FromSeconds(15)
    });
});
```
