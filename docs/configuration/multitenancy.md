# Multi-Tenancy

Polecat supports several multi-tenancy strategies for isolating data between tenants — from a single
shared table to a database per tenant. They differ in **where** a tenant's data lives, **how** the
tenant set is managed, and **how** the async projection daemon scales.

This live stream tours multi-tenancy across Marten, Polecat and Wolverine:

@[youtube](u53mAICPCcI)

## Choosing a Tenancy Strategy

| Strategy | Isolation | Tenant set | Best for |
| --- | --- | --- | --- |
| [Single tenant](#single-tenant-default) | None (shared tables) | n/a | Single-tenant apps |
| [Conjoined](#conjoined-tenancy) | `tenant_id` column, shared tables | Open (any id) | Many tenants, shared schema, simplest ops |
| [Separate database (static)](#separate-database-tenancy) | One database per tenant | Fixed at startup (`AddTenant`) | Strong isolation, known tenant list |
| [Master-table (dynamic)](#dynamic-tenant-management-master-table-tenancy) | One database per tenant | Managed at runtime via a control table | Strong isolation + add/remove/enable/disable tenants without a restart |
| [Per-tenant event partitioning](/events/multitenancy#per-tenant-event-partitioning) | Conjoined + per-tenant event sequence | Open (any id) | Very large multi-tenant **event** stores needing bounded, isolated per-tenant projection rebuilds |

Conjoined and the two separate-database strategies are mutually exclusive choices for **where data
lives**. Per-tenant event partitioning is an **opt-in optimization layered on conjoined event
tenancy** — see [Per-Tenant Event Partitioning](/events/multitenancy#per-tenant-event-partitioning).
For event-store specifics (tenanted streams, the default tenant), see
[Event Multi-Tenancy](/events/multitenancy).

## Tenancy Styles

### Single Tenant (Default)

All data lives in one set of tables with no tenant isolation:

```cs
var store = DocumentStore.For(opts =>
{
    opts.Connection("...");
    // This is the default -- no tenant isolation
});
```

### Conjoined Tenancy

All tenants share the same database and tables, but data is isolated by a `tenant_id` column:

```cs
var store = DocumentStore.For(opts =>
{
    opts.Connection("...");

    // Enable conjoined tenancy for events
    opts.Events.TenancyStyle = TenancyStyle.Conjoined;
});
```

Document tenancy can also be declared on its own, per type or store-wide, without making the event
store conjoined — see [Multi-Tenanted Documents](/documents/multi-tenancy). `Events.TenancyStyle` is
the fallback for any type that does not declare one.

With conjoined tenancy:

- All document tables get a `tenant_id` column
- Document primary keys become composite: `(tenant_id, id)`
- All queries automatically filter by the session's tenant ID
- Event streams are isolated per tenant

Specify the tenant when creating a session:

```cs
await using var session = store.LightweightSession(new SessionOptions
{
    TenantId = "tenant-abc"
});
```

See [Multi-Tenanted Documents](/documents/multi-tenancy) and [Event Multi-Tenancy](/events/multitenancy) for more details.

### Separate Database Tenancy

Each tenant gets their own isolated SQL Server database:

```cs
var store = DocumentStore.For(opts =>
{
    opts.MultiTenantedDatabases(databases =>
    {
        databases.AddTenant("tenant-a", "Server=localhost;Database=tenant_a;...");
        databases.AddTenant("tenant-b", "Server=localhost;Database=tenant_b;...");
    });
});
```

With separate database tenancy:

- Each tenant has completely isolated data
- Schema management runs independently per database — `ApplyAllDatabaseChangesOnStartup()` migrates
  every tenant database, not just the one behind `StoreOptions.ConnectionString`
- Sessions automatically route to the correct database based on tenant ID
- A session stays on that one database. `session.ForTenant("other")` throws
  `InvalidTenantForDatabaseException` if that tenant is in a different database, because a session's work
  commits in one transaction on one connection. Open a separate session for it. Two tenants that really
  are in the same database (same server and catalog) can still share a save
- The async daemon runs independently per tenant database: `AddAsyncDaemon(...)` runs one daemon
  per tenant database, each tracking its own high-water mark, projection progress and dead letters
- With `MultiTenantedMasterTable()`, the daemon re-reads the master table on every leadership cycle. It
  starts agents for a tenant added while the host runs, and stops them for one that was disabled or removed

### No default tenant is required

Calling `MultiTenantedDatabases()` (or `MultiTenantedMasterTable()`) sets
`StoreOptions.DefaultTenantUsageEnabled` to `false`. Every tenant has its own database, so there is
no database the default tenant could coherently mean — and you should **not** register a
placeholder `*DEFAULT*` tenant to satisfy startup.

You also do not need to set `StoreOptions.ConnectionString`. A configured tenancy already names
every database the store will touch, so it supplies the store's own connection string: the first
registered tenant for `MultiTenantedDatabases()`, the control-plane database for
`MultiTenantedMasterTable()`. Nominating one of the tenant databases at the top level is not
required and makes that tenant's database quietly special.

```cs
var store = DocumentStore.For(opts =>
{
    // No opts.ConnectionString, and no "*DEFAULT*" tenant.
    opts.MultiTenantedDatabases(databases =>
    {
        databases.AddTenant("tenant-a", "Server=localhost;Database=tenant_a;...");
        databases.AddTenant("tenant-b", "Server=localhost;Database=tenant_b;...");
    });

    opts.Projections.Add<MyProjection>(ProjectionLifecycle.Async);
});
```

With the default tenant disabled, opening a session or building a projection daemon without a
tenant throws `DefaultTenantUsageDisabledException` rather than quietly landing on whichever
database happens to back `StoreOptions.ConnectionString`:

```cs
// throws DefaultTenantUsageDisabledException
await using var session = store.LightweightSession();

// correct — always name the tenant
await using var session = store.LightweightSession(new SessionOptions { TenantId = "tenant-a" });
```

Infrastructure that has already resolved a database — the async daemon, for instance — opts out
with `SessionOptions.AllowAnyTenant`, which `SessionOptions.ForDatabase(database)` sets for you.
You can also re-enable the default tenant explicitly if your application genuinely wants it:

```cs
opts.MultiTenantedDatabases(databases => { /* ... */ });
opts.DefaultTenantUsageEnabled = true; // opt back in, after configuring the tenancy
```

This mirrors Marten's `StoreOptions.Advanced.DefaultTenantUsageEnabled`; Polecat has no `Advanced`
sub-object and carries the setting directly on `StoreOptions`.

### How a Multi-Database Store Describes Itself

Two surfaces report the databases behind a store, and they read the same tenancy:

```cs
// Every database, as IEventDatabase
var databases = await ((IEventStore)store).AllDatabases();

// The store-agnostic descriptor monitoring tools and Wolverine read
var usage = await ((IEventStore)store).TryCreateUsage(CancellationToken.None);

usage.Database.Cardinality;   // StaticMultiple for MultiTenantedDatabases,
                              // DynamicMultiple for MultiTenantedMasterTable,
                              // Single otherwise
usage.Database.Databases;     // one DatabaseDescriptor per tenant database, with its TenantIds
usage.Database.MainDatabase;  // set only on a single-database store
```

This matters beyond diagnostics: Wolverine enumerates event-subscription agents from
`usage.Database.Databases`, so a store that reported itself as single-database would advertise agents
for the main database only, and nothing would schedule the tenant databases' async projections.

Three details worth knowing:

* <Badge type="tip" text="6.6" /> Each `DatabaseDescriptor` carries the port from its connection string's data source
  (`localhost,11433` gives `Port = 11433`). Its `ServerKey`, the host plus the port, is what JasperFx's build-slot
  limits and Wolverine's agent placement key on, so two tenant databases on one host but different ports count as
  two servers. `ServerName` stays the data source as written.
* `TryCreateUsage()` never throws while describing databases. A **dynamic** tenancy describes itself by
  reading its master table, so an unreachable control plane reports the right cardinality with an empty
  database list rather than failing the poll.
* `EventStoreUsage.MaxEventSequence` is single-valued, so it is only populated on a single-database
  store. On database-per-tenant it is `null` rather than one arbitrary tenant's number.

### Querying Across All Databases

With a database per tenant there is no session that spans databases, so a query that has to answer for every
tenant has to visit every database. `QueryAcrossAllDatabasesAsync()` opens a query session per database, runs your
query with bounded parallelism, and flattens the results:

```cs
var users = await store.Advanced.QueryAcrossAllDatabasesAsync(
    async (session, ct) => await session.Query<User>()
        .Where(x => x.Age > 30)
        .ToListAsync(ct),
    maxParallelism: 16);

// Or, when the query also needs the database itself (daemon progression, statistics, ...)
var names = await store.Advanced.QueryAcrossAllDatabasesAsync<string>(
    (session, database, ct) => Task.FromResult<IReadOnlyList<string>>([database.Identifier]));
```

The query reads every tenant. For conjoined documents and events, each session reads all the tenants in its
database: LINQ queries, `LoadAsync()` / `LoadManyAsync()`, `LoadJsonAsync()`, `CheckExistsAsync()`, event queries
and `FetchStreamAsync()` alike. An `AnyTenant()` or `TenantIsOneOf()` in your query still applies as written. If two
tenants in one database share a document id, `LoadAsync()` returns one of them; use `LoadManyAsync()` or a query
when that matters. On a single database with conjoined tenancy, this is one query over every tenant.

To read only some tenants, pass their ids at the end. Polecat only visits the databases that hold those tenants,
and each session only reads those tenants' rows, as if your query said `TenantIsOneOf(...)`:

```cs
var users = await store.Advanced.QueryAcrossAllDatabasesAsync(
    async (session, ct) => await session.Query<User>().ToListAsync(ct),
    8, cancellationToken, "tenant1", "tenant7");
```

A tenant id the store does not know throws an `UnknownTenantIdException` before any database is queried. No tenant
ids at all is an empty result.

Two tenants registered against the same database are read in one visit to it. The results are grouped per
database: each database's items stay together. The order of the databases is whatever the tenancy lists for that
call, and for master table tenancy that order can differ from one call to the next.

Each parallel slot holds one connection to a different database, so pick `maxParallelism` with the size of your
connection pools in mind. The first failing database fails the whole call.

### Dynamic Tenant Management (Master Table Tenancy)

`MultiTenantedDatabases` above is **static** — the full tenant list is fixed when the store is
configured. When you need to add, remove, enable, or disable tenants **at runtime** without
restarting the service, use the **master table** strategy. A control-plane table (`pc_tenants`)
maps each `tenant_id` to its connection string, and Polecat reads from it dynamically:

```cs
var store = DocumentStore.For(opts =>
{
    // Default/fallback connection
    opts.Connection("...");

    // The control-plane database that holds the pc_tenants registry
    opts.MultiTenantedMasterTable("Server=localhost;Database=control_plane;...");
});
```

`MultiTenantedMasterTable` returns a `MasterTableTenancy` you can drive from operational code (for
example, a CritterWatch tenant-management handler). The master table is created automatically on
first use:

```cs
var tenancy = (MasterTableTenancy)store.Options.Tenancy!;

// Register a tenant -> connection string mapping at runtime (idempotent upsert)
await tenancy.AddDatabaseRecordAsync("tenant-a", "Server=localhost;Database=tenant_a;...");

// Temporarily take a tenant offline without losing its record...
await tenancy.DisableTenantAsync("tenant-a");
// ...and bring it back
await tenancy.EnableTenantAsync("tenant-a");

// Inspect which tenants are currently disabled
IReadOnlyList<string> disabled = await tenancy.AllDisabledAsync();

// Remove a tenant record entirely (the tenant database itself is left untouched)
await tenancy.DeleteDatabaseRecordAsync("tenant-a");

// Materialize the full set of currently-enabled tenant databases
// (e.g. to apply schema to each)
foreach (var db in await tenancy.BuildDatabasesAsync())
{
    await db.ApplyAllConfiguredChangesToDatabaseAsync();
}
```

Notes:

- The master table is `pc_tenants` (`tenant_id`, `connection_string`, `is_disabled`) and lives in the
  schema you pass to `MultiTenantedMasterTable` (defaults to `StoreOptions.DatabaseSchemaName`).
- `AddDatabaseRecordAsync` records the mapping and re-enables a previously-disabled tenant; it does
  **not** create the tenant database — provision that separately (the connection string must point at
  an existing database).
- An **unknown** tenant raises `UnknownTenantIdException` when a session is opened for it, exactly
  like static separate-database tenancy. A **disabled** tenant raises the more specific
  `JasperFx.MultiTenancy.DisabledTenantException`, whose message says the tenant is registered but
  switched off and that its data is untouched — so an operator who just ran `DisableTenantAsync` does
  not read "Unknown tenant id" about a tenant that is plainly still there. `DisabledTenantException`
  derives from `UnknownTenantIdException`, so an existing `catch (UnknownTenantIdException)` keeps
  catching both.
- All master-table access flows through `StoreOptions.ResiliencePipeline`.
- Disabling or removing a tenant takes effect at once on the node that made the call. Other nodes find out when
  they next read the master table, which the async daemon does on every leadership cycle
  (`DaemonSettings.LeadershipPollingTime`, 5 seconds by default): they stop that tenant's agents, give up its lock
  and refuse new sessions for it. **A node with no daemon doesn't read the table on its own**, so it keeps serving a
  tenant it has already cached until something does, such as `RefreshAsync()` below.
- <Badge type="tip" text="6.3" /> Under `DaemonMode.HotCold`, a disabled or removed tenant has only its own projection
  daemon stopped, and a tenant enabled again gets a new daemon over its database. Every other tenant's daemon keeps
  running throughout. Before 6.3 the coordinator stopped every tenant's daemon for a leadership cycle whenever one
  tenant's database left.

This is the Polecat (SQL Server) equivalent of Marten's `MultiTenantedDatabasesViaMasterTable` /
`MasterTableTenancy`.

### Store-Agnostic Runtime Tenant Management <Badge type="tip" text="5.8" /> {#store-agnostic-runtime-tenant-management}

The `MasterTableTenancy` methods above are Polecat-specific. `MasterTableTenancy` also implements
`JasperFx.MultiTenancy.IDynamicTenantSource<string>` — the same store-agnostic abstraction Marten's
`MasterTableTenancy` and `ShardedTenancy` implement — so tooling can drive the runtime tenant
lifecycle without taking a dependency on Polecat's concrete tenancy types:

```cs
var source = (IDynamicTenantSource<string>)store.Options.Tenancy!;

// Always DatabaseCardinality.DynamicMultiple -- the tenant list is read from the
// master table and free to change while the store is running
var cardinality = source.Cardinality;

// Add a tenant with a caller-supplied connection string
await source.AddTenantAsync("tenant-a", "Server=localhost;Database=tenant_a;...");

// Resolve a tenant's connection string; throws UnknownTenantIdException for an unknown
// tenant, or DisabledTenantException (which derives from it) for a disabled one
var connectionString = await source.FindAsync("tenant-a");

// Soft delete / restore
await source.DisableTenantAsync("tenant-a");
IReadOnlyList<string> disabled = await source.AllDisabledAsync();
await source.EnableTenantAsync("tenant-a");

// Re-read the master table, dropping cached entries for tenants that have since
// been removed or disabled elsewhere
await source.RefreshAsync();

// The currently active tenants. AllActive() returns tenant ids rather than raw
// connection strings, so credentials never reach an admin dashboard
IReadOnlyList<string> tenantIds = source.AllActive();
IReadOnlyList<Assignment<string>> byTenant = source.AllActiveByTenant();

// Remove the registry record entirely. The tenant database itself is untouched
await source.RemoveTenantAsync("tenant-a");
```

When the store is configured with `MultiTenantedMasterTable()`, `AddPolecat()` also registers the
tenancy in the container as `IDynamicTenantSource<string>`:

```cs
builder.Services.AddPolecat(opts =>
{
    opts.Connection(connectionString);
    opts.MultiTenantedMasterTable(controlPlaneConnectionString);
});

// ...elsewhere
var source = provider.GetServices<IDynamicTenantSource<string>>().Single();
```

This is what makes a Polecat-backed service's **Tenants** tab editable in CritterWatch — add,
disable, enable, and remove all round-trip against SQL Server with no CritterWatch release required.
Consumers resolve the source with `GetServices<IDynamicTenantSource<string>>()` and degrade to a
read-only tenant list when the collection is empty.

::: tip
The registration is deliberately **conditional**: it happens only when the configured tenancy is a
dynamic source. Single-database stores and static `MultiTenantedDatabases()` stores leave
`GetServices<IDynamicTenantSource<string>>()` empty, which is the signal consumers use to fall back
to a read-only tenant list.
:::

#### When the tenancy isn't known at registration

`AddPolecat()` can only see the tenancy when you hand it the configuration directly. Three forms configure
the store later, when it's first built, so Polecat can't tell at registration whether the tenancy will be
dynamic:

- `AddPolecat(Func<IServiceProvider, StoreOptions>)`
- tenancy set through `ConfigurePolecat()`
- an ancillary store, `AddPolecatStore<T>()`

Those opt in with `ExposeDynamicTenantSource()` on the expression they return:

<!-- snippet: sample_polecat_expose_dynamic_tenant_source -->
<a id='snippet-sample_polecat_expose_dynamic_tenant_source'></a>
```cs
services.AddPolecat(sp =>
{
    var opts = new StoreOptions { ConnectionString = connectionString };
    opts.MultiTenantedMasterTable(controlPlaneConnectionString);
    return opts;
})
// Polecat can't see this tenancy until the store is built, so ask for it
.ExposeDynamicTenantSource();
```
<sup><a href='https://github.com/JasperFx/polecat/blob/main/src/Polecat.DocumentDbTests/DependencyInjection/dynamic_tenant_source_registration_tests.cs#L106-L117' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_polecat_expose_dynamic_tenant_source' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

`AddPolecatStore<T>().ExposeDynamicTenantSource()` does the same for an ancillary store. The source is
resolved from the built store, so it's whatever tenancy the configuration ended in. If that turns out not
to be a dynamic one, resolving it throws an `InvalidOperationException` rather than handing consumers a
`null`. Calling it on a store that already exposes its tenancy is harmless and registers it once.

#### Caveats

The auto-assign overload, `Task<string> AddTenantAsync(string tenantId, CancellationToken)`, throws
`NotSupportedException`. Database-per-tenant has no pool for Polecat to assign from, so the caller
must supply a connection string via `AddTenantAsync(tenantId, connectionValue)`. CritterWatch treats
an empty connection string as "auto-assign" and skips sources that throw.

Hard-deleting the physical tenant database is out of scope for this abstraction — SQL Server needs
`ALTER DATABASE ... SET SINGLE_USER WITH ROLLBACK IMMEDIATE` before `DROP DATABASE`, and that is the
consumer's job. Add, disable, enable, and remove all work without it.

## Setting the Tenant ID

The tenant ID is set when opening a session:

```cs
// Via SessionOptions
await using var session = store.LightweightSession(new SessionOptions
{
    TenantId = "my-tenant"
});
```

Whether `"My-Tenant"` and `"my-tenant"` are the same tenant depends on where the id is compared. See
[Tenant Id Casing](https://shared-libs.jasperfx.net/configuration/tenant-id-case) in the JasperFx documentation.

::: warning
If no tenant ID is specified, Polecat uses `"*DEFAULT*"` (`JasperFx.StorageConstants.DefaultTenantId`) as the tenant ID. In conjoined tenancy mode, this means documents and events will be stored with `tenant_id = '*DEFAULT*'`.

Under **separate database** tenancy this fallback is switched off — see
[No default tenant is required](#no-default-tenant-is-required) — and a tenantless session throws
`DefaultTenantUsageDisabledException` instead.
:::

## ITenanted Interface

Documents that implement `ITenanted` will have their `TenantId` property automatically synced from the session:

```cs
public class Order : ITenanted
{
    public Guid Id { get; set; }
    public string TenantId { get; set; } = string.Empty;
    public string Description { get; set; } = string.Empty;
}
```
