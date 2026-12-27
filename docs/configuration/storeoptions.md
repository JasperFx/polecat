# Configuring Document Storage

The `StoreOptions` class is the central configuration object for Polecat. It controls connection settings, schema management, serialization, and more.

The `AddJasperFx()` options that Polecat shares with the rest of the Critter Stack, including per-environment profiles, are covered by [JasperFxOptions](https://shared-libs.jasperfx.net/configuration/jasperfx-options) in the shared JasperFx documentation.

## Connection String

```cs
var store = DocumentStore.For(opts =>
{
    opts.Connection("Server=localhost;Database=myapp;User Id=sa;Password=YourStrong!Password;TrustServerCertificate=True");
});
```

### Connection from the container (Aspire `AddSqlServerClient`)

Aspire's `AddSqlServerClient("db")` registers a `SqlConnection` in DI. Have the store take its connection
string from it instead of repeating the string:

```cs
builder.AddSqlServerClient("db");

builder.Services.AddPolecat(opts => { /* no connection string */ })
    .UseSqlConnectionFromServices();   // UseSqlConnectionFromServices("key") for AddKeyedSqlServerClient
```

The connection is resolved in a scope when the store is built, only read and never opened.
`opts.Connection(SqlConnection)` does the same by hand. Microsoft.Data.SqlClient has no public
`DbDataSource`, so the connection string is what is shared; Polecat opens its own pooled connections from it.

Only the connection's `ConnectionString` is kept, so it has to be able to log in by itself. Both entry points
throw an `ArgumentException` at configuration time for a connection whose string cannot:

| The connection… | Supported? |
|---|---|
| Was never opened, SQL login with `Password` in the string (Aspire's registration) | Yes |
| Uses `Integrated Security=True` | Yes |
| Uses `Authentication=Active Directory Default`, `Managed Identity`, `Workload Identity`, `Interactive`, … | Yes — SqlClient acquires the token from the string |
| Has been opened, with `Persist Security Info=True` | Yes |
| Has been opened, without `Persist Security Info=True` | **No** — SqlClient strips the password on the first open |
| Is authenticated by a `SqlCredential` | **No** — the credential is not in the string |
| Is authenticated by an `AccessToken` or `AccessTokenCallback` | **No** — the token is not in the string |

For the unsupported cases, pass the full connection string with `opts.Connection(string)` instead, and set a
`SqlCredential`, `AccessToken` or `AccessTokenCallback` on every connection with
[`ConfigureConnections()`](#rotating-credentials-on-connections).

### Rotating credentials on connections <Badge type="tip" text="6.1" /> {#rotating-credentials-on-connections}

SQL Server connections are pooled and short-lived, so a rotating credential works if SqlClient can ask for it each
time it opens a new physical connection. For the common Entra ID cases, put the authentication mode in the connection
string (`Authentication=Active Directory Default`, `Active Directory Managed Identity` and so on), and SqlClient gets
and renews the tokens itself.

When you need something else, such as an Azure `TokenCredential` for a specific identity, use
`ConfigureConnections()`. Polecat calls it for every `SqlConnection` it creates from a connection string, before the
connection is opened: sessions, the async daemon, the schema migrations Weasel runs for Polecat, every tenant
database, and the control database of `MultiTenantedMasterTable()`. This example sets
`SqlConnection.AccessTokenCallback` from a `TokenCredential`:

```cs
using Azure.Core;
using Azure.Identity;
using Microsoft.Data.SqlClient;

var credential = new ManagedIdentityCredential(ManagedIdentityId.FromUserAssignedClientId("<client id>"));
var scopes = new TokenRequestContext(["https://database.windows.net/.default"]);

var store = DocumentStore.For(opts =>
{
    // No user or password in the connection string
    opts.Connection("Server=tcp:myserver.database.windows.net;Database=orders;Encrypt=True");

    opts.ConfigureConnections(connection =>
    {
        // SqlClient calls this when it opens a new physical connection
        connection.AccessTokenCallback = async (_, cancellation) =>
        {
            var token = await credential.GetTokenAsync(scopes, cancellation);
            return new SqlAuthenticationToken(token.Token, token.ExpiresOn);
        };
    });
});
```

A second call replaces the first. `StoreOptions.ConnectionConfiguration` returns the callback, so an integration that
opens its own connections to Polecat's databases can apply the same credentials.

The callback applies to connections Polecat creates. It doesn't reach a `DbContext` connection that
Polecat.EntityFrameworkCore makes for a session that isn't one of Polecat's own, or a connection you create yourself.

## OpenTelemetry

Polecat publishes one `ActivitySource` and one `Meter`, both named `Polecat`. Subscribe to both:

```cs
builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource("Polecat"))
    .WithMetrics(m => m.AddMeter("Polecat"));
```

Under Aspire the service defaults call `ConfigureOpenTelemetry`; add the two lines there. See
[the async daemon page](/events/projections/async-daemon#health-check) for the high-water health check,
which is an ordinary ASP.NET Core health check and so shows up under Aspire's `/health` endpoints once
`AddPolecatHighWaterHealthCheck()` is registered.

## Schema Name

By default, Polecat uses the `dbo` schema. You can change this:

```cs
opts.DatabaseSchemaName = "myschema";
```

## Auto-Create Schema Objects

Control how Polecat manages database schema:

```cs
// Default: CreateOrUpdate - auto-creates and updates tables
opts.AutoCreateSchemaObjects = AutoCreate.CreateOrUpdate;

// CreateOnly - only creates new tables, never modifies existing ones
opts.AutoCreateSchemaObjects = AutoCreate.CreateOnly;

// None - never creates or modifies schema objects
opts.AutoCreateSchemaObjects = AutoCreate.None;
```

::: warning
In production environments, consider setting `AutoCreate.None` and managing schema migrations separately: `dotnet run -- db-apply` or
`dotnet run -- resources setup` as a deployment step, or [`db-patch`](https://weasel.jasperfx.net/cli/db-patch.html) scripts for a DBA, with
[`db-assert`](https://weasel.jasperfx.net/cli/db-assert.html) as the gate. See [Schema Migrations](/schema/migrations#choosing-an-approach).
:::

## Table Prefix

All Polecat tables use the `pc_` prefix:

- `pc_events` -- Event log
- `pc_streams` -- Stream metadata
- `pc_event_progression` -- Async daemon progression
- `pc_hilo` -- HiLo sequence storage
- `pc_doc_{typename}` -- Document tables

## Native JSON Column Type

By default, Polecat uses SQL Server 2025's native `json` data type for document bodies, event data, and headers. To fall back to `nvarchar(max)` for pre-2025 SQL Server instances:

```cs
opts.UseNativeJsonType = false;
```

See [JSON Serialization](/configuration/json#falling-back-to-nvarchar-max) for more details.

## Store Policies

Apply policies across all document types:

```cs
opts.Policies.AllDocumentsSoftDeleted();

opts.Policies.ForDocument<Order>(mapping =>
{
    mapping.DeleteStyle = DeleteStyle.SoftDelete;
});
```

## Unicode Keys

Tenant ids, string document ids, string stream keys and string tag values are stored in `varchar` columns,
which hold what the database's code page holds. Anything else is refused (see
[the migration guide](/migration-guide#upgrading-past-5-47-0-string-ids-outside-the-code-page)). To store
them as `nvarchar` instead, so that any character works:

```cs
opts.Advanced.UseUnicodeKeys = true;
```

It's off by default. With it on, these columns are `nvarchar` at the same width, `varchar(250)` becoming
`nvarchar(250)`:

| Column | Tables |
| --- | --- |
| `tenant_id` | every table that has one |
| `id`, `stream_id`, `stream_key` | string-keyed documents, `pc_streams`, `pc_events`, `pc_natural_key_*` |
| `value`, `tag_value` | string tag tables, `pc_dcb_tag_version` |
| `name` | `pc_event_progression` and `pc_event_projection_floors`, because a per-tenant name ends in the tenant id |
| `tenant_id`, `bucket` | `pc_tenant_partitions`, the managed tenant partition registry, at `nvarchar(200)` |
| `correlation_id`, `causation_id`, `user_name`, `last_modified_by`, `dotnet_type`, `doc_type` | `pc_events` and the document tables |

**Keep a key under 450 characters.** An `nvarchar` character takes two bytes, and SQL Server allows 900
bytes in a clustered key. A conjoined table with a string id has a key of `(tenant_id, id)`, which is declared
at 1,000 bytes. SQL Server allows that, but refuses a row whose own key is longer than 900 bytes, so the tenant
id and the id together have to stay under 450 characters. Polecat logs the keys declared past the limit once
when the store starts, and a write that goes past it throws `KeyTooLongException`, naming the tenant and id.

With managed tenant partitioning (`Events.UseTenantPartitionedEvents` or
`Policies.PartitionMultiTenantedDocumentsUsingPolecatManagement()`), the partition registry
`pc_tenant_partitions` keeps its `tenant_id` and `bucket` as `nvarchar(200)` too, so every tenant gets a
partition of its own.

Turning it on for an existing store is an ordinary schema migration. See
[the migration guide](/migration-guide#upgrading-to-6-0-opt-in-nvarchar-keys). Once a store's columns are
`nvarchar`, turning it off again is refused.

## Listeners

Register global session listeners:

```cs
opts.Listeners.Add(new MySessionListener());
```

See [Session Listeners](/documents/sessions#session-listeners) for more details.

## Logging

Configure store-level logging:

```cs
opts.Logger(new MyPolecatLogger());
```

## HiLo Sequence Defaults

Configure default HiLo sequence settings for numeric identity generation:

```cs
opts.HiloSequenceDefaults.MaxLo = 500; // default is 1000
```

## Initial Data Seeding

Register data to be seeded on application startup:

```cs
opts.InitialData.Add(async (store, ct) =>
{
    await using var session = store.LightweightSession();
    session.Store(new User { FirstName = "Admin", LastName = "User" });
    await session.SaveChangesAsync(ct);
});
```

See [Initial Baseline Data](/documents/initial-data) for more details.

## Translating Database Errors into Your Own Exceptions

If SQL you queue yourself raises errors of its own, such as a guard queued with `QueueSqlCommand` that refuses a write
with `THROW`, register a transform so your callers receive a typed exception instead of picking through a `SqlException`:

```cs
var store = DocumentStore.For(opts =>
{
    opts.ConnectionString = connectionString;

    opts.ExceptionTransforms.IfExceptionIs<SqlException>()
        .If(e => e.Number == 51000)
        .ThenTransformTo(e => new GuardRefusedException(e));
});
```

Your transforms are consulted for what `SaveChangesAsync` sends, and for what the async daemon sends when it flushes a
batch, after the failing operation's own translation and before Polecat's other ones. An error none of them claims is reported as it would have been. A transform that matches an error
Polecat also translates, such as a duplicate key (`2627`) that would have been a `DocumentAlreadyExistsException`, replaces
that translation for this store. Transforms belong to the store they are registered on, never to the whole process.

They do not run for reads. Polecat translates nothing there, so a failed query or raw SQL read reports the `SqlException`
it was, and the lock failures of `FetchForExclusiveWriting` and `AppendExclusive` stay `StreamLockedException`. This is
narrower than Marten, whose `Advanced.ExceptionTransforms` also covers raw SQL and LINQ queries.
