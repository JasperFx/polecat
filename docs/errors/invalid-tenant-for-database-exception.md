# InvalidTenantForDatabaseException

`Polecat.Exceptions.InvalidTenantForDatabaseException` in the `Polecat` package.

`ForTenant()` was asked for a tenant whose data is in a different database from the one the session is connected to.
A session holds one connection and saves in one transaction on it, so a view of another tenant can only reach the
session's own database. Reaching the right one would take a second transaction, and the two couldn't commit as one.

## What to do

- Open a separate session for that tenant, with `LightweightSession(tenantId)` or `QuerySession(tenantId)`.
- Use `ForTenant()` only for tenants that share the session's database.

## Related

- [Multi-Tenancy](/configuration/multitenancy)

<AiSkillCallout covers="Polecat.Exceptions.InvalidTenantForDatabaseException" />
